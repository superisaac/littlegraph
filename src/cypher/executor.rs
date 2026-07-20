#![allow(dead_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

use crate::api::{Params, QueryResult, Record};
use crate::cypher::ast::{
    ComparisonOperator, Direction, Expression, NodePattern, Operand, OrderDirection, OrderItem,
    Pattern, Predicate, PropertyPredicate, RelationshipPattern, ReturnExpression, ReturnItem,
    RowCount, StringOperator,
};
use crate::cypher::planner::Plan;
use crate::error::{Error, Result};
use crate::storage::{Node, NodeId, Relationship, RelationshipId, Storage};
use crate::value::{NodeValue, RelationshipValue, Value};

#[derive(Clone, Debug, Default)]
#[allow(dead_code)]
pub struct Executor;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Binding {
    Null,
    Node(NodeId),
    Relationship(RelationshipId),
}

impl Binding {
    fn is_null(self) -> bool {
        matches!(self, Binding::Null)
    }
}

type Row = BTreeMap<String, Binding>;

pub fn execute(storage: &Storage, plan: Plan, params: &Params) -> Result<QueryResult> {
    validate_params(&plan.pattern, params)?;
    validate_predicate_params(plan.predicate.as_ref(), params)?;
    validate_return_params(&plan.returns, params)?;

    let mut rows = Vec::new();
    for node_id in start_node_ids(storage, &plan.pattern.start) {
        let node = storage_node(storage, node_id)?;
        if node_matches(node, &plan.pattern.start, params)? {
            let mut row = Row::new();
            bind_node(&mut row, plan.pattern.start.variable.as_ref(), node.id)?;
            rows.push(row);
        }
    }

    for chain in &plan.pattern.chains {
        let mut next_rows = Vec::new();

        for row in &rows {
            let left_variable = chain.left_variable.as_ref().ok_or_else(|| {
                Error::Execution("pattern chain is missing a left variable".to_string())
            })?;
            let source_id = bound_node(row, left_variable)?;

            if chain.relationship.variable_length {
                expand_variable_length_chain(
                    storage,
                    params,
                    chain,
                    row,
                    source_id,
                    &mut next_rows,
                )?;
            } else {
                expand_fixed_length_chain(storage, params, chain, row, source_id, &mut next_rows)?;
            }
        }

        rows = next_rows;
    }

    if plan.optional_match && rows.is_empty() {
        rows.push(null_row(&plan.bound_variables));
    }

    if let Some(predicate) = &plan.predicate {
        rows = rows
            .into_iter()
            .filter_map(
                |row| match evaluate_predicate(storage, &row, predicate, params) {
                    Ok(true) => Some(Ok(row)),
                    Ok(false) => None,
                    Err(error) => Some(Err(error)),
                },
            )
            .collect::<Result<Vec<_>>>()?;
    }

    let columns = plan.returns.iter().map(return_column).collect::<Vec<_>>();
    if return_items_include_count(&plan.returns) {
        let mut projected_rows =
            project_aggregate_rows(storage, &rows, &plan.returns, &plan.order_by, params)?;
        apply_distinct(&mut projected_rows, plan.distinct);
        apply_skip(&mut projected_rows, plan.skip.as_ref(), params)?;
        apply_limit(&mut projected_rows, plan.limit.as_ref(), params)?;
        return Ok(QueryResult {
            columns,
            rows: projected_rows,
        });
    }

    let mut rows = rows
        .iter()
        .map(|row| project_row(storage, row, &plan.returns, params))
        .collect::<Result<Vec<_>>>()?;

    apply_distinct(&mut rows, plan.distinct);
    apply_order_by(&mut rows, &columns, &plan.returns, &plan.order_by)?;
    apply_skip(&mut rows, plan.skip.as_ref(), params)?;
    apply_limit(&mut rows, plan.limit.as_ref(), params)?;

    Ok(QueryResult { columns, rows })
}

fn validate_params(pattern: &Pattern, params: &Params) -> Result<()> {
    validate_property_params(&pattern.start.properties, params)?;
    for chain in &pattern.chains {
        validate_property_params(&chain.relationship.properties, params)?;
        validate_property_params(&chain.node.properties, params)?;
    }
    Ok(())
}

fn validate_property_params(predicates: &[PropertyPredicate], params: &Params) -> Result<()> {
    for predicate in predicates {
        if let Expression::Parameter(name) = &predicate.expression {
            params
                .get(name)
                .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`")))?;
        }
    }
    Ok(())
}

fn validate_predicate_params(predicate: Option<&Predicate>, params: &Params) -> Result<()> {
    if let Some(predicate) = predicate {
        validate_predicate_parameter_refs(predicate, params)?;
    }

    Ok(())
}

fn validate_predicate_parameter_refs(predicate: &Predicate, params: &Params) -> Result<()> {
    match predicate {
        Predicate::Comparison { left, right, .. } => {
            validate_operand_parameter_refs(left, params)?;
            validate_operand_parameter_refs(right, params)
        }
        Predicate::In { item, list } => {
            validate_operand_parameter_refs(item, params)?;
            validate_in_list_parameter_ref(list, params)
        }
        Predicate::StringMatch { left, right, .. } => {
            validate_operand_parameter_refs(left, params)?;
            validate_operand_parameter_refs(right, params)
        }
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            validate_predicate_parameter_refs(left, params)?;
            validate_predicate_parameter_refs(right, params)
        }
        Predicate::Not(inner) => validate_predicate_parameter_refs(inner, params),
        Predicate::IsNull(operand) | Predicate::IsNotNull(operand) => {
            validate_operand_parameter_refs(operand, params)
        }
    }
}

fn validate_return_params(returns: &[ReturnItem], params: &Params) -> Result<()> {
    for item in returns {
        if let ReturnExpression::Scalar(Expression::Parameter(name)) = &item.expression {
            params
                .get(name)
                .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`")))?;
        }
    }

    Ok(())
}

fn validate_operand_parameter_refs(operand: &Operand, params: &Params) -> Result<()> {
    if let Operand::Parameter(name) = operand {
        params
            .get(name)
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`")))?;
    }

    Ok(())
}

fn validate_in_list_parameter_ref(list: &Operand, params: &Params) -> Result<()> {
    let Operand::Parameter(name) = list else {
        return validate_operand_parameter_refs(list, params);
    };

    match params
        .get(name)
        .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`")))?
    {
        Value::List(_) => Ok(()),
        _ => Err(Error::Validation(format!(
            "IN parameter `{name}` must be a list"
        ))),
    }
}

fn start_node_ids(storage: &Storage, pattern: &NodePattern) -> Vec<NodeId> {
    pattern.labels.first().map_or_else(
        || storage.nodes().iter().map(|node| node.id).collect(),
        |label| storage.nodes_with_label(label).to_vec(),
    )
}

fn relationship_ids_for_direction(
    storage: &Storage,
    source_id: NodeId,
    direction: Direction,
) -> Vec<RelationshipId> {
    match direction {
        Direction::Outgoing => storage.outgoing_relationships(source_id).to_vec(),
        Direction::Incoming => storage.incoming_relationships(source_id).to_vec(),
        Direction::Undirected => {
            let mut seen = BTreeSet::new();
            let mut ids = Vec::new();
            for id in storage
                .outgoing_relationships(source_id)
                .iter()
                .chain(storage.incoming_relationships(source_id))
            {
                if seen.insert(*id) {
                    ids.push(*id);
                }
            }
            ids
        }
    }
}

fn expand_fixed_length_chain(
    storage: &Storage,
    params: &Params,
    chain: &crate::cypher::ast::PatternChain,
    row: &Row,
    source_id: NodeId,
    next_rows: &mut Vec<Row>,
) -> Result<()> {
    for relationship_id in
        relationship_ids_for_direction(storage, source_id, chain.relationship.direction)
    {
        let relationship = storage_relationship(storage, relationship_id)?;
        let Some(endpoint_id) =
            endpoint_for_direction(relationship, source_id, chain.relationship.direction)
        else {
            return Err(Error::Execution(format!(
                "relationship {} is not connected to node {}",
                relationship.id, source_id
            )));
        };
        let endpoint = storage_node(storage, endpoint_id)?;

        if !relationship_matches(relationship, &chain.relationship, params)? {
            continue;
        }
        if !node_matches(endpoint, &chain.node, params)? {
            continue;
        }

        let mut next_row = row.clone();
        if !bind_relationship(
            &mut next_row,
            chain.relationship.variable.as_ref(),
            relationship.id,
        )? {
            continue;
        }
        if !bind_node(&mut next_row, chain.node.variable.as_ref(), endpoint.id)? {
            continue;
        }
        next_rows.push(next_row);
    }

    Ok(())
}

fn expand_variable_length_chain(
    storage: &Storage,
    params: &Params,
    chain: &crate::cypher::ast::PatternChain,
    row: &Row,
    source_id: NodeId,
    next_rows: &mut Vec<Row>,
) -> Result<()> {
    let mut path = Vec::new();
    expand_variable_length_from(storage, params, chain, row, source_id, &mut path, next_rows)
}

fn expand_variable_length_from(
    storage: &Storage,
    params: &Params,
    chain: &crate::cypher::ast::PatternChain,
    row: &Row,
    source_id: NodeId,
    path: &mut Vec<RelationshipId>,
    next_rows: &mut Vec<Row>,
) -> Result<()> {
    let depth = path.len();
    if depth >= chain.relationship.min_hops {
        let endpoint = storage_node(storage, source_id)?;
        if node_matches(endpoint, &chain.node, params)? {
            let mut next_row = row.clone();
            if bind_node(&mut next_row, chain.node.variable.as_ref(), endpoint.id)? {
                next_rows.push(next_row);
            }
        }
    }

    if chain
        .relationship
        .max_hops
        .is_some_and(|max_hops| depth >= max_hops)
    {
        return Ok(());
    }

    for relationship_id in
        relationship_ids_for_direction(storage, source_id, chain.relationship.direction)
    {
        if path.contains(&relationship_id) {
            continue;
        }

        let relationship = storage_relationship(storage, relationship_id)?;
        if !relationship_matches(relationship, &chain.relationship, params)? {
            continue;
        }

        let Some(endpoint_id) =
            endpoint_for_direction(relationship, source_id, chain.relationship.direction)
        else {
            return Err(Error::Execution(format!(
                "relationship {} is not connected to node {}",
                relationship.id, source_id
            )));
        };

        path.push(relationship_id);

        expand_variable_length_from(storage, params, chain, row, endpoint_id, path, next_rows)?;
        path.pop();
    }

    Ok(())
}

fn endpoint_for_direction(
    relationship: &Relationship,
    source_id: NodeId,
    direction: Direction,
) -> Option<NodeId> {
    match direction {
        Direction::Outgoing if relationship.start == source_id => Some(relationship.end),
        Direction::Incoming if relationship.end == source_id => Some(relationship.start),
        Direction::Undirected if relationship.start == source_id => Some(relationship.end),
        Direction::Undirected if relationship.end == source_id => Some(relationship.start),
        _ => None,
    }
}

fn node_matches(node: &Node, pattern: &NodePattern, params: &Params) -> Result<bool> {
    if !pattern
        .labels
        .iter()
        .all(|label| node.labels.iter().any(|node_label| node_label == label))
    {
        return Ok(false);
    }

    properties_match(&node.properties, &pattern.properties, params)
}

fn relationship_matches(
    relationship: &Relationship,
    pattern: &RelationshipPattern,
    params: &Params,
) -> Result<bool> {
    if !pattern.types.is_empty()
        && !pattern
            .types
            .iter()
            .any(|relationship_type| relationship_type == &relationship.r#type)
    {
        return Ok(false);
    }

    properties_match(&relationship.properties, &pattern.properties, params)
}

fn properties_match(
    properties: &crate::value::Properties,
    predicates: &[PropertyPredicate],
    params: &Params,
) -> Result<bool> {
    for predicate in predicates {
        let Some(actual) = properties.get(&predicate.key) else {
            return Ok(false);
        };
        let expected = evaluate_expression(&predicate.expression, params)?;
        if actual != &expected {
            return Ok(false);
        }
    }

    Ok(true)
}

fn evaluate_expression(expression: &Expression, params: &Params) -> Result<Value> {
    match expression {
        Expression::Literal(value) => Ok(value.clone()),
        Expression::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
    }
}

fn evaluate_predicate(
    storage: &Storage,
    row: &Row,
    predicate: &Predicate,
    params: &Params,
) -> Result<bool> {
    match predicate {
        Predicate::Comparison {
            left,
            operator,
            right,
        } => {
            let left = evaluate_operand(storage, row, left, params)?;
            let right = evaluate_operand(storage, row, right, params)?;
            Ok(compare_values(&left, *operator, &right))
        }
        Predicate::In { item, list } => {
            let item = evaluate_operand(storage, row, item, params)?;
            let list_value = evaluate_operand(storage, row, list, params)?;
            evaluate_in_predicate(list, &item, &list_value)
        }
        Predicate::StringMatch {
            left,
            operator,
            right,
        } => {
            let left = evaluate_operand(storage, row, left, params)?;
            let right = evaluate_operand(storage, row, right, params)?;
            Ok(evaluate_string_predicate(&left, *operator, &right))
        }
        Predicate::And(left, right) => Ok(evaluate_predicate(storage, row, left, params)?
            && evaluate_predicate(storage, row, right, params)?),
        Predicate::Or(left, right) => Ok(evaluate_predicate(storage, row, left, params)?
            || evaluate_predicate(storage, row, right, params)?),
        Predicate::Not(inner) => Ok(!evaluate_predicate(storage, row, inner, params)?),
        Predicate::IsNull(operand) => {
            Ok(evaluate_operand(storage, row, operand, params)? == Value::Null)
        }
        Predicate::IsNotNull(operand) => {
            Ok(evaluate_operand(storage, row, operand, params)? != Value::Null)
        }
    }
}

fn evaluate_operand(
    storage: &Storage,
    row: &Row,
    operand: &Operand,
    params: &Params,
) -> Result<Value> {
    match operand {
        Operand::Literal(value) => Ok(value.clone()),
        Operand::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
        Operand::Property { variable, key } => property_value(storage, row, variable, key),
        Operand::Variable(variable) => binding_value(storage, row, variable),
    }
}

fn property_value(storage: &Storage, row: &Row, variable: &str, key: &str) -> Result<Value> {
    match row.get(variable) {
        Some(Binding::Null) => Ok(Value::Null),
        Some(Binding::Node(node_id)) => Ok(storage_node(storage, *node_id)?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
        Some(Binding::Relationship(relationship_id)) => {
            Ok(storage_relationship(storage, *relationship_id)?
                .properties
                .get(key)
                .cloned()
                .unwrap_or(Value::Null))
        }
        None => Err(Error::Validation(format!(
            "variable `{variable}` is not bound"
        ))),
    }
}

fn binding_value(storage: &Storage, row: &Row, variable: &str) -> Result<Value> {
    match row.get(variable) {
        Some(Binding::Null) => Ok(Value::Null),
        Some(Binding::Node(node_id)) => Ok(node_value(storage_node(storage, *node_id)?)),
        Some(Binding::Relationship(relationship_id)) => {
            relationship_value(storage, storage_relationship(storage, *relationship_id)?)
        }
        None => Err(Error::Validation(format!(
            "variable `{variable}` is not bound"
        ))),
    }
}

fn compare_values(left: &Value, operator: ComparisonOperator, right: &Value) -> bool {
    match operator {
        ComparisonOperator::Equal => {
            left == right || numeric_ordering(left, right) == Some(Ordering::Equal)
        }
        ComparisonOperator::NotEqual => {
            left != right && numeric_ordering(left, right) != Some(Ordering::Equal)
        }
        ComparisonOperator::LessThan => {
            numeric_or_scalar_ordering(left, right) == Some(Ordering::Less)
        }
        ComparisonOperator::LessThanOrEqual => matches!(
            numeric_or_scalar_ordering(left, right),
            Some(Ordering::Less | Ordering::Equal)
        ),
        ComparisonOperator::GreaterThan => {
            numeric_or_scalar_ordering(left, right) == Some(Ordering::Greater)
        }
        ComparisonOperator::GreaterThanOrEqual => matches!(
            numeric_or_scalar_ordering(left, right),
            Some(Ordering::Greater | Ordering::Equal)
        ),
    }
}

fn evaluate_in_predicate(list_operand: &Operand, item: &Value, list: &Value) -> Result<bool> {
    let Value::List(values) = list else {
        let detail = match list_operand {
            Operand::Parameter(name) => format!("IN parameter `{name}` must be a list"),
            _ => "IN right-hand side must be a list".to_string(),
        };
        return Err(Error::Validation(detail));
    };

    Ok(values.iter().any(|value| values_equal_for_in(item, value)))
}

fn values_equal_for_in(left: &Value, right: &Value) -> bool {
    left == right || numeric_ordering(left, right) == Some(Ordering::Equal)
}

fn evaluate_string_predicate(left: &Value, operator: StringOperator, right: &Value) -> bool {
    let (Value::String(left), Value::String(right)) = (left, right) else {
        return false;
    };

    match operator {
        StringOperator::StartsWith => left.starts_with(right),
        StringOperator::EndsWith => left.ends_with(right),
        StringOperator::Contains => left.contains(right),
    }
}

fn numeric_or_scalar_ordering(left: &Value, right: &Value) -> Option<Ordering> {
    numeric_ordering(left, right).or_else(|| match (left, right) {
        (Value::String(left), Value::String(right)) => Some(left.cmp(right)),
        (Value::Boolean(left), Value::Boolean(right)) => Some(left.cmp(right)),
        _ => None,
    })
}

fn numeric_ordering(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Integer(left), Value::Integer(right)) => Some(left.cmp(right)),
        (Value::Integer(left), Value::Float(right)) => (*left as f64).partial_cmp(right),
        (Value::Float(left), Value::Integer(right)) => left.partial_cmp(&(*right as f64)),
        (Value::Float(left), Value::Float(right)) => left.partial_cmp(right),
        _ => None,
    }
}

fn apply_distinct(rows: &mut Vec<Record>, distinct: bool) {
    if !distinct {
        return;
    }

    let mut seen = Vec::<Vec<Value>>::new();
    rows.retain(|row| {
        if seen.iter().any(|values| values == &row.values) {
            false
        } else {
            seen.push(row.values.clone());
            true
        }
    });
}

fn apply_order_by(
    rows: &mut [Record],
    columns: &[String],
    returns: &[ReturnItem],
    order_by: &[OrderItem],
) -> Result<()> {
    let order_columns = order_by
        .iter()
        .map(|order_item| {
            let index = order_column_index(&order_item.item, returns)?;
            columns.get(index).ok_or_else(|| {
                Error::Execution(format!(
                    "ORDER BY item `{}` was not projected",
                    expression_column(&order_item.item)
                ))
            })?;
            Ok((index, order_item.direction))
        })
        .collect::<Result<Vec<_>>>()?;

    rows.sort_by(|left, right| compare_records(left, right, &order_columns));
    Ok(())
}

fn compare_records(
    left: &Record,
    right: &Record,
    order_columns: &[(usize, OrderDirection)],
) -> Ordering {
    for (index, direction) in order_columns {
        let ordering = compare_sort_values(&left.values[*index], &right.values[*index]);
        let ordering = match direction {
            OrderDirection::Ascending => ordering,
            OrderDirection::Descending => ordering.reverse(),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }

    Ordering::Equal
}

fn compare_sort_values(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        _ => numeric_or_scalar_ordering(left, right)
            .unwrap_or_else(|| value_sort_key(left).cmp(&value_sort_key(right))),
    }
}

fn value_sort_key(value: &Value) -> (u8, String) {
    let rank = match value {
        Value::Null => 0,
        Value::Boolean(_) => 1,
        Value::Integer(_) | Value::Float(_) => 2,
        Value::String(_) => 3,
        Value::List(_) => 4,
        Value::Map(_) => 5,
        Value::Node(_) => 6,
        Value::Relationship(_) => 7,
    };
    (rank, format!("{value:?}"))
}

fn apply_limit(rows: &mut Vec<Record>, limit: Option<&RowCount>, params: &Params) -> Result<()> {
    let Some(limit) = limit else {
        return Ok(());
    };
    let limit = resolve_row_count("LIMIT", limit, params)?;
    rows.truncate(limit);
    Ok(())
}

fn apply_skip(rows: &mut Vec<Record>, skip: Option<&RowCount>, params: &Params) -> Result<()> {
    let Some(skip) = skip else {
        return Ok(());
    };
    let skip = resolve_row_count("SKIP", skip, params)?;
    if skip >= rows.len() {
        rows.clear();
    } else {
        rows.drain(0..skip);
    }
    Ok(())
}

fn resolve_row_count(name: &str, row_count: &RowCount, params: &Params) -> Result<usize> {
    match row_count {
        RowCount::Literal(value) => usize_row_count(name, *value),
        RowCount::InvalidLiteral(value) => Err(Error::Validation(format!(
            "{name} literal `{value}` must be a non-negative integer"
        ))),
        RowCount::Parameter(parameter_name) => {
            let value = params.get(parameter_name).ok_or_else(|| {
                Error::Validation(format!("missing query parameter `{parameter_name}`"))
            })?;
            match value {
                Value::Integer(value) => usize_row_count(name, *value),
                _ => Err(Error::Validation(format!(
                    "{name} parameter `{parameter_name}` must be a non-negative integer"
                ))),
            }
        }
    }
}

fn usize_row_count(name: &str, value: i64) -> Result<usize> {
    usize::try_from(value)
        .map_err(|_| Error::Validation(format!("{name} must be a non-negative integer")))
}

fn bind_node(row: &mut Row, variable: Option<&String>, node_id: NodeId) -> Result<bool> {
    let Some(variable) = variable else {
        return Ok(true);
    };

    bind(row, variable, Binding::Node(node_id))
}

fn bind_relationship(
    row: &mut Row,
    variable: Option<&String>,
    relationship_id: RelationshipId,
) -> Result<bool> {
    let Some(variable) = variable else {
        return Ok(true);
    };

    bind(row, variable, Binding::Relationship(relationship_id))
}

fn bind(row: &mut Row, variable: &str, binding: Binding) -> Result<bool> {
    match row.get(variable) {
        Some(existing) if existing == &binding => Ok(true),
        Some(Binding::Null) => Ok(false),
        Some(Binding::Node(_)) | Some(Binding::Relationship(_)) => Ok(false),
        None => {
            row.insert(variable.to_string(), binding);
            Ok(true)
        }
    }
}

fn bound_node(row: &Row, variable: &str) -> Result<NodeId> {
    match row.get(variable) {
        Some(Binding::Node(node_id)) => Ok(*node_id),
        Some(Binding::Null) => Err(Error::Execution(format!(
            "variable `{variable}` is bound to null, not a node"
        ))),
        Some(Binding::Relationship(_)) => Err(Error::Execution(format!(
            "variable `{variable}` is bound to a relationship, not a node"
        ))),
        None => Err(Error::Execution(format!(
            "variable `{variable}` is not bound in the current row"
        ))),
    }
}

fn null_row(bound_variables: &[String]) -> Row {
    bound_variables
        .iter()
        .map(|variable| (variable.clone(), Binding::Null))
        .collect()
}

fn project_row(
    storage: &Storage,
    row: &Row,
    returns: &[ReturnItem],
    params: &Params,
) -> Result<Record> {
    returns
        .iter()
        .map(|item| project_item(storage, row, item, params))
        .collect::<Result<Vec<_>>>()
        .map(|values| Record { values })
}

fn return_items_include_count(returns: &[ReturnItem]) -> bool {
    returns
        .iter()
        .any(|item| return_expression_is_count(&item.expression))
}

fn return_expression_is_count(expression: &ReturnExpression) -> bool {
    matches!(
        expression,
        ReturnExpression::CountStar
            | ReturnExpression::CountVariable(_)
            | ReturnExpression::CountDistinctVariable(_)
            | ReturnExpression::CountProperty { .. }
            | ReturnExpression::CountDistinctProperty { .. }
    )
}

#[derive(Debug)]
struct AggregateGroup {
    key_values: Vec<Value>,
    rows: Vec<Row>,
}

#[derive(Debug)]
struct AggregateProjection {
    record: Record,
    order_values: Vec<Value>,
}

fn project_aggregate_rows(
    storage: &Storage,
    rows: &[Row],
    returns: &[ReturnItem],
    order_by: &[OrderItem],
    params: &Params,
) -> Result<Vec<Record>> {
    let group_items = returns
        .iter()
        .filter(|item| !return_expression_is_count(&item.expression))
        .collect::<Vec<_>>();
    let groups = aggregate_groups(storage, rows, &group_items, params)?;
    let mut projections = groups
        .iter()
        .map(|group| aggregate_projection(storage, group, returns, order_by))
        .collect::<Result<Vec<_>>>()?;

    sort_aggregate_projections(&mut projections, order_by);

    Ok(projections
        .into_iter()
        .map(|projection| projection.record)
        .collect())
}

fn aggregate_groups(
    storage: &Storage,
    rows: &[Row],
    group_items: &[&ReturnItem],
    params: &Params,
) -> Result<Vec<AggregateGroup>> {
    if group_items.is_empty() {
        return Ok(vec![AggregateGroup {
            key_values: Vec::new(),
            rows: rows.to_vec(),
        }]);
    }

    let mut groups = Vec::<AggregateGroup>::new();
    for row in rows {
        let key_values = group_items
            .iter()
            .map(|item| project_item(storage, row, item, params))
            .collect::<Result<Vec<_>>>()?;
        if let Some(group) = groups
            .iter_mut()
            .find(|group| group.key_values == key_values)
        {
            group.rows.push(row.clone());
        } else {
            groups.push(AggregateGroup {
                key_values,
                rows: vec![row.clone()],
            });
        }
    }

    Ok(groups)
}

fn aggregate_projection(
    storage: &Storage,
    group: &AggregateGroup,
    returns: &[ReturnItem],
    order_by: &[OrderItem],
) -> Result<AggregateProjection> {
    let mut key_index = 0;
    let values = returns
        .iter()
        .map(|item| {
            if return_expression_is_count(&item.expression) {
                count_value(storage, &group.rows, &item.expression).map(Value::Integer)
            } else {
                let value = group.key_values.get(key_index).cloned().ok_or_else(|| {
                    Error::Execution("aggregate group key is missing".to_string())
                })?;
                key_index += 1;
                Ok(value)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let record = Record { values };
    let order_values = order_by
        .iter()
        .map(|order_item| aggregate_order_value(storage, group, returns, &record, order_item))
        .collect::<Result<Vec<_>>>()?;

    Ok(AggregateProjection {
        record,
        order_values,
    })
}

fn aggregate_order_value(
    storage: &Storage,
    group: &AggregateGroup,
    returns: &[ReturnItem],
    record: &Record,
    order_item: &OrderItem,
) -> Result<Value> {
    if let Some(index) = aggregate_order_column_index(&order_item.item, returns) {
        return record.values.get(index).cloned().ok_or_else(|| {
            Error::Execution(format!(
                "ORDER BY item `{}` was not projected",
                expression_column(&order_item.item)
            ))
        });
    }

    count_value(storage, &group.rows, &order_item.item.expression).map(Value::Integer)
}

fn aggregate_order_column_index(item: &ReturnItem, returns: &[ReturnItem]) -> Option<usize> {
    returns.iter().position(|return_item| {
        return_expression_matches(return_item, item)
            || matches!(&item.expression, ReturnExpression::Variable(variable) if return_item.alias.as_deref() == Some(variable.as_str()))
    })
}

fn sort_aggregate_projections(projections: &mut [AggregateProjection], order_by: &[OrderItem]) {
    projections.sort_by(|left, right| {
        for (index, order_item) in order_by.iter().enumerate() {
            let ordering =
                compare_sort_values(&left.order_values[index], &right.order_values[index]);
            let ordering = match order_item.direction {
                OrderDirection::Ascending => ordering,
                OrderDirection::Descending => ordering.reverse(),
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }

        Ordering::Equal
    });
}

fn count_value(storage: &Storage, rows: &[Row], expression: &ReturnExpression) -> Result<i64> {
    let count = match expression {
        ReturnExpression::CountStar => rows.len(),
        ReturnExpression::CountVariable(variable) => rows
            .iter()
            .filter(|row| matches!(row.get(variable), Some(binding) if !binding.is_null()))
            .count(),
        ReturnExpression::CountDistinctVariable(variable) => rows
            .iter()
            .filter_map(|row| row.get(variable).copied())
            .filter(|binding| !binding.is_null())
            .collect::<BTreeSet<_>>()
            .len(),
        ReturnExpression::CountProperty { variable, key } => {
            count_property_values(storage, rows, variable, key)?
        }
        ReturnExpression::CountDistinctProperty { variable, key } => {
            count_distinct_property_values(storage, rows, variable, key)?
        }
        ReturnExpression::Variable(_)
        | ReturnExpression::Star
        | ReturnExpression::Property { .. }
        | ReturnExpression::PropertyWildcard(_)
        | ReturnExpression::Scalar(_)
        | ReturnExpression::Labels(_)
        | ReturnExpression::Type(_)
        | ReturnExpression::Properties(_)
        | ReturnExpression::Keys(_)
        | ReturnExpression::ElementId(_) => {
            return Err(Error::Execution(
                "count record requested for non-count return item".to_string(),
            ))
        }
    };

    i64::try_from(count).map_err(|_| Error::Execution("count result exceeds i64 range".to_string()))
}

fn count_property_values(
    storage: &Storage,
    rows: &[Row],
    variable: &str,
    key: &str,
) -> Result<usize> {
    rows.iter().try_fold(0, |count, row| {
        let Some(binding) = row.get(variable) else {
            return Ok(count);
        };
        let value = binding_property_value(storage, binding, key)?;
        Ok(count + usize::from(value != Value::Null))
    })
}

fn count_distinct_property_values(
    storage: &Storage,
    rows: &[Row],
    variable: &str,
    key: &str,
) -> Result<usize> {
    let mut seen = Vec::new();
    for row in rows {
        let Some(binding) = row.get(variable) else {
            continue;
        };
        let value = binding_property_value(storage, binding, key)?;
        if value != Value::Null && !seen.contains(&value) {
            seen.push(value);
        }
    }
    Ok(seen.len())
}

fn project_item(storage: &Storage, row: &Row, item: &ReturnItem, params: &Params) -> Result<Value> {
    match &item.expression {
        ReturnExpression::Star => Err(Error::Execution(
            "RETURN * should be expanded before execution".to_string(),
        )),
        ReturnExpression::Variable(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            binding_entity_value(storage, binding)
        }
        ReturnExpression::Property { variable, key } => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            binding_property_value(storage, binding, key)
        }
        ReturnExpression::PropertyWildcard(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            properties_value(storage, binding)
        }
        ReturnExpression::Scalar(expression) => evaluate_expression(expression, params),
        ReturnExpression::Labels(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            labels_value(storage, binding)
        }
        ReturnExpression::Type(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            relationship_type_value(storage, binding)
        }
        ReturnExpression::Properties(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            properties_value(storage, binding)
        }
        ReturnExpression::Keys(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            keys_value(storage, binding)
        }
        ReturnExpression::ElementId(variable) => {
            let binding = row.get(variable).ok_or_else(|| {
                Error::Execution(format!(
                    "RETURN variable `{variable}` is not bound in the current row"
                ))
            })?;
            element_id_value(storage, binding)
        }
        ReturnExpression::CountStar
        | ReturnExpression::CountVariable(_)
        | ReturnExpression::CountDistinctVariable(_)
        | ReturnExpression::CountProperty { .. }
        | ReturnExpression::CountDistinctProperty { .. } => Err(Error::Execution(
            "count return item cannot be projected per row".to_string(),
        )),
    }
}

fn labels_value(storage: &Storage, binding: &Binding) -> Result<Value> {
    if binding.is_null() {
        return Ok(Value::Null);
    }
    let Binding::Node(node_id) = binding else {
        return Err(Error::Validation(
            "labels() requires a node variable".to_string(),
        ));
    };
    let node = storage_node(storage, *node_id)?;

    Ok(Value::List(
        node.labels.iter().cloned().map(Value::String).collect(),
    ))
}

fn relationship_type_value(storage: &Storage, binding: &Binding) -> Result<Value> {
    if binding.is_null() {
        return Ok(Value::Null);
    }
    let Binding::Relationship(relationship_id) = binding else {
        return Err(Error::Validation(
            "type() requires a relationship variable".to_string(),
        ));
    };
    let relationship = storage_relationship(storage, *relationship_id)?;

    Ok(Value::String(relationship.r#type.clone()))
}

fn properties_value(storage: &Storage, binding: &Binding) -> Result<Value> {
    match binding {
        Binding::Null => Ok(Value::Null),
        Binding::Node(node_id) => Ok(Value::Map(
            storage_node(storage, *node_id)?.properties.clone(),
        )),
        Binding::Relationship(relationship_id) => Ok(Value::Map(
            storage_relationship(storage, *relationship_id)?
                .properties
                .clone(),
        )),
    }
}

fn keys_value(storage: &Storage, binding: &Binding) -> Result<Value> {
    let properties = match binding {
        Binding::Null => return Ok(Value::Null),
        Binding::Node(node_id) => &storage_node(storage, *node_id)?.properties,
        Binding::Relationship(relationship_id) => {
            &storage_relationship(storage, *relationship_id)?.properties
        }
    };

    Ok(Value::List(
        properties.keys().cloned().map(Value::String).collect(),
    ))
}

fn element_id_value(storage: &Storage, binding: &Binding) -> Result<Value> {
    match binding {
        Binding::Null => Ok(Value::Null),
        Binding::Node(node_id) => Ok(Value::String(
            storage_node(storage, *node_id)?.external_id.clone(),
        )),
        Binding::Relationship(relationship_id) => Ok(Value::String(
            storage_relationship(storage, *relationship_id)?
                .external_id
                .clone(),
        )),
    }
}

fn binding_entity_value(storage: &Storage, binding: &Binding) -> Result<Value> {
    match binding {
        Binding::Null => Ok(Value::Null),
        Binding::Node(node_id) => Ok(node_value(storage_node(storage, *node_id)?)),
        Binding::Relationship(relationship_id) => {
            relationship_value(storage, storage_relationship(storage, *relationship_id)?)
        }
    }
}

fn binding_property_value(storage: &Storage, binding: &Binding, property: &str) -> Result<Value> {
    match binding {
        Binding::Null => Ok(Value::Null),
        Binding::Node(node_id) => {
            let node = storage_node(storage, *node_id)?;
            Ok(node
                .properties
                .get(property)
                .cloned()
                .unwrap_or(Value::Null))
        }
        Binding::Relationship(relationship_id) => {
            let relationship = storage_relationship(storage, *relationship_id)?;
            Ok(relationship
                .properties
                .get(property)
                .cloned()
                .unwrap_or(Value::Null))
        }
    }
}

fn return_column(item: &ReturnItem) -> String {
    item.alias
        .as_ref()
        .map_or_else(|| expression_column(item), Clone::clone)
}

fn expression_column(item: &ReturnItem) -> String {
    return_expression_column(&item.expression)
}

fn return_expression_column(expression: &ReturnExpression) -> String {
    match expression {
        ReturnExpression::Star => "*".to_string(),
        ReturnExpression::Variable(variable) => variable.clone(),
        ReturnExpression::Property { variable, key } => format!("{variable}.{key}"),
        ReturnExpression::PropertyWildcard(variable) => format!("{variable}.*"),
        ReturnExpression::Scalar(expression) => scalar_expression_column(expression),
        ReturnExpression::Labels(variable) => format!("labels({variable})"),
        ReturnExpression::Type(variable) => format!("type({variable})"),
        ReturnExpression::Properties(variable) => format!("properties({variable})"),
        ReturnExpression::Keys(variable) => format!("keys({variable})"),
        ReturnExpression::ElementId(variable) => format!("elementId({variable})"),
        ReturnExpression::CountStar => "count(*)".to_string(),
        ReturnExpression::CountVariable(variable) => format!("count({variable})"),
        ReturnExpression::CountDistinctVariable(variable) => format!("count(DISTINCT {variable})"),
        ReturnExpression::CountProperty { variable, key } => format!("count({variable}.{key})"),
        ReturnExpression::CountDistinctProperty { variable, key } => {
            format!("count(DISTINCT {variable}.{key})")
        }
    }
}

fn scalar_expression_column(expression: &Expression) -> String {
    match expression {
        Expression::Literal(value) => scalar_literal_column(value),
        Expression::Parameter(name) => format!("${name}"),
    }
}

fn scalar_literal_column(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Boolean(value) => value.to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::String(value) => quoted_string_column(value),
        Value::List(_) | Value::Map(_) | Value::Node(_) | Value::Relationship(_) => {
            format!("{value:?}")
        }
    }
}

fn quoted_string_column(value: &str) -> String {
    let escaped = value.replace('\\', "\\\\").replace('\'', "\\'");
    format!("'{escaped}'")
}

fn order_column_index(item: &ReturnItem, returns: &[ReturnItem]) -> Result<usize> {
    returns
        .iter()
        .position(|return_item| {
            return_expression_matches(return_item, item)
                || matches!(&item.expression, ReturnExpression::Variable(variable) if return_item.alias.as_deref() == Some(variable.as_str()))
        })
        .ok_or_else(|| {
            Error::Execution(format!(
                "ORDER BY item `{}` was not projected",
                expression_column(item)
            ))
        })
}

fn return_expression_matches(left: &ReturnItem, right: &ReturnItem) -> bool {
    left.expression == right.expression
}

fn node_value(node: &Node) -> Value {
    Value::Node(NodeValue::new(
        node.external_id.clone(),
        node.labels.clone(),
        node.properties.clone(),
    ))
}

fn relationship_value(storage: &Storage, relationship: &Relationship) -> Result<Value> {
    let start = storage_node(storage, relationship.start)?
        .external_id
        .clone();
    let end = storage_node(storage, relationship.end)?.external_id.clone();

    Ok(Value::Relationship(RelationshipValue::new(
        relationship.external_id.clone(),
        start,
        end,
        relationship.r#type.clone(),
        relationship.properties.clone(),
    )))
}

fn storage_node(storage: &Storage, node_id: NodeId) -> Result<&Node> {
    storage
        .node(node_id)
        .ok_or_else(|| Error::Execution(format!("missing node id {node_id}")))
}

fn storage_relationship(
    storage: &Storage,
    relationship_id: RelationshipId,
) -> Result<&Relationship> {
    storage
        .relationship(relationship_id)
        .ok_or_else(|| Error::Execution(format!("missing relationship id {relationship_id}")))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use tempfile::TempDir;

    use crate::api::{Params, Record};
    use crate::cypher::parser::parse_query;
    use crate::cypher::planner::plan;
    use crate::error::Error;
    use crate::storage::Storage;
    use crate::value::{NodeValue, RelationshipValue, Value};

    use super::execute;

    #[test]
    fn directed_match_uses_params_filters_properties_and_projects_values() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: $name})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN b.name, r.since, b.missing",
        );
        let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

        let result = execute(&storage, plan, &params).expect("execute query");

        assert_eq!(
            result.columns,
            vec![
                "b.name".to_string(),
                "r.since".to_string(),
                "b.missing".to_string()
            ]
        );
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::String("Bob".to_string()),
                Value::Integer(2020),
                Value::Null,
            ]
        );
    }

    #[test]
    fn incoming_relationships_match_reverse_direction() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})<-[r:LIKES]-(b:Person) RETURN b.name, r.reason",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::String("Carol".to_string()),
                Value::String("mentor".to_string()),
            ]
        );
    }

    #[test]
    fn undirected_relationships_match_each_relationship_once_per_step() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {kind: 'self'}]-(b) RETURN r.kind",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![Value::String("self".to_string())]
        );
    }

    #[test]
    fn returns_node_and_relationship_entity_values() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b) RETURN a, r, b",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Relationship(RelationshipValue::new(
                    "knows-1".to_string(),
                    "alice".to_string(),
                    "bob".to_string(),
                    "KNOWS".to_string(),
                    props([("since", Value::Integer(2020))]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
            ]
        );
    }

    #[test]
    fn return_star_projects_bound_variables_in_pattern_order() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) RETURN *",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["a".to_string(), "r".to_string(), "b".to_string()]
        );
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![
                    Value::Node(NodeValue::new(
                        "alice".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(30)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    )),
                    Value::Relationship(RelationshipValue::new(
                        "knows-1".to_string(),
                        "alice".to_string(),
                        "bob".to_string(),
                        "KNOWS".to_string(),
                        props([("since", Value::Integer(2020))]),
                    )),
                    Value::Node(NodeValue::new(
                        "bob".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(17)),
                            ("name", Value::String("Bob".to_string())),
                        ]),
                    )),
                ],
            }]
        );
    }

    #[test]
    fn return_star_works_with_distinct_order_skip_and_limit() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN DISTINCT * ORDER BY n SKIP 1 LIMIT 1");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["n".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                ))],
            }]
        );
    }

    #[test]
    fn return_count_star_counts_matched_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN count(*)");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["count(*)".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(3)],
            }]
        );
    }

    #[test]
    fn return_count_variable_counts_filtered_bound_rows_and_uses_alias() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan =
            parse_and_plan("MATCH (n:Person) WHERE n.active = true RETURN count(n) AS active");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["active".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(2)],
            }]
        );
    }

    #[test]
    fn return_count_distinct_variable_deduplicates_bound_values() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (a)-[:KNOWS]->(b) RETURN count(DISTINCT b)");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["count(DISTINCT b)".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(2)],
            }]
        );
    }

    #[test]
    fn return_count_distinct_variable_uses_alias() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN count(DISTINCT n) AS total");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["total".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(3)],
            }]
        );
    }

    #[test]
    fn return_count_property_counts_non_null_property_values() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN count(n.deleted) AS deleted");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["deleted".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(1)],
            }]
        );
    }

    #[test]
    fn return_count_property_zero_for_no_matches() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Missing) RETURN count(n.name)");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["count(n.name)".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(0)],
            }]
        );
    }

    #[test]
    fn return_count_distinct_property_counts_distinct_non_null_values() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan =
            parse_and_plan("MATCH (n:Person) RETURN count(DISTINCT n.active) AS active_values");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["active_values".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(2)],
            }]
        );
    }

    #[test]
    fn return_count_distinct_property_zero_for_no_matches() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Missing) RETURN count(DISTINCT n.name)");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["count(DISTINCT n.name)".to_string()]);
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![Value::Integer(0)],
            }]
        );
    }

    #[test]
    fn return_scalar_literals_are_projected_per_row() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan =
            parse_and_plan("MATCH (n:Person) RETURN n.name, 1 AS one, true AS ok ORDER BY n.name");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["n.name".to_string(), "one".to_string(), "ok".to_string()]
        );
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values.clone())
                .collect::<Vec<_>>(),
            vec![
                vec![
                    Value::String("Alice".to_string()),
                    Value::Integer(1),
                    Value::Boolean(true),
                ],
                vec![
                    Value::String("Bob".to_string()),
                    Value::Integer(1),
                    Value::Boolean(true),
                ],
                vec![
                    Value::String("Carol".to_string()),
                    Value::Integer(1),
                    Value::Boolean(true),
                ],
            ]
        );
    }

    #[test]
    fn return_scalar_parameter_is_projected_per_row() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name, $tag AS tag ORDER BY n.name");
        let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

        let result = execute(&storage, plan, &params).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["n.name".to_string(), "tag".to_string()]
        );
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values.clone())
                .collect::<Vec<_>>(),
            vec![
                vec![
                    Value::String("Alice".to_string()),
                    Value::String("person".to_string()),
                ],
                vec![
                    Value::String("Bob".to_string()),
                    Value::String("person".to_string()),
                ],
                vec![
                    Value::String("Carol".to_string()),
                    Value::String("person".to_string()),
                ],
            ]
        );
    }

    #[test]
    fn return_graph_functions_project_entity_metadata() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) \
             RETURN labels(a), type(r) AS rel_type",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["labels(a)".to_string(), "rel_type".to_string()]
        );
        assert_eq!(
            result.rows,
            vec![
                Record {
                    values: vec![
                        Value::List(vec![Value::String("Person".to_string())]),
                        Value::String("KNOWS".to_string()),
                    ],
                },
                Record {
                    values: vec![
                        Value::List(vec![Value::String("Person".to_string())]),
                        Value::String("KNOWS".to_string()),
                    ],
                },
            ]
        );
    }

    #[test]
    fn return_graph_functions_validate_binding_kind() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let labels_plan = parse_and_plan("MATCH (a)-[r:KNOWS]->(b) RETURN labels(r)");
        let type_plan = parse_and_plan("MATCH (n:Person) RETURN type(n)");

        let labels_error =
            execute(&storage, labels_plan, &Params::new()).expect_err("labels relationship");
        let type_error = execute(&storage, type_plan, &Params::new()).expect_err("type node");

        assert!(matches!(labels_error, Error::Validation(message) if message.contains("labels")));
        assert!(matches!(type_error, Error::Validation(message) if message.contains("type")));
    }

    #[test]
    fn return_properties_function_projects_entity_properties() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN properties(a) AS node_props, properties(r)",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["node_props".to_string(), "properties(r)".to_string()]
        );
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![
                    Value::Map(props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ])),
                    Value::Map(props([("since", Value::Integer(2020))])),
                ],
            }]
        );
    }

    #[test]
    fn return_keys_function_projects_entity_property_names() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN keys(a) AS node_keys, keys(r)",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["node_keys".to_string(), "keys(r)".to_string()]
        );
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![
                    Value::List(vec![
                        Value::String("active".to_string()),
                        Value::String("age".to_string()),
                        Value::String("name".to_string()),
                    ]),
                    Value::List(vec![Value::String("since".to_string())]),
                ],
            }]
        );
    }

    #[test]
    fn return_element_id_function_projects_external_ids() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN elementId(a) AS node_id, elementId(r)",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result.columns,
            vec!["node_id".to_string(), "elementId(r)".to_string()]
        );
        assert_eq!(
            result.rows,
            vec![Record {
                values: vec![
                    Value::String("alice".to_string()),
                    Value::String("knows-1".to_string()),
                ],
            }]
        );
    }

    #[test]
    fn missing_return_parameter_is_validation_error_without_matching_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Missing) RETURN $tag AS tag");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing return parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("tag")));
    }

    #[test]
    fn missing_parameter_is_validation_error() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (a:Person {name: $name}) RETURN a.name");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("name")));
    }

    #[test]
    fn where_filters_by_property_equality_with_parameter() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE n.name = $name RETURN n.name");
        let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

        let result = execute(&storage, plan, &params).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![Value::String("Alice".to_string())]
        );
    }

    #[test]
    fn where_filters_by_numeric_comparison_and_boolean_logic() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan =
            parse_and_plan("MATCH (n:Person) WHERE n.age >= 18 AND n.active = true RETURN n.name");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![Value::String("Alice".to_string())]
        );
    }

    #[test]
    fn where_in_filters_by_literal_lists() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) WHERE n.name IN ['Alice', 'Carol'] RETURN n.name ORDER BY n.name",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Alice".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
    }

    #[test]
    fn where_in_filters_by_parameter_list_and_numeric_equality() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan =
            parse_and_plan("MATCH (n:Person) WHERE n.age IN $ages RETURN n.name ORDER BY n.name");
        let params = Params::from([(
            "ages".to_string(),
            Value::List(vec![Value::Float(17.0), Value::Integer(30)]),
        )]);

        let result = execute(&storage, plan, &params).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ]
        );
    }

    #[test]
    fn where_in_handles_null_and_not() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let null_plan = parse_and_plan(
            "MATCH (n:Person) WHERE n.deleted IN [null] RETURN n.name ORDER BY n.name",
        );
        let not_plan = parse_and_plan(
            "MATCH (n:Person) WHERE NOT (n.name IN ['Alice']) RETURN n.name ORDER BY n.name",
        );

        let null_result = execute(&storage, null_plan, &Params::new()).expect("execute null IN");
        let not_result = execute(&storage, not_plan, &Params::new()).expect("execute NOT IN");

        assert_eq!(
            null_result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ]
        );
        assert_eq!(
            not_result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
    }

    #[test]
    fn where_in_rejects_non_list_parameter() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE n.name IN $names RETURN n.name");
        let params = Params::from([("names".to_string(), Value::String("Alice".to_string()))]);

        let error = execute(&storage, plan, &params).expect_err("non-list IN parameter");

        assert!(
            matches!(error, Error::Validation(message) if message.contains("IN") && message.contains("names"))
        );
    }

    #[test]
    fn where_in_rejects_non_list_parameter_without_matching_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Missing) WHERE n.name IN $names RETURN n.name");
        let params = Params::from([("names".to_string(), Value::String("Alice".to_string()))]);

        let error = execute(&storage, plan, &params).expect_err("non-list IN parameter");

        assert!(
            matches!(error, Error::Validation(message) if message.contains("IN") && message.contains("names"))
        );
    }

    #[test]
    fn where_in_rejects_non_list_parameter_when_boolean_short_circuits() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE 1 = 1 OR n.name IN $names RETURN n.name");
        let params = Params::from([("names".to_string(), Value::String("Alice".to_string()))]);

        let error = execute(&storage, plan, &params).expect_err("non-list IN parameter");

        assert!(
            matches!(error, Error::Validation(message) if message.contains("IN") && message.contains("names"))
        );
    }

    #[test]
    fn where_string_predicates_filter_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let starts = parse_and_plan("MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n.name");
        let ends = parse_and_plan("MATCH (n:Person) WHERE n.name ENDS WITH 'l' RETURN n.name");
        let contains = parse_and_plan(
            "MATCH (n:Person) WHERE n.name CONTAINS 'o' RETURN n.name ORDER BY n.name",
        );

        let starts = execute(&storage, starts, &Params::new()).expect("starts");
        let ends = execute(&storage, ends, &Params::new()).expect("ends");
        let contains = execute(&storage, contains, &Params::new()).expect("contains");

        assert_eq!(
            starts
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![Value::String("Alice".to_string())]
        );
        assert_eq!(
            ends.rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![Value::String("Carol".to_string())]
        );
        assert_eq!(
            contains
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
    }

    #[test]
    fn where_string_predicate_uses_parameter_and_not() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) WHERE NOT (n.name STARTS WITH $prefix) RETURN n.name ORDER BY n.name",
        );
        let params = Params::from([("prefix".to_string(), Value::String("A".to_string()))]);

        let result = execute(&storage, plan, &params).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
    }

    #[test]
    fn where_string_predicate_non_string_operands_are_false() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let left_non_string =
            parse_and_plan("MATCH (n:Person) WHERE n.age CONTAINS '3' RETURN n.name");
        let right_non_string =
            parse_and_plan("MATCH (n:Person) WHERE n.name CONTAINS n.age RETURN n.name");

        let left_non_string =
            execute(&storage, left_non_string, &Params::new()).expect("execute query");
        let right_non_string =
            execute(&storage, right_non_string, &Params::new()).expect("execute query");

        assert!(left_non_string.rows.is_empty());
        assert!(right_non_string.rows.is_empty());
    }

    #[test]
    fn where_string_predicate_allows_operands_on_both_sides() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE 'Alice' ENDS WITH n.name RETURN n.name");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![Value::String("Alice".to_string())]
        );
    }

    #[test]
    fn where_filters_with_not_or_and_null_checks() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) WHERE NOT n.deleted IS NOT NULL OR n.name = 'Bob' RETURN n.name",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 2);
    }

    #[test]
    fn where_missing_property_is_null() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE n.deleted IS NULL RETURN n.name");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 2);
    }

    #[test]
    fn where_missing_parameter_is_validation_error() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE n.name = $name RETURN n.name");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("name")));
    }

    #[test]
    fn where_missing_parameter_is_validation_error_without_matching_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Missing) WHERE n.name = $name RETURN n.name");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("name")));
    }

    #[test]
    fn where_missing_parameter_is_validation_error_when_boolean_short_circuits() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) WHERE 1 = 1 OR n.name = $name RETURN n.name");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("name")));
    }

    #[test]
    fn order_by_sorts_projected_rows_ascending_and_descending() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let ascending = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name");
        let descending = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name DESC");

        let ascending = execute(&storage, ascending, &Params::new()).expect("execute ascending");
        let descending = execute(&storage, descending, &Params::new()).expect("execute descending");

        assert_eq!(
            ascending
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
        assert_eq!(
            descending
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Carol".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Alice".to_string()),
            ]
        );
    }

    #[test]
    fn order_by_uses_multiple_keys() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) RETURN n.name, n.active ORDER BY n.active DESC, n.name ASC",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
    }

    #[test]
    fn order_by_sorts_null_before_non_null_ascending() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name, n.deleted ORDER BY n.deleted");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
    }

    #[test]
    fn return_aliases_name_projected_columns() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) RETURN n.name AS name, n AS node ORDER BY name LIMIT 1",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["name".to_string(), "node".to_string()]);
        assert_eq!(result.rows[0].values[0], Value::String("Alice".to_string()));
    }

    #[test]
    fn order_by_uses_return_alias() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name AS name ORDER BY name DESC");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Carol".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Alice".to_string()),
            ]
        );
    }

    #[test]
    fn order_by_uses_original_expression_when_return_has_alias() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name AS name ORDER BY n.name DESC");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.columns, vec!["name".to_string()]);
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Carol".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Alice".to_string()),
            ]
        );
    }

    #[test]
    fn return_distinct_removes_duplicate_single_column_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN DISTINCT n.active ORDER BY n.active");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![Value::Boolean(false), Value::Boolean(true)]
        );
    }

    #[test]
    fn return_distinct_removes_duplicate_multi_column_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active, n.deleted AS deleted ORDER BY active, deleted",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 2);
        assert_eq!(
            result.columns,
            vec!["active".to_string(), "deleted".to_string()]
        );
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row.values.clone())
                .collect::<Vec<_>>(),
            vec![
                vec![Value::Boolean(false), Value::Boolean(true)],
                vec![Value::Boolean(true), Value::Null],
            ]
        );
    }

    #[test]
    fn return_distinct_is_applied_before_skip_and_limit() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active SKIP 1 LIMIT 2",
        );

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, vec![Value::Boolean(true)]);
    }

    #[test]
    fn limit_literal_and_parameter_truncate_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let literal = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT 2");
        let parameter =
            parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT $limit");
        let params = Params::from([("limit".to_string(), Value::Integer(1))]);

        let literal = execute(&storage, literal, &Params::new()).expect("execute literal limit");
        let parameter = execute(&storage, parameter, &params).expect("execute parameter limit");

        assert_eq!(literal.rows.len(), 2);
        assert_eq!(parameter.rows.len(), 1);
    }

    #[test]
    fn invalid_limit_parameter_is_validation_error() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name LIMIT $limit");
        let params = Params::from([("limit".to_string(), Value::String("two".to_string()))]);

        let error = execute(&storage, plan, &params).expect_err("invalid limit");

        assert!(matches!(error, Error::Validation(message) if message.contains("LIMIT")));
    }

    #[test]
    fn skip_literal_and_parameter_drop_projected_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let literal = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 1");
        let parameter = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP $skip");
        let params = Params::from([("skip".to_string(), Value::Integer(2))]);

        let literal = execute(&storage, literal, &Params::new()).expect("execute literal skip");
        let parameter = execute(&storage, parameter, &params).expect("execute parameter skip");

        assert_eq!(
            literal
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ]
        );
        assert_eq!(
            parameter
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            vec![Value::String("Carol".to_string())]
        );
    }

    #[test]
    fn skip_is_applied_before_limit() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 1 LIMIT 1");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![Value::String("Bob".to_string())]
        );
    }

    #[test]
    fn skip_beyond_row_count_returns_no_rows() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 99");

        let result = execute(&storage, plan, &Params::new()).expect("execute query");

        assert!(result.rows.is_empty());
    }

    #[test]
    fn missing_skip_parameter_is_validation_error() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name SKIP $skip");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing skip");

        assert!(matches!(error, Error::Validation(message) if message.contains("skip")));
    }

    #[test]
    fn invalid_skip_parameter_is_validation_error() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (n:Person) RETURN n.name SKIP $skip");
        let params = Params::from([("skip".to_string(), Value::String("two".to_string()))]);

        let error = execute(&storage, plan, &params).expect_err("invalid skip");

        assert!(matches!(error, Error::Validation(message) if message.contains("SKIP")));
    }

    fn parse_and_plan(query: &str) -> crate::cypher::planner::Plan {
        plan(parse_query(query).expect("parse query")).expect("plan query")
    }

    struct Fixture {
        _dir: TempDir,
        storage: Storage,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().expect("create temp dir");
            let nodes_path = dir.path().join("nodes.jsonl");
            let relationships_path = dir.path().join("relationships.jsonl");

            write(
                &nodes_path,
                [
                    r#"{"id":"alice","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}"#,
                    r#"{"id":"bob","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}"#,
                    r#"{"id":"carol","labels":["Person"],"properties":{"name":"Carol","age":41,"active":false,"deleted":true}}"#,
                ],
            );
            write(
                &relationships_path,
                [
                    r#"{"id":"knows-1","start":"alice","end":"bob","type":"KNOWS","properties":{"since":2020}}"#,
                    r#"{"id":"likes-1","start":"carol","end":"alice","type":"LIKES","properties":{"reason":"mentor"}}"#,
                    r#"{"id":"loop-1","start":"alice","end":"alice","type":"KNOWS","properties":{"kind":"self"}}"#,
                ],
            );

            let storage = Storage::load(&nodes_path, &relationships_path).expect("load storage");

            Self { _dir: dir, storage }
        }

        fn storage(&self) -> Storage {
            self.storage.clone()
        }
    }

    fn write(path: &Path, lines: impl IntoIterator<Item = &'static str>) {
        fs::write(path, lines.into_iter().collect::<Vec<_>>().join("\n")).expect("write fixture");
    }

    fn props(items: impl IntoIterator<Item = (&'static str, Value)>) -> crate::value::Properties {
        items
            .into_iter()
            .map(|(key, value)| (key.to_string(), value))
            .collect()
    }
}
