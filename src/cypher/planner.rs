#![allow(dead_code)]

use std::collections::BTreeMap;

use crate::cypher::ast::{
    Operand, OrderItem, Pattern, Predicate, Query, ReturnExpression, ReturnItem, ReturnProjection,
    RowCount,
};
use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub distinct: bool,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
    pub bound_variables: Vec<String>,
}

pub fn plan(query: Query) -> Result<Plan> {
    let bound_variables = collect_bound_variables(&query.pattern)?;

    let returns = expand_returns(&query.returns, &bound_variables);

    for return_item in &returns {
        validate_return_item(return_item, &bound_variables)?;
    }
    validate_aggregate_returns(&returns)?;

    validate_predicate_variables(query.predicate.as_ref(), &bound_variables)?;
    validate_order_by(&query.order_by, &returns, &bound_variables)?;
    validate_row_count("SKIP", query.skip.as_ref())?;
    validate_row_count("LIMIT", query.limit.as_ref())?;

    Ok(Plan {
        pattern: query.pattern,
        predicate: query.predicate,
        distinct: query.distinct,
        returns,
        order_by: query.order_by,
        skip: query.skip,
        limit: query.limit,
        bound_variables,
    })
}

fn expand_returns(returns: &ReturnProjection, bound_variables: &[String]) -> Vec<ReturnItem> {
    match returns {
        ReturnProjection::Items(items) => items
            .iter()
            .flat_map(|item| match item.expression {
                ReturnExpression::Star => expanded_star_items(bound_variables),
                _ => vec![item.clone()],
            })
            .collect(),
        ReturnProjection::Star => expanded_star_items(bound_variables),
    }
}

fn expanded_star_items(bound_variables: &[String]) -> Vec<ReturnItem> {
    bound_variables
        .iter()
        .cloned()
        .map(|variable| ReturnItem {
            expression: ReturnExpression::Variable(variable),
            alias: None,
        })
        .collect()
}

fn validate_return_item(item: &ReturnItem, bound_variables: &[String]) -> Result<()> {
    match &item.expression {
        ReturnExpression::Star => Ok(()),
        ReturnExpression::Variable(variable)
        | ReturnExpression::Property { variable, .. }
        | ReturnExpression::PropertyWildcard(variable) => {
            validate_return_variable(variable, bound_variables)
        }
        ReturnExpression::Labels(variable)
        | ReturnExpression::Type(variable)
        | ReturnExpression::Properties(variable)
        | ReturnExpression::Keys(variable)
        | ReturnExpression::ElementId(variable) => {
            validate_return_variable(variable, bound_variables)
        }
        ReturnExpression::Scalar(_) => Ok(()),
        ReturnExpression::CountStar => Ok(()),
        ReturnExpression::CountVariable(variable) => {
            validate_return_variable(variable, bound_variables)
        }
        ReturnExpression::CountDistinctVariable(variable) => {
            validate_return_variable(variable, bound_variables)
        }
        ReturnExpression::CountProperty { variable, .. } => {
            validate_return_variable(variable, bound_variables)
        }
        ReturnExpression::CountDistinctProperty { variable, .. } => {
            validate_return_variable(variable, bound_variables)
        }
    }
}

fn validate_aggregate_returns(returns: &[ReturnItem]) -> Result<()> {
    if returns.iter().any(return_item_is_aggregate) && returns.len() != 1 {
        Err(Error::Validation(
            "aggregate RETURN items cannot be mixed with other return items".to_string(),
        ))
    } else {
        Ok(())
    }
}

fn return_item_is_aggregate(item: &ReturnItem) -> bool {
    return_expression_is_count(&item.expression)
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

fn validate_return_variable(variable: &str, bound_variables: &[String]) -> Result<()> {
    if bound_variables.iter().any(|bound| bound == variable) {
        Ok(())
    } else {
        Err(Error::Validation(format!(
            "RETURN variable `{variable}` is not bound by the MATCH pattern"
        )))
    }
}

fn validate_order_by(
    order_by: &[OrderItem],
    returns: &[ReturnItem],
    bound_variables: &[String],
) -> Result<()> {
    for order_item in order_by {
        let matches_alias = order_by_matches_alias(&order_item.item, returns);

        if !matches_alias {
            validate_order_expression(&order_item.item.expression, bound_variables)?;
        }

        let matches_return = returns
            .iter()
            .any(|return_item| return_expression_matches(return_item, &order_item.item));
        let allowed_non_projected_aggregate =
            return_expression_is_count(&order_item.item.expression)
                && returns.iter().all(return_item_is_aggregate);

        if !matches_alias && !matches_return && !allowed_non_projected_aggregate {
            return Err(Error::Validation(format!(
                "ORDER BY item `{}` must also appear in RETURN",
                return_column(&order_item.item)
            )));
        }
    }

    Ok(())
}

fn return_expression_matches(left: &ReturnItem, right: &ReturnItem) -> bool {
    left.expression == right.expression
}

fn order_by_matches_alias(order_item: &ReturnItem, returns: &[ReturnItem]) -> bool {
    let ReturnExpression::Variable(alias) = &order_item.expression else {
        return false;
    };

    returns
        .iter()
        .any(|return_item| return_item.alias.as_deref() == Some(alias.as_str()))
}

fn validate_order_expression(
    expression: &ReturnExpression,
    bound_variables: &[String],
) -> Result<()> {
    match expression {
        ReturnExpression::Star => Err(Error::Validation("ORDER BY * is not supported".to_string())),
        ReturnExpression::Variable(variable)
        | ReturnExpression::Property { variable, .. }
        | ReturnExpression::PropertyWildcard(variable) => {
            if bound_variables.iter().any(|bound| bound == variable) {
                Ok(())
            } else {
                Err(Error::Validation(format!(
                    "ORDER BY variable `{variable}` is not bound by the MATCH pattern"
                )))
            }
        }
        ReturnExpression::Scalar(_) => Ok(()),
        ReturnExpression::Labels(_)
        | ReturnExpression::Type(_)
        | ReturnExpression::Properties(_)
        | ReturnExpression::Keys(_)
        | ReturnExpression::ElementId(_) => {
            validate_order_graph_function(expression, bound_variables)
        }
        ReturnExpression::CountStar
        | ReturnExpression::CountVariable(_)
        | ReturnExpression::CountDistinctVariable(_)
        | ReturnExpression::CountProperty { .. }
        | ReturnExpression::CountDistinctProperty { .. } => {
            validate_order_count_expression(expression, bound_variables)
        }
    }
}

fn validate_order_graph_function(
    expression: &ReturnExpression,
    bound_variables: &[String],
) -> Result<()> {
    let variable = match expression {
        ReturnExpression::Labels(variable)
        | ReturnExpression::Type(variable)
        | ReturnExpression::Properties(variable)
        | ReturnExpression::Keys(variable)
        | ReturnExpression::ElementId(variable) => variable,
        _ => {
            return Err(Error::Execution(
                "non-graph function passed to graph function validation".to_string(),
            ))
        }
    };

    if bound_variables.iter().any(|bound| bound == variable) {
        Ok(())
    } else {
        Err(Error::Validation(format!(
            "ORDER BY variable `{variable}` is not bound by the MATCH pattern"
        )))
    }
}

fn validate_order_count_expression(
    expression: &ReturnExpression,
    bound_variables: &[String],
) -> Result<()> {
    match expression {
        ReturnExpression::CountStar => Ok(()),
        ReturnExpression::CountVariable(variable)
        | ReturnExpression::CountDistinctVariable(variable) => {
            if bound_variables.iter().any(|bound| bound == variable) {
                Ok(())
            } else {
                Err(Error::Validation(format!(
                    "ORDER BY variable `{variable}` is not bound by the MATCH pattern"
                )))
            }
        }
        ReturnExpression::CountProperty { variable, .. }
        | ReturnExpression::CountDistinctProperty { variable, .. } => {
            if bound_variables.iter().any(|bound| bound == variable) {
                Ok(())
            } else {
                Err(Error::Validation(format!(
                    "ORDER BY variable `{variable}` is not bound by the MATCH pattern"
                )))
            }
        }
        _ => Err(Error::Execution(
            "non-count expression passed to count validation".to_string(),
        )),
    }
}

fn validate_row_count(name: &str, row_count: Option<&RowCount>) -> Result<()> {
    if let Some(row_count) = row_count {
        match row_count {
            RowCount::Literal(value) if *value < 0 => {
                return Err(Error::Validation(format!(
                    "{name} literal must be a non-negative integer"
                )))
            }
            RowCount::InvalidLiteral(value) => {
                return Err(Error::Validation(format!(
                    "{name} literal `{value}` must be a non-negative integer"
                )))
            }
            RowCount::Literal(_) | RowCount::Parameter(_) => {}
        }
    }

    Ok(())
}

fn return_column(item: &ReturnItem) -> String {
    item.alias
        .as_ref()
        .map_or_else(|| return_expression_column(&item.expression), Clone::clone)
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

fn scalar_expression_column(expression: &crate::cypher::ast::Expression) -> String {
    match expression {
        crate::cypher::ast::Expression::Literal(value) => scalar_literal_column(value),
        crate::cypher::ast::Expression::Parameter(name) => format!("${name}"),
    }
}

fn scalar_literal_column(value: &crate::value::Value) -> String {
    match value {
        crate::value::Value::Null => "null".to_string(),
        crate::value::Value::Boolean(value) => value.to_string(),
        crate::value::Value::Integer(value) => value.to_string(),
        crate::value::Value::Float(value) => value.to_string(),
        crate::value::Value::String(value) => quoted_string_column(value),
        crate::value::Value::List(_)
        | crate::value::Value::Map(_)
        | crate::value::Value::Node(_)
        | crate::value::Value::Relationship(_) => format!("{value:?}"),
    }
}

fn quoted_string_column(value: &str) -> String {
    let escaped = value.replace('\\', "\\\\").replace('\'', "\\'");
    format!("'{escaped}'")
}

fn validate_predicate_variables(
    predicate: Option<&Predicate>,
    bound_variables: &[String],
) -> Result<()> {
    if let Some(predicate) = predicate {
        validate_predicate(predicate, bound_variables)?;
    }

    Ok(())
}

fn validate_predicate(predicate: &Predicate, bound_variables: &[String]) -> Result<()> {
    match predicate {
        Predicate::Comparison { left, right, .. } => {
            validate_operand(left, bound_variables)?;
            validate_operand(right, bound_variables)
        }
        Predicate::In { item, list } => {
            validate_operand(item, bound_variables)?;
            validate_operand(list, bound_variables)
        }
        Predicate::StringMatch { left, right, .. } => {
            validate_operand(left, bound_variables)?;
            validate_operand(right, bound_variables)
        }
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            validate_predicate(left, bound_variables)?;
            validate_predicate(right, bound_variables)
        }
        Predicate::Not(inner) => validate_predicate(inner, bound_variables),
        Predicate::IsNull(operand) | Predicate::IsNotNull(operand) => {
            validate_operand(operand, bound_variables)
        }
    }
}

fn validate_operand(operand: &Operand, bound_variables: &[String]) -> Result<()> {
    let variable = match operand {
        Operand::Property { variable, .. } | Operand::Variable(variable) => Some(variable),
        Operand::Literal(_) | Operand::Parameter(_) => None,
    };

    if let Some(variable) = variable {
        if !bound_variables.iter().any(|bound| bound == variable) {
            return Err(Error::Validation(format!(
                "WHERE variable `{variable}` is not bound by the MATCH pattern"
            )));
        }
    }

    Ok(())
}

fn collect_bound_variables(pattern: &Pattern) -> Result<Vec<String>> {
    let mut bound_variables = Vec::new();
    let mut bindings = BTreeMap::new();

    bind_variable(
        &mut bound_variables,
        &mut bindings,
        pattern.start.variable.as_ref(),
        BindingKind::Node,
    )?;

    for chain in &pattern.chains {
        if chain.left_variable.is_none() {
            return Err(Error::UnsupportedQueryFeature(
                "anonymous chain source nodes are not supported".to_string(),
            ));
        }

        bind_variable(
            &mut bound_variables,
            &mut bindings,
            chain.relationship.variable.as_ref(),
            BindingKind::Relationship,
        )?;
        bind_variable(
            &mut bound_variables,
            &mut bindings,
            chain.node.variable.as_ref(),
            BindingKind::Node,
        )?;
    }

    Ok(bound_variables)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BindingKind {
    Node,
    Relationship,
}

fn bind_variable(
    bound_variables: &mut Vec<String>,
    bindings: &mut BTreeMap<String, BindingKind>,
    variable: Option<&String>,
    kind: BindingKind,
) -> Result<()> {
    if let Some(variable) = variable {
        if let Some(existing) = bindings.get(variable) {
            if existing != &kind {
                return Err(Error::Validation(format!(
                    "variable `{variable}` cannot bind both a node and a relationship"
                )));
            }
        } else {
            bindings.insert(variable.clone(), kind);
            bound_variables.push(variable.clone());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::cypher::ast::{Predicate, ReturnExpression, ReturnItem, RowCount};
    use crate::cypher::parser::parse_query;
    use crate::error::Error;

    use super::plan;

    fn variable_expression(item: &ReturnItem) -> &str {
        match &item.expression {
            ReturnExpression::Variable(variable) => variable,
            expression => panic!("expected variable return expression, got {expression:?}"),
        }
    }

    fn property_expression(item: &ReturnItem) -> (&str, &str) {
        match &item.expression {
            ReturnExpression::Property { variable, key } => (variable, key),
            expression => panic!("expected property return expression, got {expression:?}"),
        }
    }

    #[test]
    fn rejects_return_variable_not_bound_by_pattern() {
        let query = parse_query("MATCH (person:Person) RETURN other").expect("parse query");

        let error = plan(query).expect_err("unbound return variable should fail validation");

        assert!(matches!(error, Error::Validation(message) if message.contains("other")));
    }

    #[test]
    fn accepts_bound_node_relationship_variables_and_property_projection() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b)<-[:LIKES]-() RETURN a, r, b.name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.bound_variables, vec!["a", "r", "b"]);
        assert_eq!(variable_expression(&plan.returns[0]), "a");
        assert_eq!(variable_expression(&plan.returns[1]), "r");
        assert_eq!(property_expression(&plan.returns[2]), ("b", "name"));
    }

    #[test]
    fn expands_return_star_to_bound_variables() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN *").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(
            plan.returns
                .iter()
                .map(variable_expression)
                .collect::<Vec<_>>(),
            vec!["a", "r", "b"]
        );
        assert!(plan.returns.iter().all(|item| matches!(
            item.expression,
            ReturnExpression::Variable(_)
        ) && item.alias.is_none()));
    }

    #[test]
    fn expands_mixed_return_star_in_item_order() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN a.name, *, type(r) AS rel_type")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(property_expression(&plan.returns[0]), ("a", "name"));
        assert_eq!(
            plan.returns
                .iter()
                .skip(1)
                .take(3)
                .map(variable_expression)
                .collect::<Vec<_>>(),
            vec!["a", "r", "b"]
        );
        assert!(matches!(
            plan.returns[4].expression,
            ReturnExpression::Type(_)
        ));
        assert_eq!(plan.returns[4].alias.as_deref(), Some("rel_type"));
    }

    #[test]
    fn accepts_order_by_expanded_return_star_variable() {
        let query =
            parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN * ORDER BY a").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn accepts_order_by_expanded_mixed_return_star_variable() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN a.name, * ORDER BY b")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn accepts_return_count_expressions() {
        let star = plan(parse_query("MATCH (n:Person) RETURN count(*)").expect("parse query"))
            .expect("plan count star");
        let variable =
            plan(parse_query("MATCH (n:Person) RETURN count(n) AS total").expect("parse query"))
                .expect("plan count variable");
        let distinct = plan(
            parse_query("MATCH (n:Person) RETURN count(DISTINCT n) AS total").expect("parse query"),
        )
        .expect("plan count distinct variable");
        let property = plan(
            parse_query("MATCH (n:Person) RETURN count(n.name) AS total").expect("parse query"),
        )
        .expect("plan count property");
        let distinct_property = plan(
            parse_query("MATCH (n:Person) RETURN count(DISTINCT n.name) AS total")
                .expect("parse query"),
        )
        .expect("plan count distinct property");

        assert_eq!(star.returns.len(), 1);
        assert_eq!(variable.returns.len(), 1);
        assert_eq!(distinct.returns.len(), 1);
        assert_eq!(property.returns.len(), 1);
        assert_eq!(distinct_property.returns.len(), 1);
    }

    #[test]
    fn accepts_return_scalar_expressions() {
        let query = parse_query("MATCH (n:Person) RETURN n.name, 1 AS one, $tag AS tag")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.returns.len(), 3);
    }

    #[test]
    fn accepts_return_graph_functions() {
        let query =
            parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN labels(a) AS labels, type(r) AS rel_type")
                .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.returns.len(), 2);
    }

    #[test]
    fn accepts_return_properties_function() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN properties(a), properties(r)")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.returns.len(), 2);
    }

    #[test]
    fn accepts_return_keys_function() {
        let query =
            parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN keys(a), keys(r)").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.returns.len(), 2);
    }

    #[test]
    fn accepts_return_element_id_function() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN elementId(a), elementId(r)")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.returns.len(), 2);
    }

    #[test]
    fn accepts_order_by_returned_scalar_literal_expression() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name, 1 ORDER BY 1").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn accepts_order_by_returned_scalar_parameter_expression() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name, $tag ORDER BY $tag").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn rejects_order_by_scalar_expression_not_returned() {
        let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY 1").expect("parse query");

        let error = plan(query).expect_err("ORDER BY scalar expression not returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_parameter() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name ORDER BY $tag").expect("parse query");

        let error = plan(query).expect_err("ORDER BY parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_graph_function_expression() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name ORDER BY labels(n)").expect("parse query");

        let error = plan(query).expect_err("ORDER BY graph function not returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_properties_expression() {
        let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY properties(n)")
            .expect("parse query");

        let error = plan(query).expect_err("ORDER BY properties not returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_keys_expression() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name ORDER BY keys(n)").expect("parse query");

        let error = plan(query).expect_err("ORDER BY keys not returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_element_id_expression() {
        let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY elementId(n)")
            .expect("parse query");

        let error = plan(query).expect_err("ORDER BY elementId not returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn accepts_order_by_returned_graph_function_expression() {
        let query = parse_query("MATCH (n:Person) RETURN elementId(n) ORDER BY elementId(n)")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn rejects_order_by_graph_function_not_returned() {
        let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY elementId(n)")
            .expect("parse query");

        let error = plan(query).expect_err("ORDER BY graph function not returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_mixed_scalar_and_count_returns() {
        let query = parse_query("MATCH (n:Person) RETURN count(n), 1").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_graph_function_and_count_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(n), labels(n)").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_properties_and_count_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(n), properties(n)").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_property_wildcard_and_count_returns() {
        let query = parse_query("MATCH (n:Person) RETURN count(n), n.*").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_keys_and_count_returns() {
        let query = parse_query("MATCH (n:Person) RETURN count(n), keys(n)").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_element_id_and_count_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(n), elementId(n)").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_return_graph_function_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN labels(m)").expect("parse query");

        let error = plan(query).expect_err("unbound graph function variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("RETURN")));
    }

    #[test]
    fn rejects_return_properties_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN properties(m)").expect("parse query");

        let error = plan(query).expect_err("unbound properties variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("RETURN")));
    }

    #[test]
    fn accepts_return_property_wildcard_bound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN n.*").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert!(matches!(
            plan.returns[0].expression,
            ReturnExpression::PropertyWildcard(_)
        ));
    }

    #[test]
    fn rejects_return_property_wildcard_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN m.*").expect("parse query");

        let error = plan(query).expect_err("unbound property wildcard variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn rejects_return_keys_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN keys(m)").expect("parse query");

        let error = plan(query).expect_err("unbound keys variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("RETURN")));
    }

    #[test]
    fn rejects_return_element_id_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN elementId(m)").expect("parse query");

        let error = plan(query).expect_err("unbound elementId variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("RETURN")));
    }

    #[test]
    fn rejects_return_count_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN count(m)").expect("parse query");

        let error = plan(query).expect_err("unbound count variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn rejects_return_count_distinct_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN count(DISTINCT m)").expect("parse query");

        let error = plan(query).expect_err("unbound count distinct variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn rejects_return_count_property_unbound_variable() {
        let query = parse_query("MATCH (n:Person) RETURN count(m.name)").expect("parse query");

        let error = plan(query).expect_err("unbound count property variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn rejects_return_count_distinct_property_unbound_variable() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(DISTINCT m.name)").expect("parse query");

        let error = plan(query).expect_err("unbound count distinct property variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn rejects_mixed_aggregate_and_non_aggregate_returns() {
        let query = parse_query("MATCH (n:Person) RETURN count(n), n").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_count_distinct_and_non_aggregate_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(DISTINCT n), n").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_count_property_and_non_aggregate_returns() {
        let query = parse_query("MATCH (n:Person) RETURN count(n.name), n").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn rejects_mixed_count_distinct_property_and_non_aggregate_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(DISTINCT n.name), n").expect("parse query");

        let error = plan(query).expect_err("mixed aggregate return");

        assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
    }

    #[test]
    fn accepts_non_projected_order_by_count_expression_for_aggregate_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(n) ORDER BY count(*)").expect("parse query");

        let plan = plan(query).expect("plan aggregate order");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn accepts_non_projected_order_by_count_forms_for_aggregate_returns() {
        for query in [
            "MATCH (n:Person) RETURN count(*) ORDER BY count(n)",
            "MATCH (n:Person) RETURN count(*) ORDER BY count(DISTINCT n)",
            "MATCH (n:Person) RETURN count(*) ORDER BY count(n.name)",
            "MATCH (n:Person) RETURN count(*) ORDER BY count(DISTINCT n.name)",
        ] {
            let plan = plan(parse_query(query).expect("parse query")).expect("plan query");

            assert_eq!(plan.order_by.len(), 1);
        }
    }

    #[test]
    fn rejects_non_projected_order_by_count_expression_for_non_aggregate_returns() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name ORDER BY count(*)").expect("parse query");

        let error = plan(query).expect_err("ORDER BY aggregate expression");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn accepts_order_by_returned_count_expressions() {
        let star =
            parse_query("MATCH (n:Person) RETURN count(*) ORDER BY count(*)").expect("parse query");
        let variable =
            parse_query("MATCH (n:Person) RETURN count(n) ORDER BY count(n)").expect("parse query");
        let distinct =
            parse_query("MATCH (n:Person) RETURN count(DISTINCT n) ORDER BY count(DISTINCT n)")
                .expect("parse query");
        let property = parse_query("MATCH (n:Person) RETURN count(n.name) ORDER BY count(n.name)")
            .expect("parse query");
        let distinct_property = parse_query(
            "MATCH (n:Person) RETURN count(DISTINCT n.name) ORDER BY count(DISTINCT n.name)",
        )
        .expect("parse query");

        let star_plan = plan(star).expect("plan count star order");
        let variable_plan = plan(variable).expect("plan count variable order");
        let distinct_plan = plan(distinct).expect("plan count distinct variable order");
        let property_plan = plan(property).expect("plan count property order");
        let distinct_property_plan =
            plan(distinct_property).expect("plan count distinct property order");

        assert_eq!(star_plan.order_by.len(), 1);
        assert_eq!(variable_plan.order_by.len(), 1);
        assert_eq!(distinct_plan.order_by.len(), 1);
        assert_eq!(property_plan.order_by.len(), 1);
        assert_eq!(distinct_property_plan.order_by.len(), 1);
    }

    #[test]
    fn rejects_order_by_count_unbound_variable() {
        let query =
            parse_query("MATCH (n:Person) RETURN count(n) ORDER BY count(m)").expect("parse query");

        let error = plan(query).expect_err("ORDER BY count unbound variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_property_with_return_star_only() {
        let query = parse_query("MATCH (n:Person) RETURN * ORDER BY n.name").expect("parse query");

        let error = plan(query).expect_err("ORDER BY property is not projected");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn accepts_where_variables_bound_by_pattern() {
        let query =
            parse_query("MATCH (n)-[r]->(m) WHERE n.age >= 18 AND r.since IS NOT NULL RETURN m")
                .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert!(plan.predicate.is_some());
    }

    #[test]
    fn accepts_where_in_bound_property_and_parameter_list() {
        let query = parse_query("MATCH (n:Person) WHERE n.name IN $names RETURN n.name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert!(matches!(plan.predicate, Some(Predicate::In { .. })));
    }

    #[test]
    fn accepts_where_string_predicate_bound_operands() {
        let query = parse_query("MATCH (n:Person) WHERE n.name STARTS WITH $prefix RETURN n.name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert!(matches!(
            plan.predicate,
            Some(Predicate::StringMatch { .. })
        ));
    }

    #[test]
    fn rejects_where_string_predicate_unbound_variable() {
        let query = parse_query("MATCH (n:Person) WHERE missing.name CONTAINS 'A' RETURN n.name")
            .expect("parse query");

        let error = plan(query).expect_err("unbound string predicate variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
    }

    #[test]
    fn rejects_where_in_unbound_left_variable() {
        let query = parse_query("MATCH (n:Person) WHERE missing.name IN ['Alice'] RETURN n.name")
            .expect("parse query");

        let error = plan(query).expect_err("unbound IN left variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
    }

    #[test]
    fn rejects_where_property_variable_not_bound_by_pattern() {
        let query =
            parse_query("MATCH (n) WHERE missing.name = 'Alice' RETURN n").expect("parse query");

        let error = plan(query).expect_err("unbound WHERE variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
    }

    #[test]
    fn rejects_where_entity_variable_not_bound_by_pattern() {
        let query = parse_query("MATCH (n) WHERE missing IS NULL RETURN n").expect("parse query");

        let error = plan(query).expect_err("unbound WHERE variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
    }

    #[test]
    fn accepts_order_by_returned_items_and_limit() {
        let query = parse_query(
            "MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC, n.name ASC LIMIT 2",
        )
        .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 2);
        assert!(plan.limit.is_some());
    }

    #[test]
    fn carries_return_distinct_into_plan() {
        let query = parse_query("MATCH (n:Person) RETURN DISTINCT n.name").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert!(plan.distinct);
    }

    #[test]
    fn validates_order_by_alias_with_return_distinct() {
        let query = parse_query("MATCH (n:Person) RETURN DISTINCT n.name AS name ORDER BY name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert!(plan.distinct);
        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn accepts_order_by_return_alias() {
        let query = parse_query("MATCH (n:Person) RETURN n.name AS name ORDER BY name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn accepts_order_by_original_expression_when_return_has_alias() {
        let query = parse_query("MATCH (n:Person) RETURN n.name AS name ORDER BY n.name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.order_by.len(), 1);
    }

    #[test]
    fn rejects_unknown_order_by_alias() {
        let query = parse_query("MATCH (n:Person) RETURN n.name AS name ORDER BY missing")
            .expect("parse query");

        let error = plan(query).expect_err("unknown alias");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_item_not_in_return() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name ORDER BY n.age").expect("parse query");

        let error = plan(query).expect_err("ORDER BY item must be returned");

        assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
    }

    #[test]
    fn rejects_order_by_variable_not_bound_by_pattern() {
        let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY missing.name")
            .expect("parse query");

        let error = plan(query).expect_err("unbound ORDER BY variable");

        assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
    }

    #[test]
    fn rejects_negative_literal_limit() {
        let query = parse_query("MATCH (n:Person) RETURN n.name LIMIT -1").expect("parse query");

        let error = plan(query).expect_err("negative limit");

        assert!(matches!(error, Error::Validation(message) if message.contains("LIMIT")));
    }

    #[test]
    fn rejects_invalid_literal_limit_types_as_validation_errors() {
        for query in [
            "MATCH (n:Person) RETURN n.name LIMIT 1.5",
            "MATCH (n:Person) RETURN n.name LIMIT true",
            "MATCH (n:Person) RETURN n.name LIMIT null",
            "MATCH (n:Person) RETURN n.name LIMIT 'two'",
        ] {
            let query = parse_query(query).expect("parse query");

            let error = plan(query).expect_err("invalid limit literal");

            assert!(matches!(error, Error::Validation(message) if message.contains("LIMIT")));
        }
    }

    #[test]
    fn accepts_non_negative_literal_skip() {
        let query = parse_query("MATCH (n:Person) RETURN n.name SKIP 1").expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.skip, Some(RowCount::Literal(1)));
    }

    #[test]
    fn rejects_negative_literal_skip() {
        let query = parse_query("MATCH (n:Person) RETURN n.name SKIP -1").expect("parse query");

        let error = plan(query).expect_err("negative skip");

        assert!(matches!(error, Error::Validation(message) if message.contains("SKIP")));
    }

    #[test]
    fn rejects_invalid_literal_skip_types_as_validation_errors() {
        for query in [
            "MATCH (n:Person) RETURN n.name SKIP 1.5",
            "MATCH (n:Person) RETURN n.name SKIP true",
            "MATCH (n:Person) RETURN n.name SKIP null",
            "MATCH (n:Person) RETURN n.name SKIP 'two'",
        ] {
            let query = parse_query(query).expect("parse query");

            let error = plan(query).expect_err("invalid skip literal");

            assert!(matches!(error, Error::Validation(message) if message.contains("SKIP")));
        }
    }

    #[test]
    fn rejects_reusing_variable_for_node_and_relationship() {
        let query = parse_query("MATCH (a)-[a]->(b) RETURN a").expect("parse query");

        let error = plan(query).expect_err("same variable cannot bind node and relationship");

        assert!(matches!(error, Error::Validation(message) if message.contains("a")));
    }
}
