#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use crate::api::{Params, QueryResult, Record};
use crate::cypher::ast::{
    Direction, Expression, NodePattern, Pattern, PropertyPredicate, RelationshipPattern, ReturnItem,
};
use crate::cypher::planner::Plan;
use crate::error::{Error, Result};
use crate::storage::{Node, NodeId, Relationship, RelationshipId, Storage};
use crate::value::{NodeValue, RelationshipValue, Value};

#[derive(Clone, Debug, Default)]
#[allow(dead_code)]
pub struct Executor;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Binding {
    Node(NodeId),
    Relationship(RelationshipId),
}

type Row = BTreeMap<String, Binding>;

pub fn execute(storage: &Storage, plan: Plan, params: &Params) -> Result<QueryResult> {
    validate_params(&plan.pattern, params)?;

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
        }

        rows = next_rows;
    }

    let columns = plan.returns.iter().map(return_column).collect();
    let rows = rows
        .iter()
        .map(|row| project_row(storage, row, &plan.returns))
        .collect::<Result<Vec<_>>>()?;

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
        Some(Binding::Relationship(_)) => Err(Error::Execution(format!(
            "variable `{variable}` is bound to a relationship, not a node"
        ))),
        None => Err(Error::Execution(format!(
            "variable `{variable}` is not bound in the current row"
        ))),
    }
}

fn project_row(storage: &Storage, row: &Row, returns: &[ReturnItem]) -> Result<Record> {
    returns
        .iter()
        .map(|item| project_item(storage, row, item))
        .collect::<Result<Vec<_>>>()
        .map(|values| Record { values })
}

fn project_item(storage: &Storage, row: &Row, item: &ReturnItem) -> Result<Value> {
    let binding = row.get(&item.variable).ok_or_else(|| {
        Error::Execution(format!(
            "RETURN variable `{}` is not bound in the current row",
            item.variable
        ))
    })?;

    match binding {
        Binding::Node(node_id) => {
            let node = storage_node(storage, *node_id)?;
            Ok(item.property.as_ref().map_or_else(
                || node_value(node),
                |property| {
                    node.properties
                        .get(property)
                        .cloned()
                        .unwrap_or(Value::Null)
                },
            ))
        }
        Binding::Relationship(relationship_id) => {
            let relationship = storage_relationship(storage, *relationship_id)?;
            match &item.property {
                Some(property) => Ok(relationship
                    .properties
                    .get(property)
                    .cloned()
                    .unwrap_or(Value::Null)),
                None => relationship_value(storage, relationship),
            }
        }
    }
}

fn return_column(item: &ReturnItem) -> String {
    item.property.as_ref().map_or_else(
        || item.variable.clone(),
        |property| format!("{}.{}", item.variable, property),
    )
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

    use crate::api::Params;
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
                    props([("name", Value::String("Alice".to_string()))]),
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
                    props([("name", Value::String("Bob".to_string()))]),
                )),
            ]
        );
    }

    #[test]
    fn missing_parameter_is_validation_error() {
        let fixture = Fixture::new();
        let storage = fixture.storage();
        let plan = parse_and_plan("MATCH (a:Person {name: $name}) RETURN a.name");

        let error = execute(&storage, plan, &Params::new()).expect_err("missing parameter");

        assert!(matches!(error, Error::Validation(message) if message.contains("name")));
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
                    r#"{"id":"alice","labels":["Person"],"properties":{"name":"Alice"}}"#,
                    r#"{"id":"bob","labels":["Person"],"properties":{"name":"Bob"}}"#,
                    r#"{"id":"carol","labels":["Person"],"properties":{"name":"Carol"}}"#,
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
