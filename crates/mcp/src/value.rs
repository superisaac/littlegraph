use serde_json::{Map, Value as JsonValue};

use littlegraph_core::{QueryResult, Value};

pub(crate) fn encode_result(
    result: &QueryResult,
    max_rows: usize,
    max_bytes: usize,
) -> std::result::Result<String, String> {
    if result.rows.len() > max_rows {
        return Err("query result exceeds the configured row limit".into());
    }
    let mut rows = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        if row.values.len() != result.columns.len() {
            return Err("query result column and value counts do not match".into());
        }
        let values = result
            .columns
            .iter()
            .cloned()
            .zip(&row.values)
            .map(|(column, value)| encode(value).map(|value| (column, value)))
            .collect::<std::result::Result<Map<_, _>, _>>()?;
        rows.push(JsonValue::Object(values));
    }
    let encoded = serde_json::to_string_pretty(&rows).map_err(|error| error.to_string())?;
    if encoded.len() > max_bytes {
        return Err("query result exceeds the configured byte limit".into());
    }
    Ok(encoded)
}

pub(crate) fn encode(value: &Value) -> std::result::Result<JsonValue, String> {
    match value {
        Value::Null => Ok(JsonValue::Null),
        Value::Boolean(value) => Ok((*value).into()),
        Value::Integer(value) => Ok((*value).into()),
        Value::Float(value) => serde_json::Number::from_f64(*value)
            .map(JsonValue::Number)
            .ok_or_else(|| "query result contains a non-finite float".into()),
        Value::String(value) => Ok(value.clone().into()),
        Value::List(values) => values
            .iter()
            .map(encode)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(JsonValue::Array),
        Value::Map(values) => values
            .iter()
            .map(|(key, value)| encode(value).map(|value| (key.clone(), value)))
            .collect::<std::result::Result<Map<_, _>, _>>()
            .map(JsonValue::Object),
        Value::Node(node) => {
            let id = numeric_id(node.record_id, &node.id, "node")?;
            let properties = node
                .properties
                .iter()
                .map(|(key, value)| encode(value).map(|value| (key.clone(), value)))
                .collect::<std::result::Result<Map<_, _>, _>>()?;
            Ok(serde_json::json!({
                "Id": id,
                "ElementId": node.id,
                "Labels": node.labels,
                "Props": properties,
            }))
        }
        Value::Relationship(relationship) => {
            let id = numeric_id(relationship.record_id, &relationship.id, "relationship")?;
            let start_id = numeric_id(
                relationship.start_record_id,
                &relationship.start,
                "relationship start node",
            )?;
            let end_id = numeric_id(
                relationship.end_record_id,
                &relationship.end,
                "relationship end node",
            )?;
            let properties = relationship
                .properties
                .iter()
                .map(|(key, value)| encode(value).map(|value| (key.clone(), value)))
                .collect::<std::result::Result<Map<_, _>, _>>()?;
            Ok(serde_json::json!({
                "Id": id,
                "ElementId": relationship.id,
                "StartId": start_id,
                "StartElementId": relationship.start,
                "EndId": end_id,
                "EndElementId": relationship.end,
                "Type": relationship.r#type,
                "Props": properties,
            }))
        }
        Value::Path(path) => {
            let nodes = path
                .nodes
                .iter()
                .cloned()
                .map(|node| encode(&Value::Node(node)))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let relationships = path
                .relationships
                .iter()
                .cloned()
                .map(|relationship| encode(&Value::Relationship(relationship)))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok(serde_json::json!({
                "Nodes": nodes,
                "Relationships": relationships,
            }))
        }
        _ => Err("query result contains an unsupported value type".into()),
    }
}

fn numeric_id(record_id: Option<u64>, element_id: &str, entity: &str) -> Result<i64, String> {
    match record_id {
        Some(id) => i64::try_from(id)
            .map_err(|_| format!("query result contains an invalid {entity} numeric identity")),
        None => element_id
            .parse()
            .map_err(|_| format!("query result contains an invalid {entity} numeric identity")),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use littlegraph_core::{NodeValue, PathValue, Record, RelationshipValue};

    use super::*;

    #[test]
    fn encodes_records_as_column_keyed_objects() {
        let result = QueryResult {
            columns: vec!["answer".into()],
            rows: vec![Record {
                values: vec![Value::Integer(42)],
            }],
        };
        assert_eq!(
            serde_json::from_str::<JsonValue>(&encode_result(&result, 1, 1024).unwrap()).unwrap(),
            serde_json::json!([{"answer": 42}])
        );
    }

    #[test]
    fn encodes_nodes_like_the_neo4j_go_driver() {
        let value = Value::Node(NodeValue::stored(
            1,
            "4:node:1".into(),
            vec!["Person".into()],
            BTreeMap::from([("name".into(), Value::String("Alice".into()))]),
        ));
        assert_eq!(
            encode(&value).unwrap(),
            serde_json::json!({
                "Id": 1,
                "ElementId": "4:node:1",
                "Labels": ["Person"],
                "Props": {"name": "Alice"},
            })
        );
    }

    #[test]
    fn encodes_relationships_and_paths_like_the_neo4j_go_driver() {
        let alice = NodeValue::stored(1, "4:node:1".into(), vec!["Person".into()], BTreeMap::new());
        let bob = NodeValue::stored(2, "4:node:2".into(), vec!["Person".into()], BTreeMap::new());
        let knows = RelationshipValue::stored(
            3,
            1,
            2,
            "5:relationship:3".into(),
            alice.id.clone(),
            bob.id.clone(),
            "KNOWS".into(),
            BTreeMap::from([("since".into(), Value::Integer(2020))]),
        );
        let encoded_relationship = encode(&Value::Relationship(knows.clone())).unwrap();
        assert_eq!(
            encoded_relationship,
            serde_json::json!({
                "Id": 3,
                "ElementId": "5:relationship:3",
                "StartId": 1,
                "StartElementId": "4:node:1",
                "EndId": 2,
                "EndElementId": "4:node:2",
                "Type": "KNOWS",
                "Props": {"since": 2020},
            })
        );

        assert_eq!(
            encode(&Value::Path(PathValue {
                nodes: vec![alice, bob],
                relationships: vec![knows],
            }))
            .unwrap(),
            serde_json::json!({
                "Nodes": [
                    {"Id": 1, "ElementId": "4:node:1", "Labels": ["Person"], "Props": {}},
                    {"Id": 2, "ElementId": "4:node:2", "Labels": ["Person"], "Props": {}},
                ],
                "Relationships": [encoded_relationship],
            })
        );
    }
}
