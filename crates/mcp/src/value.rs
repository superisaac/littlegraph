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
            let properties = node
                .properties
                .iter()
                .map(|(key, value)| encode(value).map(|value| (key.clone(), value)))
                .collect::<std::result::Result<Map<_, _>, _>>()?;
            Ok(serde_json::json!({
                "elementId": node.id,
                "labels": node.labels,
                "properties": properties,
            }))
        }
        Value::Relationship(relationship) => {
            let properties = relationship
                .properties
                .iter()
                .map(|(key, value)| encode(value).map(|value| (key.clone(), value)))
                .collect::<std::result::Result<Map<_, _>, _>>()?;
            Ok(serde_json::json!({
                "elementId": relationship.id,
                "startNodeElementId": relationship.start,
                "endNodeElementId": relationship.end,
                "type": relationship.r#type,
                "properties": properties,
            }))
        }
        Value::Path(path) => {
            let mut elements = Vec::with_capacity(path.nodes.len() + path.relationships.len());
            for (index, node) in path.nodes.iter().enumerate() {
                elements.push(encode(&Value::Node(node.clone()))?);
                if let Some(relationship) = path.relationships.get(index) {
                    elements.push(encode(&Value::Relationship(relationship.clone()))?);
                }
            }
            Ok(JsonValue::Array(elements))
        }
        _ => Err("query result contains an unsupported value type".into()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use littlegraph_core::{NodeValue, Record};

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
    fn encodes_nodes_with_neo4j_identity() {
        let value = Value::Node(NodeValue::stored(
            1,
            "4:node:1".into(),
            vec!["Person".into()],
            BTreeMap::from([("name".into(), Value::String("Alice".into()))]),
        ));
        assert_eq!(
            encode(&value).unwrap(),
            serde_json::json!({
                "elementId": "4:node:1",
                "labels": ["Person"],
                "properties": {"name": "Alice"},
            })
        );
    }
}
