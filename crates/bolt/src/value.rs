use std::collections::BTreeMap;

use littlegraph_core::{NodeValue, Params, PathValue, RelationshipValue, Value};

use crate::packstream::PackValue;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ValueConversionError {
    pub path: String,
    pub message: String,
}

impl ValueConversionError {
    fn new(path: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            message: message.into(),
        }
    }
}

impl std::fmt::Display for ValueConversionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.path, self.message)
    }
}

pub(crate) fn parameters_to_core(
    parameters: &BTreeMap<String, PackValue>,
) -> Result<Params, ValueConversionError> {
    parameters
        .iter()
        .map(|(key, value)| {
            let path = format!("parameters.{key}");
            pack_to_core(value, &path).map(|value| (key.clone(), value))
        })
        .collect()
}

fn pack_to_core(value: &PackValue, path: &str) -> Result<Value, ValueConversionError> {
    match value {
        PackValue::Null => Ok(Value::Null),
        PackValue::Boolean(value) => Ok(Value::Boolean(*value)),
        PackValue::Integer(value) => Ok(Value::Integer(*value)),
        PackValue::Float(value) => Ok(Value::Float(*value)),
        PackValue::Bytes(_) => Err(ValueConversionError::new(
            path,
            "byte arrays are not supported as query parameters",
        )),
        PackValue::String(value) => Ok(Value::String(value.clone())),
        PackValue::List(values) => values
            .iter()
            .enumerate()
            .map(|(index, value)| pack_to_core(value, &format!("{path}[{index}]")))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::List),
        PackValue::Map(values) => values
            .iter()
            .map(|(key, value)| {
                pack_to_core(value, &format!("{path}.{key}")).map(|value| (key.clone(), value))
            })
            .collect::<Result<BTreeMap<_, _>, _>>()
            .map(Value::Map),
        PackValue::Structure { tag, .. } => Err(ValueConversionError::new(
            path,
            format!("PackStream structure 0x{tag:02X} is not supported as a query parameter"),
        )),
    }
}

pub(crate) fn core_to_pack(value: &Value) -> Result<PackValue, ValueConversionError> {
    core_to_pack_at(value, "result")
}

fn core_to_pack_at(value: &Value, path: &str) -> Result<PackValue, ValueConversionError> {
    match value {
        Value::Null => Ok(PackValue::Null),
        Value::Boolean(value) => Ok(PackValue::Boolean(*value)),
        Value::Integer(value) => Ok(PackValue::Integer(*value)),
        Value::Float(value) => Ok(PackValue::Float(*value)),
        Value::String(value) => Ok(PackValue::String(value.clone())),
        Value::List(values) => values
            .iter()
            .enumerate()
            .map(|(index, value)| core_to_pack_at(value, &format!("{path}[{index}]")))
            .collect::<Result<Vec<_>, _>>()
            .map(PackValue::List),
        Value::Map(values) => properties_to_pack(values, path).map(PackValue::Map),
        Value::Node(node) => encode_node(node, path),
        Value::Relationship(relationship) => encode_relationship(relationship, path),
        Value::Path(path_value) => encode_path(path_value, path),
        _ => Err(ValueConversionError::new(
            path,
            "value type is not supported by Bolt 5.4",
        )),
    }
}

fn properties_to_pack(
    properties: &BTreeMap<String, Value>,
    path: &str,
) -> Result<BTreeMap<String, PackValue>, ValueConversionError> {
    properties
        .iter()
        .map(|(key, value)| {
            core_to_pack_at(value, &format!("{path}.{key}")).map(|value| (key.clone(), value))
        })
        .collect()
}

fn record_id(id: Option<u64>, path: &str, entity: &str) -> Result<i64, ValueConversionError> {
    let id = id.ok_or_else(|| {
        ValueConversionError::new(path, format!("{entity} has no Neo4j record identity"))
    })?;
    i64::try_from(id).map_err(|_| {
        ValueConversionError::new(path, format!("{entity} record identity exceeds Bolt i64"))
    })
}

fn encode_node(node: &NodeValue, path: &str) -> Result<PackValue, ValueConversionError> {
    Ok(PackValue::Structure {
        tag: b'N',
        fields: vec![
            PackValue::Integer(record_id(node.record_id, path, "node")?),
            PackValue::List(node.labels.iter().cloned().map(PackValue::String).collect()),
            PackValue::Map(properties_to_pack(&node.properties, path)?),
            PackValue::String(node.id.clone()),
        ],
    })
}

fn encode_relationship(
    relationship: &RelationshipValue,
    path: &str,
) -> Result<PackValue, ValueConversionError> {
    Ok(PackValue::Structure {
        tag: b'R',
        fields: vec![
            PackValue::Integer(record_id(relationship.record_id, path, "relationship")?),
            PackValue::Integer(record_id(
                relationship.start_record_id,
                path,
                "relationship start node",
            )?),
            PackValue::Integer(record_id(
                relationship.end_record_id,
                path,
                "relationship end node",
            )?),
            PackValue::String(relationship.r#type.clone()),
            PackValue::Map(properties_to_pack(&relationship.properties, path)?),
            PackValue::String(relationship.id.clone()),
            PackValue::String(relationship.start.clone()),
            PackValue::String(relationship.end.clone()),
        ],
    })
}

fn encode_unbound_relationship(
    relationship: &RelationshipValue,
    path: &str,
) -> Result<PackValue, ValueConversionError> {
    Ok(PackValue::Structure {
        tag: b'r',
        fields: vec![
            PackValue::Integer(record_id(relationship.record_id, path, "relationship")?),
            PackValue::String(relationship.r#type.clone()),
            PackValue::Map(properties_to_pack(&relationship.properties, path)?),
            PackValue::String(relationship.id.clone()),
        ],
    })
}

fn encode_path(value: &PathValue, path: &str) -> Result<PackValue, ValueConversionError> {
    if value.nodes.len() != value.relationships.len().saturating_add(1) {
        return Err(ValueConversionError::new(
            path,
            "path must contain exactly one more node than relationships",
        ));
    }

    let mut node_indices = BTreeMap::new();
    let mut nodes = Vec::new();
    for (index, node) in value.nodes.iter().enumerate() {
        let id = record_id(node.record_id, &format!("{path}.nodes[{index}]"), "node")?;
        if let std::collections::btree_map::Entry::Vacant(entry) = node_indices.entry(id) {
            entry.insert(nodes.len());
            nodes.push(encode_node(node, &format!("{path}.nodes[{index}]"))?);
        }
    }

    let mut relationship_indices = BTreeMap::new();
    let mut relationships = Vec::new();
    for (index, relationship) in value.relationships.iter().enumerate() {
        let item_path = format!("{path}.relationships[{index}]");
        let id = record_id(relationship.record_id, &item_path, "relationship")?;
        if let std::collections::btree_map::Entry::Vacant(entry) = relationship_indices.entry(id) {
            entry.insert(relationships.len());
            relationships.push(encode_unbound_relationship(relationship, &item_path)?);
        }
    }

    let mut sequence = Vec::with_capacity(value.relationships.len() * 2);
    for (index, relationship) in value.relationships.iter().enumerate() {
        let item_path = format!("{path}.relationships[{index}]");
        let current = record_id(value.nodes[index].record_id, path, "path node")?;
        let next = record_id(value.nodes[index + 1].record_id, path, "path node")?;
        let start = record_id(
            relationship.start_record_id,
            &item_path,
            "relationship start node",
        )?;
        let end = record_id(
            relationship.end_record_id,
            &item_path,
            "relationship end node",
        )?;
        let direction = if current == start && next == end {
            1_i64
        } else if current == end && next == start {
            -1_i64
        } else {
            return Err(ValueConversionError::new(
                item_path,
                "relationship endpoints do not match adjacent path nodes",
            ));
        };
        let relationship_id = record_id(relationship.record_id, path, "relationship")?;
        let relationship_index = relationship_indices[&relationship_id] as i64 + 1;
        let node_index = node_indices[&next] as i64;
        sequence.push(PackValue::Integer(direction * relationship_index));
        sequence.push(PackValue::Integer(node_index));
    }

    Ok(PackValue::Structure {
        tag: b'P',
        fields: vec![
            PackValue::List(nodes),
            PackValue::List(relationships),
            PackValue::List(sequence),
        ],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(record_id: u64, id: &str) -> NodeValue {
        NodeValue::stored(record_id, id.into(), vec!["Person".into()], BTreeMap::new())
    }

    fn relationship(record_id: u64, start: u64, end: u64) -> RelationshipValue {
        RelationshipValue::stored(
            record_id,
            start,
            end,
            format!("r{record_id}"),
            format!("n{start}"),
            format!("n{end}"),
            "KNOWS".into(),
            BTreeMap::new(),
        )
    }

    #[test]
    fn rejects_parameter_structures_with_the_nested_field_path() {
        let parameters = BTreeMap::from([(
            "items".into(),
            PackValue::List(vec![PackValue::Structure {
                tag: b'N',
                fields: vec![],
            }]),
        )]);

        let error = parameters_to_core(&parameters).unwrap_err();
        assert_eq!(error.path, "parameters.items[0]");
    }

    #[test]
    fn rejects_byte_array_parameters_with_the_nested_field_path() {
        let parameters = BTreeMap::from([(
            "outer".into(),
            PackValue::List(vec![PackValue::Bytes(vec![1, 2, 3])]),
        )]);
        let error = parameters_to_core(&parameters).unwrap_err();
        assert_eq!(error.path, "parameters.outer[0]");
        assert!(error.message.contains("byte arrays"));
    }

    #[test]
    fn encodes_bolt_54_node_and_relationship_layouts() {
        let PackValue::Structure { tag, fields } =
            core_to_pack(&Value::Node(node(7, "n7"))).unwrap()
        else {
            panic!("expected node structure");
        };
        assert_eq!(tag, b'N');
        assert_eq!(fields.len(), 4);
        assert_eq!(fields[0], PackValue::Integer(7));
        assert_eq!(fields[3], PackValue::String("n7".into()));

        let PackValue::Structure { tag, fields } =
            core_to_pack(&Value::Relationship(relationship(9, 7, 8))).unwrap()
        else {
            panic!("expected relationship structure");
        };
        assert_eq!(tag, b'R');
        assert_eq!(fields.len(), 8);
        assert_eq!(
            &fields[..3],
            &[
                PackValue::Integer(9),
                PackValue::Integer(7),
                PackValue::Integer(8),
            ]
        );
    }

    #[test]
    fn encodes_path_direction_and_deduplicates_entities() {
        let path = PathValue {
            nodes: vec![node(1, "n1"), node(2, "n2"), node(1, "n1")],
            relationships: vec![relationship(10, 1, 2), relationship(11, 1, 2)],
        };
        let PackValue::Structure { tag, fields } = core_to_pack(&Value::Path(path)).unwrap() else {
            panic!("expected path structure");
        };
        assert_eq!(tag, b'P');
        assert!(matches!(&fields[0], PackValue::List(nodes) if nodes.len() == 2));
        assert_eq!(
            fields[2],
            PackValue::List(vec![
                PackValue::Integer(1),
                PackValue::Integer(1),
                PackValue::Integer(-2),
                PackValue::Integer(0),
            ])
        );
    }

    #[test]
    fn rejects_entities_without_numeric_identity_and_invalid_paths() {
        let virtual_node = NodeValue::new("virtual".into(), vec![], BTreeMap::new());
        assert!(core_to_pack(&Value::Node(virtual_node))
            .unwrap_err()
            .message
            .contains("no Neo4j record identity"));

        let path = PathValue {
            nodes: vec![node(1, "n1"), node(3, "n3")],
            relationships: vec![relationship(10, 1, 2)],
        };
        assert!(core_to_pack(&Value::Path(path))
            .unwrap_err()
            .message
            .contains("endpoints"));
    }
}
