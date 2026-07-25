use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde::Deserialize;

use crate::error::{Error, Result};
use crate::value::{Properties, Value};

pub type NodeId = usize;
pub type RelationshipId = usize;

#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    pub id: NodeId,
    pub external_id: String,
    pub labels: Vec<String>,
    pub properties: Properties,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Relationship {
    pub id: RelationshipId,
    pub external_id: String,
    pub start: NodeId,
    pub end: NodeId,
    pub r#type: String,
    pub properties: Properties,
}

#[derive(Clone, Debug, Default)]
pub struct Storage {
    nodes: Vec<Node>,
    relationships: Vec<Relationship>,
    deleted_nodes: BTreeSet<NodeId>,
    node_ids: BTreeMap<String, NodeId>,
    relationship_ids: BTreeMap<String, RelationshipId>,
    outgoing: Vec<Vec<RelationshipId>>,
    incoming: Vec<Vec<RelationshipId>>,
    label_index: BTreeMap<String, Vec<NodeId>>,
}

#[derive(Debug, Deserialize)]
struct NodeJson {
    id: String,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    properties: BTreeMap<String, serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct RelationshipJson {
    id: String,
    start: String,
    end: String,
    #[serde(rename = "type")]
    r#type: String,
    #[serde(default)]
    properties: BTreeMap<String, serde_json::Value>,
}

#[allow(dead_code)]
impl Storage {
    pub fn load(
        nodes_path: impl AsRef<Path>,
        relationships_path: impl AsRef<Path>,
    ) -> Result<Self> {
        let mut storage = Self::default();
        storage.load_nodes(nodes_path.as_ref())?;
        storage.load_relationships(relationships_path.as_ref())?;
        Ok(storage)
    }

    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes
            .iter()
            .map(|node| node.id)
            .filter(|id| !self.deleted_nodes.contains(id))
            .collect()
    }

    pub fn relationships(&self) -> &[Relationship] {
        &self.relationships
    }

    pub fn node(&self, id: NodeId) -> Option<&Node> {
        if self.deleted_nodes.contains(&id) {
            return None;
        }
        self.nodes.get(id)
    }

    pub fn relationship(&self, id: RelationshipId) -> Option<&Relationship> {
        self.relationships.get(id)
    }

    pub fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.outgoing.get(id).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.incoming.get(id).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn nodes_with_label(&self, label: &str) -> &[NodeId] {
        self.label_index
            .get(label)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn node_by_external_id(&self, external_id: &str) -> Option<NodeId> {
        self.node_ids.get(external_id).copied()
    }

    pub fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId> {
        self.relationship_ids.get(external_id).copied()
    }

    pub fn create_node(&mut self, labels: Vec<String>, properties: Properties) -> Result<NodeId> {
        let id = self.nodes.len();
        let external_id = self.next_generated_node_id();
        self.node_ids.insert(external_id.clone(), id);
        self.outgoing.push(Vec::new());
        self.incoming.push(Vec::new());
        for label in &labels {
            self.label_index.entry(label.clone()).or_default().push(id);
        }
        self.nodes.push(Node {
            id,
            external_id,
            labels,
            properties,
        });
        Ok(id)
    }

    pub fn set_node_property(&mut self, id: NodeId, key: String, value: Value) -> Result<()> {
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        node.properties.insert(key, value);
        Ok(())
    }

    pub fn remove_node_property(&mut self, id: NodeId, key: &str) -> Result<()> {
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        node.properties.remove(key);
        Ok(())
    }

    pub fn replace_node_properties(&mut self, id: NodeId, properties: Properties) -> Result<()> {
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        node.properties = properties;
        Ok(())
    }

    pub fn set_node_label(&mut self, id: NodeId, label: String) -> Result<()> {
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        if node.labels.iter().any(|node_label| node_label == &label) {
            return Ok(());
        }

        node.labels.push(label.clone());
        self.label_index.entry(label).or_default().push(id);
        Ok(())
    }

    pub fn remove_node_label(&mut self, id: NodeId, label: &str) -> Result<()> {
        let node = self
            .nodes
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        node.labels.retain(|node_label| node_label != label);
        if let Some(ids) = self.label_index.get_mut(label) {
            ids.retain(|node_id| *node_id != id);
        }
        Ok(())
    }

    pub fn set_relationship_property(
        &mut self,
        id: RelationshipId,
        key: String,
        value: Value,
    ) -> Result<()> {
        let relationship = self
            .relationships
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("relationship id {id} does not exist")))?;
        relationship.properties.insert(key, value);
        Ok(())
    }

    pub fn remove_relationship_property(&mut self, id: RelationshipId, key: &str) -> Result<()> {
        let relationship = self
            .relationships
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("relationship id {id} does not exist")))?;
        relationship.properties.remove(key);
        Ok(())
    }

    pub fn replace_relationship_properties(
        &mut self,
        id: RelationshipId,
        properties: Properties,
    ) -> Result<()> {
        let relationship = self
            .relationships
            .get_mut(id)
            .ok_or_else(|| Error::Execution(format!("relationship id {id} does not exist")))?;
        relationship.properties = properties;
        Ok(())
    }

    pub fn delete_relationship(&mut self, id: RelationshipId) -> Result<()> {
        let relationship = self
            .relationships
            .get(id)
            .ok_or_else(|| Error::Execution(format!("relationship id {id} does not exist")))?
            .clone();
        self.relationship_ids.remove(&relationship.external_id);
        if let Some(outgoing) = self.outgoing.get_mut(relationship.start) {
            outgoing.retain(|relationship_id| *relationship_id != id);
        }
        if let Some(incoming) = self.incoming.get_mut(relationship.end) {
            incoming.retain(|relationship_id| *relationship_id != id);
        }
        Ok(())
    }

    pub fn delete_node(&mut self, id: NodeId) -> Result<()> {
        let node = self
            .node(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?
            .clone();
        if !self.outgoing_relationships(id).is_empty()
            || !self.incoming_relationships(id).is_empty()
        {
            return Err(Error::Validation(
                "DELETE node requires no attached relationships".to_string(),
            ));
        }

        self.node_ids.remove(&node.external_id);
        for label in &node.labels {
            if let Some(ids) = self.label_index.get_mut(label) {
                ids.retain(|node_id| *node_id != id);
            }
        }
        self.deleted_nodes.insert(id);
        Ok(())
    }

    pub fn detach_delete_node(&mut self, id: NodeId) -> Result<()> {
        self.node(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        let relationship_ids = self.attached_relationships(id);
        for relationship_id in relationship_ids {
            self.delete_relationship(relationship_id)?;
        }
        self.delete_node(id)
    }

    fn attached_relationships(&self, id: NodeId) -> Vec<RelationshipId> {
        let mut seen = BTreeSet::new();
        let mut relationship_ids = Vec::new();
        for relationship_id in self
            .outgoing_relationships(id)
            .iter()
            .chain(self.incoming_relationships(id))
        {
            if seen.insert(*relationship_id) {
                relationship_ids.push(*relationship_id);
            }
        }
        relationship_ids
    }

    pub fn create_relationship(
        &mut self,
        start: NodeId,
        end: NodeId,
        r#type: String,
        properties: Properties,
    ) -> Result<RelationshipId> {
        if self.node(start).is_none() {
            return Err(Error::Execution(format!(
                "start node id {start} does not exist"
            )));
        }
        if self.node(end).is_none() {
            return Err(Error::Execution(format!(
                "end node id {end} does not exist"
            )));
        }

        let id = self.relationships.len();
        let external_id = self.next_generated_relationship_id();
        self.relationship_ids.insert(external_id.clone(), id);
        self.outgoing[start].push(id);
        self.incoming[end].push(id);
        self.relationships.push(Relationship {
            id,
            external_id,
            start,
            end,
            r#type,
            properties,
        });
        Ok(id)
    }

    fn next_generated_node_id(&self) -> String {
        let mut index = self.nodes.len();
        loop {
            let external_id = format!("node-{index}");
            if !self.node_ids.contains_key(&external_id) {
                return external_id;
            }
            index += 1;
        }
    }

    fn next_generated_relationship_id(&self) -> String {
        let mut index = self.relationships.len();
        loop {
            let external_id = format!("relationship-{index}");
            if !self.relationship_ids.contains_key(&external_id) {
                return external_id;
            }
            index += 1;
        }
    }

    fn load_nodes(&mut self, path: &Path) -> Result<()> {
        for line in jsonl_lines(path)? {
            let node_json: NodeJson = parse_jsonl(path, line.number, &line.content)?;
            if self.node_ids.contains_key(&node_json.id) {
                return Err(Error::JsonlLoad(format!(
                    "{} line {}: duplicate node id {}",
                    path.display(),
                    line.number,
                    node_json.id
                )));
            }

            let id = self.nodes.len();
            let labels = normalize_labels(path, line.number, &node_json.id, node_json.labels)?;
            let properties = convert_properties(
                path,
                line.number,
                "node",
                &node_json.id,
                node_json.properties,
            )?;
            self.node_ids.insert(node_json.id.clone(), id);
            self.outgoing.push(Vec::new());
            self.incoming.push(Vec::new());
            for label in &labels {
                self.label_index.entry(label.clone()).or_default().push(id);
            }
            self.nodes.push(Node {
                id,
                external_id: node_json.id,
                labels,
                properties,
            });
        }

        Ok(())
    }

    fn load_relationships(&mut self, path: &Path) -> Result<()> {
        for line in jsonl_lines(path)? {
            let relationship_json: RelationshipJson =
                parse_jsonl(path, line.number, &line.content)?;
            if self.relationship_ids.contains_key(&relationship_json.id) {
                return Err(Error::JsonlLoad(format!(
                    "{} line {}: duplicate relationship id {}",
                    path.display(),
                    line.number,
                    relationship_json.id
                )));
            }

            let start = self
                .node_by_external_id(&relationship_json.start)
                .ok_or_else(|| {
                    Error::InvalidGraphReference(format!(
                        "{} line {}: relationship {} references missing start node {}",
                        path.display(),
                        line.number,
                        relationship_json.id,
                        relationship_json.start
                    ))
                })?;
            let end = self
                .node_by_external_id(&relationship_json.end)
                .ok_or_else(|| {
                    Error::InvalidGraphReference(format!(
                        "{} line {}: relationship {} references missing end node {}",
                        path.display(),
                        line.number,
                        relationship_json.id,
                        relationship_json.end
                    ))
                })?;

            let id = self.relationships.len();
            let properties = convert_properties(
                path,
                line.number,
                "relationship",
                &relationship_json.id,
                relationship_json.properties,
            )?;
            self.relationship_ids
                .insert(relationship_json.id.clone(), id);
            self.outgoing[start].push(id);
            self.incoming[end].push(id);
            self.relationships.push(Relationship {
                id,
                external_id: relationship_json.id,
                start,
                end,
                r#type: relationship_json.r#type,
                properties,
            });
        }

        Ok(())
    }
}

struct JsonlLine {
    number: usize,
    content: String,
}

fn jsonl_lines(path: &Path) -> Result<Vec<JsonlLine>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut lines = Vec::new();

    for (index, line) in reader.lines().enumerate() {
        let content = line?;
        if content.trim().is_empty() {
            continue;
        }
        lines.push(JsonlLine {
            number: index + 1,
            content,
        });
    }

    Ok(lines)
}

fn parse_jsonl<T>(path: &Path, line_number: usize, line: &str) -> Result<T>
where
    T: for<'de> Deserialize<'de>,
{
    serde_json::from_str(line).map_err(|error| {
        Error::JsonlLoad(format!(
            "{} line {}: {}",
            path.display(),
            line_number,
            error
        ))
    })
}

fn normalize_labels(
    path: &Path,
    line_number: usize,
    node_id: &str,
    labels: Vec<String>,
) -> Result<Vec<String>> {
    let mut seen = BTreeSet::new();
    for label in &labels {
        if !seen.insert(label) {
            return Err(Error::JsonlLoad(format!(
                "{} line {}: node {} has duplicate label {}",
                path.display(),
                line_number,
                node_id,
                label
            )));
        }
    }
    Ok(labels)
}

fn convert_properties(
    path: &Path,
    line_number: usize,
    entity_kind: &str,
    entity_id: &str,
    values: BTreeMap<String, serde_json::Value>,
) -> Result<Properties> {
    values
        .into_iter()
        .map(|(key, value)| {
            Value::from_json(value)
                .map(|value| (key.clone(), value))
                .map_err(|error| {
                    Error::JsonlLoad(format!(
                        "{} line {}: {} {} property {}: {}",
                        path.display(),
                        line_number,
                        entity_kind,
                        entity_id,
                        key,
                        error
                    ))
                })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use super::Storage;
    use crate::error::Error;
    use crate::value::Value;

    #[test]
    fn loads_nodes_and_relationships() {
        let directory = tempdir().expect("create temp dir");
        let nodes_path = directory.path().join("nodes.jsonl");
        let relationships_path = directory.path().join("relationships.jsonl");
        fs::write(
            &nodes_path,
            r#"
{"id":"1","labels":["Person"],"properties":{"name":"Alice"}}
{"id":"2","labels":["Person","Employee"],"properties":{"name":"Bob"}}
"#,
        )
        .expect("write nodes");
        fs::write(
            &relationships_path,
            r#"
{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{"since":2020}}
"#,
        )
        .expect("write relationships");

        let storage = Storage::load(&nodes_path, &relationships_path).expect("load graph");

        assert_eq!(storage.nodes().len(), 2);
        assert_eq!(storage.relationships().len(), 1);

        let alice_id = storage
            .node_by_external_id("1")
            .expect("find Alice by external id");
        let bob_id = storage
            .node_by_external_id("2")
            .expect("find Bob by external id");
        let alice = storage.node(alice_id).expect("load Alice");
        assert_eq!(alice.external_id, "1");
        assert_eq!(alice.labels, vec!["Person"]);
        assert_eq!(
            alice.properties.get("name"),
            Some(&Value::String("Alice".to_string()))
        );

        assert_eq!(storage.nodes_with_label("Person"), &[alice_id, bob_id]);
        assert_eq!(storage.nodes_with_label("Employee"), &[bob_id]);
        assert!(storage.nodes_with_label("Missing").is_empty());

        let outgoing = storage.outgoing_relationships(alice_id);
        assert_eq!(outgoing.len(), 1);
        let relationship_id = outgoing[0];
        assert_eq!(storage.incoming_relationships(bob_id), &[relationship_id]);

        let relationship = storage
            .relationship(relationship_id)
            .expect("load KNOWS relationship");
        assert_eq!(relationship.external_id, "10");
        assert_eq!(relationship.start, alice_id);
        assert_eq!(relationship.end, bob_id);
        assert_eq!(relationship.r#type, "KNOWS");
        assert_eq!(
            relationship.properties.get("since"),
            Some(&Value::Integer(2020))
        );
    }

    #[test]
    fn defaults_missing_labels_and_properties() {
        let directory = tempdir().expect("create temp dir");
        let nodes_path = directory.path().join("nodes.jsonl");
        let relationships_path = directory.path().join("relationships.jsonl");
        fs::write(
            &nodes_path,
            r#"
{"id":"1"}
{"id":"2"}
"#,
        )
        .expect("write nodes");
        fs::write(
            &relationships_path,
            r#"
{"id":"10","start":"1","end":"2","type":"KNOWS"}
"#,
        )
        .expect("write relationships");

        let storage = Storage::load(&nodes_path, &relationships_path).expect("load graph");

        let first_id = storage.node_by_external_id("1").expect("find node 1");
        let first = storage.node(first_id).expect("load node 1");
        assert!(first.labels.is_empty());
        assert!(first.properties.is_empty());

        let relationship_id = storage.outgoing_relationships(first_id)[0];
        let relationship = storage
            .relationship(relationship_id)
            .expect("load relationship");
        assert!(relationship.properties.is_empty());
    }

    #[test]
    fn rejects_duplicate_labels_on_a_node() {
        let directory = tempdir().expect("create temp dir");
        let nodes_path = directory.path().join("nodes.jsonl");
        let relationships_path = directory.path().join("relationships.jsonl");
        fs::write(
            &nodes_path,
            r#"{"id":"1","labels":["Person","Person"],"properties":{}}
"#,
        )
        .expect("write nodes");
        fs::write(&relationships_path, "").expect("write relationships");

        let error = Storage::load(&nodes_path, &relationships_path)
            .expect_err("duplicate labels should fail");

        match error {
            Error::JsonlLoad(message) => {
                assert!(message.contains(&nodes_path.display().to_string()));
                assert!(message.contains("line 1"));
                assert!(message.contains("node 1"));
                assert!(message.contains("Person"));
            }
            other => panic!("expected JSONL load error, got {other:?}"),
        }
    }

    #[test]
    fn property_conversion_errors_include_jsonl_context() {
        let directory = tempdir().expect("create temp dir");
        let nodes_path = directory.path().join("nodes.jsonl");
        let relationships_path = directory.path().join("relationships.jsonl");
        fs::write(
            &nodes_path,
            r#"{"id":"1","labels":[],"properties":{"too_big":9223372036854775808}}
"#,
        )
        .expect("write nodes");
        fs::write(&relationships_path, "").expect("write relationships");

        let error = Storage::load(&nodes_path, &relationships_path)
            .expect_err("unsupported property number should fail");

        match error {
            Error::JsonlLoad(message) => {
                assert!(message.contains(&nodes_path.display().to_string()));
                assert!(message.contains("line 1"));
                assert!(message.contains("node 1"));
                assert!(message.contains("too_big"));
            }
            other => panic!("expected JSONL load error, got {other:?}"),
        }
    }

    #[test]
    fn rejects_relationship_references_to_missing_nodes() {
        let directory = tempdir().expect("create temp dir");
        let nodes_path = directory.path().join("nodes.jsonl");
        let relationships_path = directory.path().join("relationships.jsonl");
        fs::write(
            &nodes_path,
            r#"{"id":"1","labels":["Person"],"properties":{}}
"#,
        )
        .expect("write nodes");
        fs::write(
            &relationships_path,
            r#"{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{}}
"#,
        )
        .expect("write relationships");

        let error = Storage::load(&nodes_path, &relationships_path)
            .expect_err("relationship with missing end node should fail");

        match error {
            Error::InvalidGraphReference(message) => {
                assert!(message.contains(&relationships_path.display().to_string()));
                assert!(message.contains("line 1"));
                assert!(message.contains("2"));
            }
            other => panic!("expected invalid graph reference, got {other:?}"),
        }
    }

    #[test]
    fn rejects_malformed_jsonl_with_path_and_line_number() {
        let directory = tempdir().expect("create temp dir");
        let nodes_path = directory.path().join("nodes.jsonl");
        let relationships_path = directory.path().join("relationships.jsonl");
        fs::write(
            &nodes_path,
            r#"{"id":"1","labels":["Person"],"properties":{}}
{"id":
"#,
        )
        .expect("write nodes");
        fs::write(&relationships_path, "").expect("write relationships");

        let error = Storage::load(&nodes_path, &relationships_path)
            .expect_err("malformed node JSONL should fail");

        match error {
            Error::JsonlLoad(message) => {
                assert!(message.contains(&nodes_path.display().to_string()));
                assert!(message.contains("line 2"));
            }
            other => panic!("expected JSONL load error, got {other:?}"),
        }
    }
}
