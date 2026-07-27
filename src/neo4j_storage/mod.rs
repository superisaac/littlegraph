//! Read-only access to Neo4j record stores.
//!
//! The loader validates the database layout, detects the on-disk record format,
//! and incrementally builds the immutable graph view, including entities and
//! their property chains.

mod checkpoint;
#[allow(dead_code)]
mod counts;
mod dynamic;
mod id_generator;
mod layout;
mod node;
mod page;
mod property;
mod relationship;
mod schema;
mod token;
mod transaction;
mod writable;

pub(crate) use writable::Neo4jWritableStorage;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use crate::error::Result;
use crate::storage::{Node, NodeId, Relationship, RelationshipId};
use crate::storage_interface::StorageInterface;

pub use layout::Neo4jStoreFormat;

/// A validated Neo4j record-store directory.
#[derive(Clone, Debug)]
pub struct Neo4jStorage {
    database_directory: PathBuf,
    format: Neo4jStoreFormat,
    tokens: token::TokenCatalog,
    nodes: node::NodeCatalog,
    relationships: relationship::RelationshipCatalog,
    properties: property::PropertyCatalog,
    query_nodes: Vec<Node>,
    query_relationships: Vec<Relationship>,
    outgoing: Vec<Vec<RelationshipId>>,
    incoming: Vec<Vec<RelationshipId>>,
    label_index: BTreeMap<String, Vec<NodeId>>,
}

pub(super) struct StagedPropertyUpdate {
    pub(super) property_records: Vec<(u64, [u8; 41])>,
    pub(super) new_head: Option<u64>,
    pub(super) owner_record_id: u64,
}

type PropertyRecordPatches = Vec<(u64, [u8; 41])>;

impl Neo4jStorage {
    /// Open a Neo4j database directory without modifying any store file.
    ///
    /// Opening validates the required files and accepts only the `record`
    /// engine using `standard-1.1` or `aligned-1.1`.
    pub fn open(database_directory: impl AsRef<Path>) -> Result<Self> {
        let database_directory = database_directory.as_ref();
        let format = layout::validate(database_directory)?;
        let tokens = token::load(database_directory, format)?;
        let mut nodes = node::load(database_directory, format, &tokens.labels)?;
        let mut properties = property::load_node_properties(
            database_directory,
            format,
            &tokens.property_keys,
            &mut nodes.records,
        )?;
        let node_ids = nodes.records.iter().map(|node| node.neo4j_id).collect();
        let mut relationships = relationship::load(
            database_directory,
            format,
            &tokens.relationship_types,
            &node_ids,
            nodes
                .records
                .iter()
                .map(|node| (node.neo4j_id, node.next_relationship)),
        )?;
        let relationship_properties = property::load_relationship_properties(
            database_directory,
            format,
            &tokens.property_keys,
            &mut relationships.records,
        )?;
        properties.merge(relationship_properties)?;
        let (query_nodes, query_relationships, outgoing, incoming, label_index) =
            build_query_view(&nodes, &relationships, &tokens.relationship_types)?;
        Ok(Self {
            database_directory: database_directory.to_path_buf(),
            format,
            tokens,
            nodes,
            relationships,
            properties,
            query_nodes,
            query_relationships,
            outgoing,
            incoming,
            label_index,
        })
    }

    pub fn database_directory(&self) -> &Path {
        &self.database_directory
    }

    pub fn format(&self) -> Neo4jStoreFormat {
        self.format
    }

    pub fn label_tokens(&self) -> &BTreeMap<u32, String> {
        &self.tokens.labels
    }

    pub fn relationship_type_tokens(&self) -> &BTreeMap<u32, String> {
        &self.tokens.relationship_types
    }

    pub fn property_key_tokens(&self) -> &BTreeMap<u32, String> {
        &self.tokens.property_keys
    }

    #[allow(dead_code)]
    pub(crate) fn prepare_node_property_update(
        &self,
        node_id: NodeId,
        key: &str,
        value: &crate::Value,
    ) -> Result<(u64, [u8; 41])> {
        let node =
            self.nodes.records.get(node_id).ok_or_else(|| {
                crate::Error::Execution(format!("node id {node_id} does not exist"))
            })?;
        self.prepare_property_update(node.next_property, key, value)
    }

    #[allow(dead_code)]
    pub(crate) fn prepare_relationship_property_update(
        &self,
        relationship_id: RelationshipId,
        key: &str,
        value: &crate::Value,
    ) -> Result<(u64, [u8; 41])> {
        let relationship = self
            .relationships
            .records
            .get(relationship_id)
            .ok_or_else(|| {
                crate::Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?;
        self.prepare_property_update(relationship.next_property, key, value)
    }

    fn prepare_property_update(
        &self,
        first_property: Option<u64>,
        key: &str,
        value: &crate::Value,
    ) -> Result<(u64, [u8; 41])> {
        let key_id = self
            .tokens
            .property_keys
            .iter()
            .find_map(|(id, name)| (name == key).then_some(*id))
            .ok_or_else(|| {
                crate::Error::UnsupportedWriteQuery(format!(
                    "Neo4j property key token `{key}` does not exist"
                ))
            })?;
        property::prepare_fixed_size_update(&self.properties, first_property, key_id, value)
            .map_err(crate::Error::UnsupportedWriteQuery)
    }

    fn property_key_id(&self, key: &str) -> Result<u32> {
        self.tokens
            .property_keys
            .iter()
            .find_map(|(id, name)| (name == key).then_some(*id))
            .ok_or_else(|| {
                crate::Error::UnsupportedWriteQuery(format!(
                    "Neo4j property key token `{key}` does not exist"
                ))
            })
    }

    pub(super) fn has_property_key(&self, key: &str) -> bool {
        self.tokens.property_keys.values().any(|name| name == key)
    }

    pub(super) fn has_label(&self, label: &str) -> bool {
        self.tokens.labels.values().any(|name| name == label)
    }

    pub(super) fn insert_label_token(&mut self, id: u32, label: String) -> Result<()> {
        if self.tokens.labels.contains_key(&id) {
            return Err(crate::Error::Validation(format!(
                "Neo4j label token ID {id} is already in use"
            )));
        }
        if self.has_label(&label) {
            return Err(crate::Error::Validation(format!(
                "Neo4j label token `{label}` already exists"
            )));
        }
        self.tokens.labels.insert(id, label);
        Ok(())
    }

    pub(super) fn insert_property_key_token(&mut self, id: u32, key: String) -> Result<()> {
        if self.tokens.property_keys.contains_key(&id) {
            return Err(crate::Error::Validation(format!(
                "Neo4j property key token ID {id} is already in use"
            )));
        }
        if self.has_property_key(&key) {
            return Err(crate::Error::Validation(format!(
                "Neo4j property key token `{key}` already exists"
            )));
        }
        self.tokens.property_keys.insert(id, key);
        Ok(())
    }

    pub(super) fn existing_labels(&self, labels: &[String]) -> Result<Vec<(u32, String)>> {
        let mut resolved = labels
            .iter()
            .map(|label| {
                self.tokens
                    .labels
                    .iter()
                    .find_map(|(id, name)| (name == label).then(|| (*id, name.clone())))
                    .ok_or_else(|| {
                        crate::Error::UnsupportedWriteQuery(format!(
                            "Neo4j label token `{label}` does not exist"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        resolved.sort_unstable_by_key(|(id, _)| *id);
        if resolved.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(crate::Error::Validation(
                "CREATE node contains a duplicate label".to_owned(),
            ));
        }
        Ok(resolved)
    }

    pub(super) fn insert_node(
        &mut self,
        neo4j_id: u64,
        labels: Vec<(u32, String)>,
    ) -> Result<NodeId> {
        if self
            .nodes
            .records
            .iter()
            .any(|node| node.neo4j_id == neo4j_id)
        {
            return Err(crate::Error::Validation(format!(
                "Neo4j node record ID {neo4j_id} is already in use"
            )));
        }
        let id = self.query_nodes.len();
        let label_names = labels
            .iter()
            .map(|(_, name)| name.clone())
            .collect::<Vec<_>>();
        self.nodes.records.push(node::NodeRecord {
            neo4j_id,
            next_property: None,
            next_relationship: None,
            dense: false,
            labels: label_names.clone(),
            properties: crate::value::Properties::new(),
        });
        self.query_nodes.push(Node {
            id,
            external_id: neo4j_id.to_string(),
            labels: label_names,
            properties: crate::value::Properties::new(),
        });
        self.outgoing.push(Vec::new());
        self.incoming.push(Vec::new());
        for (_, label) in labels {
            self.nodes
                .label_index
                .entry(label.clone())
                .or_default()
                .push(neo4j_id);
            self.label_index.entry(label).or_default().push(id);
        }
        Ok(id)
    }

    pub(super) fn node_neo4j_id(&self, id: NodeId) -> Result<u64> {
        self.nodes
            .records
            .get(id)
            .map(|node| node.neo4j_id)
            .ok_or_else(|| crate::Error::Execution(format!("node id {id} does not exist")))
    }

    pub(super) fn node_label_ids(&self, id: NodeId) -> Result<Vec<u32>> {
        let node = self
            .nodes
            .records
            .get(id)
            .ok_or_else(|| crate::Error::Execution(format!("node id {id} does not exist")))?;
        node.labels
            .iter()
            .map(|label| {
                self.tokens
                    .labels
                    .iter()
                    .find_map(|(token_id, name)| (name == label).then_some(*token_id))
                    .ok_or_else(|| {
                        crate::Error::Validation(format!(
                            "Neo4j node {} references unknown label `{label}`",
                            node.neo4j_id
                        ))
                    })
            })
            .collect()
    }

    pub(super) fn insert_node_label(&mut self, id: NodeId, label: String) -> Result<()> {
        let node = self
            .nodes
            .records
            .get_mut(id)
            .ok_or_else(|| crate::Error::Execution(format!("node id {id} does not exist")))?;
        if node.labels.contains(&label) {
            return Ok(());
        }
        let neo4j_id = node.neo4j_id;
        node.labels.push(label.clone());
        self.query_nodes[id].labels.push(label.clone());
        self.nodes
            .label_index
            .entry(label.clone())
            .or_default()
            .push(neo4j_id);
        self.label_index.entry(label).or_default().push(id);
        Ok(())
    }

    pub(super) fn remove_node_label(&mut self, id: NodeId, label: &str) -> Result<()> {
        let node = self
            .nodes
            .records
            .get_mut(id)
            .ok_or_else(|| crate::Error::Execution(format!("node id {id} does not exist")))?;
        node.labels.retain(|node_label| node_label != label);
        self.query_nodes[id]
            .labels
            .retain(|node_label| node_label != label);
        if let Some(ids) = self.nodes.label_index.get_mut(label) {
            ids.retain(|node_id| *node_id != node.neo4j_id);
        }
        if let Some(ids) = self.label_index.get_mut(label) {
            ids.retain(|node_id| *node_id != id);
        }
        Ok(())
    }

    fn existing_property_key_id(&self, key: &str) -> Option<u32> {
        self.tokens
            .property_keys
            .iter()
            .find_map(|(id, name)| (name == key).then_some(*id))
    }

    fn node_dynamic_property(
        &self,
        node_id: NodeId,
        key: &str,
    ) -> Result<Option<property::DynamicPropertyReference>> {
        let node =
            self.nodes.records.get(node_id).ok_or_else(|| {
                crate::Error::Execution(format!("node id {node_id} does not exist"))
            })?;
        let Some(key_id) = self.existing_property_key_id(key) else {
            return Ok(None);
        };
        Ok(self
            .properties
            .dynamic_reference_for_key(node.next_property, key_id))
    }

    fn relationship_dynamic_property(
        &self,
        relationship_id: RelationshipId,
        key: &str,
    ) -> Result<Option<property::DynamicPropertyReference>> {
        let relationship = self
            .relationships
            .records
            .get(relationship_id)
            .ok_or_else(|| {
                crate::Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?;
        let Some(key_id) = self.existing_property_key_id(key) else {
            return Ok(None);
        };
        Ok(self
            .properties
            .dynamic_reference_for_key(relationship.next_property, key_id))
    }

    pub(super) fn stage_node_property_update(
        &mut self,
        node_id: NodeId,
        key: String,
        value: crate::Value,
        allocation_id: Option<u64>,
        dynamic_string_id: Option<u64>,
        dynamic_array_id: Option<u64>,
    ) -> Result<StagedPropertyUpdate> {
        let key_id = self.property_key_id(&key)?;
        let node =
            self.nodes.records.get(node_id).ok_or_else(|| {
                crate::Error::Execution(format!("node id {node_id} does not exist"))
            })?;
        let first_property = node.next_property;
        let owner_record_id = node.neo4j_id;
        let update = property::apply_fixed_size_update(
            &mut self.properties,
            first_property,
            key_id,
            &value,
            allocation_id,
            dynamic_string_id,
            dynamic_array_id,
        )
        .map_err(crate::Error::UnsupportedWriteQuery)?;
        if let Some(new_head) = update.new_head {
            self.nodes.records[node_id].next_property = Some(new_head);
        }
        self.nodes.records[node_id]
            .properties
            .insert(key.clone(), value.clone());
        self.query_nodes[node_id].properties.insert(key, value);
        Ok(StagedPropertyUpdate {
            property_records: update.records,
            new_head: update.new_head,
            owner_record_id,
        })
    }

    pub(super) fn stage_relationship_property_update(
        &mut self,
        relationship_id: RelationshipId,
        key: String,
        value: crate::Value,
        allocation_id: Option<u64>,
        dynamic_string_id: Option<u64>,
        dynamic_array_id: Option<u64>,
    ) -> Result<StagedPropertyUpdate> {
        let key_id = self.property_key_id(&key)?;
        let relationship = self
            .relationships
            .records
            .get(relationship_id)
            .ok_or_else(|| {
                crate::Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?;
        let first_property = relationship.next_property;
        let owner_record_id = relationship.neo4j_id;
        let update = property::apply_fixed_size_update(
            &mut self.properties,
            first_property,
            key_id,
            &value,
            allocation_id,
            dynamic_string_id,
            dynamic_array_id,
        )
        .map_err(crate::Error::UnsupportedWriteQuery)?;
        if let Some(new_head) = update.new_head {
            self.relationships.records[relationship_id].next_property = Some(new_head);
        }
        self.relationships.records[relationship_id]
            .properties
            .insert(key.clone(), value.clone());
        self.query_relationships[relationship_id]
            .properties
            .insert(key, value);
        Ok(StagedPropertyUpdate {
            property_records: update.records,
            new_head: update.new_head,
            owner_record_id,
        })
    }

    pub(super) fn stage_node_property_removal(
        &mut self,
        node_id: NodeId,
        key: &str,
    ) -> Result<Option<PropertyRecordPatches>> {
        let first_property = self
            .nodes
            .records
            .get(node_id)
            .ok_or_else(|| crate::Error::Execution(format!("node id {node_id} does not exist")))?
            .next_property;
        let Some(key_id) = self.existing_property_key_id(key) else {
            return Ok(None);
        };
        let update = property::apply_inline_removal(&mut self.properties, first_property, key_id)
            .map_err(crate::Error::UnsupportedWriteQuery)?;
        if update.is_some() {
            self.nodes.records[node_id].properties.remove(key);
            self.query_nodes[node_id].properties.remove(key);
        }
        Ok(update.map(|update| update.records))
    }

    pub(super) fn stage_relationship_property_removal(
        &mut self,
        relationship_id: RelationshipId,
        key: &str,
    ) -> Result<Option<PropertyRecordPatches>> {
        let first_property = self
            .relationships
            .records
            .get(relationship_id)
            .ok_or_else(|| {
                crate::Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?
            .next_property;
        let Some(key_id) = self.existing_property_key_id(key) else {
            return Ok(None);
        };
        let update = property::apply_inline_removal(&mut self.properties, first_property, key_id)
            .map_err(crate::Error::UnsupportedWriteQuery)?;
        if update.is_some() {
            self.relationships.records[relationship_id]
                .properties
                .remove(key);
            self.query_relationships[relationship_id]
                .properties
                .remove(key);
        }
        Ok(update.map(|update| update.records))
    }

    pub fn node_count(&self) -> usize {
        self.nodes.records.len()
    }

    pub fn nodes(&self) -> &[Node] {
        &self.query_nodes
    }

    pub fn node_ids(&self) -> Vec<NodeId> {
        (0..self.query_nodes.len()).collect()
    }

    pub fn relationships(&self) -> &[Relationship] {
        &self.query_relationships
    }

    pub fn relationship_ids(&self) -> Vec<RelationshipId> {
        (0..self.query_relationships.len()).collect()
    }

    pub fn node(&self, id: NodeId) -> Option<&Node> {
        self.query_nodes.get(id)
    }

    pub fn relationship(&self, id: RelationshipId) -> Option<&Relationship> {
        self.query_relationships.get(id)
    }

    pub fn node_by_external_id(&self, external_id: &str) -> Option<NodeId> {
        self.query_nodes
            .iter()
            .find(|node| node.external_id == external_id)
            .map(|node| node.id)
    }

    pub fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId> {
        self.query_relationships
            .iter()
            .find(|relationship| relationship.external_id == external_id)
            .map(|relationship| relationship.id)
    }

    pub fn neo4j_node_ids_with_label(&self, label: &str) -> &[u64] {
        self.nodes
            .label_index
            .get(label)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn relationship_count(&self) -> usize {
        self.relationships.records.len()
    }

    pub fn neo4j_relationship_ids_from(&self, node_id: u64) -> &[u64] {
        self.relationships
            .outgoing
            .get(&node_id)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn outgoing_relationships(&self, node_id: NodeId) -> &[RelationshipId] {
        self.outgoing.get(node_id).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn incoming_relationships(&self, node_id: NodeId) -> &[RelationshipId] {
        self.incoming.get(node_id).map(Vec::as_slice).unwrap_or(&[])
    }

    pub fn nodes_with_label(&self, label: &str) -> &[NodeId] {
        self.label_index
            .get(label)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn neo4j_relationship_ids_to(&self, node_id: u64) -> &[u64] {
        self.relationships
            .incoming
            .get(&node_id)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }
}

type QueryView = (
    Vec<Node>,
    Vec<Relationship>,
    Vec<Vec<RelationshipId>>,
    Vec<Vec<RelationshipId>>,
    BTreeMap<String, Vec<NodeId>>,
);

fn build_query_view(
    nodes: &node::NodeCatalog,
    relationships: &relationship::RelationshipCatalog,
    relationship_types: &BTreeMap<u32, String>,
) -> Result<QueryView> {
    let node_ids = nodes
        .records
        .iter()
        .enumerate()
        .map(|(id, node)| (node.neo4j_id, id))
        .collect::<BTreeMap<_, _>>();
    let query_nodes = nodes
        .records
        .iter()
        .enumerate()
        .map(|(id, node)| Node {
            id,
            external_id: node.neo4j_id.to_string(),
            labels: node.labels.clone(),
            properties: node.properties.clone(),
        })
        .collect::<Vec<_>>();
    let mut outgoing = vec![Vec::new(); query_nodes.len()];
    let mut incoming = vec![Vec::new(); query_nodes.len()];
    let mut query_relationships = Vec::with_capacity(relationships.records.len());
    for (id, relationship) in relationships.records.iter().enumerate() {
        let start = node_ids[&relationship.start];
        let end = node_ids[&relationship.end];
        let relationship_type = relationship_types[&relationship.type_id].clone();
        query_relationships.push(Relationship {
            id,
            external_id: relationship.neo4j_id.to_string(),
            start,
            end,
            r#type: relationship_type,
            properties: relationship.properties.clone(),
        });
        outgoing[start].push(id);
        incoming[end].push(id);
    }
    let mut label_index: BTreeMap<String, Vec<NodeId>> = BTreeMap::new();
    for node in &query_nodes {
        for label in &node.labels {
            label_index.entry(label.clone()).or_default().push(node.id);
        }
    }
    Ok((
        query_nodes,
        query_relationships,
        outgoing,
        incoming,
        label_index,
    ))
}

impl StorageInterface for Neo4jStorage {
    fn node_ids(&self) -> Vec<NodeId> {
        (0..self.query_nodes.len()).collect()
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        self.query_nodes.get(id)
    }

    fn relationship(&self, id: RelationshipId) -> Option<&Relationship> {
        self.query_relationships.get(id)
    }

    fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.outgoing.get(id).map(Vec::as_slice).unwrap_or(&[])
    }

    fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.incoming.get(id).map(Vec::as_slice).unwrap_or(&[])
    }

    fn nodes_with_label(&self, label: &str) -> &[NodeId] {
        self.label_index
            .get(label)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    fn node_by_external_id(&self, external_id: &str) -> Option<NodeId> {
        Neo4jStorage::node_by_external_id(self, external_id)
    }

    fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId> {
        Neo4jStorage::relationship_by_external_id(self, external_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{Properties, Value};
    use std::fs::{self, File};

    fn copy_directory(source: &Path, target: &Path) {
        fs::create_dir_all(target).unwrap();
        for entry in fs::read_dir(source).unwrap() {
            let entry = entry.unwrap();
            let source_path = entry.path();
            let target_path = target.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy_directory(&source_path, &target_path);
            } else {
                fs::copy(source_path, target_path).unwrap();
            }
        }
    }

    #[test]
    fn builds_compact_query_ids_for_sparse_neo4j_records() {
        let nodes = node::NodeCatalog {
            records: vec![
                node::NodeRecord {
                    neo4j_id: 4,
                    next_property: None,
                    next_relationship: None,
                    dense: false,
                    labels: vec!["Person".to_owned()],
                    properties: Properties::new(),
                },
                node::NodeRecord {
                    neo4j_id: 19,
                    next_property: None,
                    next_relationship: None,
                    dense: true,
                    labels: vec!["Person".to_owned(), "Admin".to_owned()],
                    properties: Properties::new(),
                },
            ],
            label_index: BTreeMap::new(),
        };
        let relationships = relationship::RelationshipCatalog {
            records: vec![relationship::RelationshipRecord {
                neo4j_id: 27,
                start: 19,
                end: 4,
                type_id: 3,
                next_property: None,
                properties: Properties::new(),
            }],
            outgoing: BTreeMap::new(),
            incoming: BTreeMap::new(),
        };
        let relationship_types = BTreeMap::from([(3, "KNOWS".to_owned())]);

        let (query_nodes, query_relationships, outgoing, incoming, label_index) =
            build_query_view(&nodes, &relationships, &relationship_types).unwrap();

        assert_eq!(query_nodes[0].external_id, "4");
        assert_eq!(query_nodes[1].external_id, "19");
        assert_eq!(query_relationships[0].external_id, "27");
        assert_eq!(query_relationships[0].start, 1);
        assert_eq!(query_relationships[0].end, 0);
        assert_eq!(query_relationships[0].r#type, "KNOWS");
        assert_eq!(outgoing, vec![vec![], vec![0]]);
        assert_eq!(incoming, vec![vec![0], vec![]]);
        assert_eq!(label_index["Person"], vec![0, 1]);
        assert_eq!(label_index["Admin"], vec![1]);
    }

    #[test]
    fn graph_opens_empty_store_and_rejects_writes() {
        let directory = tempfile::tempdir().unwrap();
        let mut metadata = vec![0_u8; 13 * 9];
        let legacy = 4 * 9;
        metadata[legacy] = 1;
        metadata[legacy + 1..legacy + 9].copy_from_slice(&0xcf1b_bcdc_b7a5_6463_u64.to_be_bytes());
        let mut store_id = [0_u8; 64];
        store_id[0] = 1;
        store_id[17] = 6;
        store_id[18..24].copy_from_slice(b"record");
        store_id[24] = 7;
        store_id[25..32].copy_from_slice(b"aligned");
        store_id[32] = 1;
        store_id[33] = 1;
        for (index, chunk) in store_id.chunks_exact(8).enumerate() {
            let offset = (5 + index) * 9;
            metadata[offset] = 1;
            metadata[offset + 1..offset + 9].copy_from_slice(chunk);
        }
        fs::write(directory.path().join("neostore"), metadata).unwrap();
        for name in [
            "neostore.nodestore.db",
            "neostore.nodestore.db.labels",
            "neostore.relationshipstore.db",
            "neostore.relationshiptypestore.db",
            "neostore.propertystore.db",
            "neostore.propertystore.db.index",
            "neostore.propertystore.db.index.keys",
            "neostore.labeltokenstore.db",
        ] {
            File::create(directory.path().join(name)).unwrap();
        }
        let mut node_record = [0_u8; 15];
        node_record[0] = 1;
        node_record[1..9].copy_from_slice(&u32::MAX.to_be_bytes().repeat(2));
        fs::write(directory.path().join("neostore.nodestore.db"), node_record).unwrap();
        for name in [
            "neostore.relationshiptypestore.db.names",
            "neostore.propertystore.db.index.keys",
            "neostore.propertystore.db.arrays",
            "neostore.propertystore.db.strings",
            "neostore.labeltokenstore.db.names",
        ] {
            fs::write(directory.path().join(name), 9_u32.to_be_bytes()).unwrap();
        }

        let mut graph = crate::Graph::open_neo4j(directory.path()).unwrap();
        let result = graph.query("MATCH (n) RETURN n", BTreeMap::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert!(matches!(result.rows[0].values[0], Value::Node(_)));
        let error = graph.query("CREATE (n)", BTreeMap::new()).unwrap_err();
        assert!(error.to_string().contains("read-only"));
    }

    #[test]
    #[ignore = "requires NEO4J_REAL_FIXTURE generated by tools/neo4j-fixture-generator"]
    fn offline_fixed_size_property_update_reopens_in_littlegraph() {
        let source = std::env::var("NEO4J_REAL_FIXTURE").unwrap();
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        copy_directory(Path::new(&source), &database);

        let storage = Neo4jStorage::open(&database).unwrap();
        let alice_id = storage
            .query_nodes
            .iter()
            .position(|node| node.properties.get("name") == Some(&Value::String("Alice".into())))
            .unwrap();
        let (record_id, bytes) = storage
            .prepare_node_property_update(alice_id, "age", &Value::Integer(43))
            .unwrap();
        let property_path = database.join("neostore.propertystore.db");
        let layout = page::PageLayout::new(&property_path, storage.format, 41).unwrap();
        let mut writer = page::RecordWriter::open(&property_path, "property", layout).unwrap();
        writer.write(record_id, &bytes).unwrap();
        writer.sync_all().unwrap();
        drop(writer);
        drop(storage);

        let reopened = Neo4jStorage::open(&database).unwrap();
        let alice = reopened
            .query_nodes
            .iter()
            .find(|node| node.properties.get("name") == Some(&Value::String("Alice".into())))
            .unwrap();
        assert_eq!(alice.properties.get("age"), Some(&Value::Integer(43)));
    }
}
