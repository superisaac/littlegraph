//! Read-only access to Neo4j record stores.
//!
//! The loader validates the database layout, detects the on-disk record format,
//! and incrementally builds the immutable graph view, including entities and
//! their property chains.

mod dynamic;
mod layout;
mod node;
mod page;
mod property;
mod relationship;
mod token;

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
    query_nodes: Vec<Node>,
    query_relationships: Vec<Relationship>,
    outgoing: Vec<Vec<RelationshipId>>,
    incoming: Vec<Vec<RelationshipId>>,
    label_index: BTreeMap<String, Vec<NodeId>>,
}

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
        property::load_node_properties(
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
        property::load_relationship_properties(
            database_directory,
            format,
            &tokens.property_keys,
            &mut relationships.records,
        )?;
        let (query_nodes, query_relationships, outgoing, incoming, label_index) =
            build_query_view(&nodes, &relationships, &tokens.relationship_types)?;
        Ok(Self {
            database_directory: database_directory.to_path_buf(),
            format,
            tokens,
            nodes,
            relationships,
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::{Properties, Value};
    use std::fs::{self, File};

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
}
