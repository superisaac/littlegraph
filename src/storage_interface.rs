use crate::error::Result;
use crate::graph_model::{Node, NodeId, Relationship, RelationshipId};
use crate::value::{Properties, Value};

/// Read-only storage operations required to execute a query plan.
pub(crate) trait StorageInterface {
    fn node_ids(&self) -> Vec<NodeId>;

    fn node(&self, id: NodeId) -> Option<&Node>;

    fn relationship(&self, id: RelationshipId) -> Option<&Relationship>;

    fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId];

    fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId];

    fn nodes_with_label(&self, label: &str) -> &[NodeId];

    fn node_by_external_id(&self, external_id: &str) -> Option<NodeId>;

    fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId>;
}

pub(crate) struct EmptyEntityLookup;

impl StorageInterface for EmptyEntityLookup {
    fn node_ids(&self) -> Vec<NodeId> {
        Vec::new()
    }

    fn node(&self, _id: NodeId) -> Option<&Node> {
        None
    }

    fn relationship(&self, _id: RelationshipId) -> Option<&Relationship> {
        None
    }

    fn outgoing_relationships(&self, _id: NodeId) -> &[RelationshipId] {
        &[]
    }

    fn incoming_relationships(&self, _id: NodeId) -> &[RelationshipId] {
        &[]
    }

    fn nodes_with_label(&self, _label: &str) -> &[NodeId] {
        &[]
    }

    fn node_by_external_id(&self, _external_id: &str) -> Option<NodeId> {
        None
    }

    fn relationship_by_external_id(&self, _external_id: &str) -> Option<RelationshipId> {
        None
    }
}

/// Mutating operations used by Cypher write statements.
///
/// Implementations delimit every statement with `begin_statement`, followed by
/// exactly one of `commit_statement` or `rollback_statement`.
pub(crate) trait WritableStorage: StorageInterface {
    fn begin_statement(&mut self) -> Result<()>;

    fn commit_statement(&mut self) -> Result<()>;

    fn rollback_statement(&mut self) -> Result<()>;

    fn create_node(&mut self, labels: Vec<String>, properties: Properties) -> Result<NodeId>;

    fn create_relationship(
        &mut self,
        start: NodeId,
        end: NodeId,
        r#type: String,
        properties: Properties,
    ) -> Result<RelationshipId>;

    fn set_node_property(&mut self, id: NodeId, key: String, value: Value) -> Result<()>;

    fn remove_node_property(&mut self, id: NodeId, key: &str) -> Result<()>;

    fn replace_node_properties(&mut self, id: NodeId, properties: Properties) -> Result<()>;

    fn set_node_label(&mut self, id: NodeId, label: String) -> Result<()>;

    fn remove_node_label(&mut self, id: NodeId, label: &str) -> Result<()>;

    fn set_relationship_property(
        &mut self,
        id: RelationshipId,
        key: String,
        value: Value,
    ) -> Result<()>;

    fn remove_relationship_property(&mut self, id: RelationshipId, key: &str) -> Result<()>;

    fn replace_relationship_properties(
        &mut self,
        id: RelationshipId,
        properties: Properties,
    ) -> Result<()>;

    fn delete_relationship(&mut self, id: RelationshipId) -> Result<()>;

    fn delete_node(&mut self, id: NodeId) -> Result<()>;

    fn detach_delete_node(&mut self, id: NodeId) -> Result<()>;
}
