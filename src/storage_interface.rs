use crate::error::Result;
use crate::storage::{Node, NodeId, Relationship, RelationshipId, Storage};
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

impl StorageInterface for Storage {
    fn node_ids(&self) -> Vec<NodeId> {
        Storage::node_ids(self)
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        Storage::node(self, id)
    }

    fn relationship(&self, id: RelationshipId) -> Option<&Relationship> {
        Storage::relationship(self, id)
    }

    fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId] {
        Storage::outgoing_relationships(self, id)
    }

    fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId] {
        Storage::incoming_relationships(self, id)
    }

    fn nodes_with_label(&self, label: &str) -> &[NodeId] {
        Storage::nodes_with_label(self, label)
    }

    fn node_by_external_id(&self, external_id: &str) -> Option<NodeId> {
        Storage::node_by_external_id(self, external_id)
    }

    fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId> {
        Storage::relationship_by_external_id(self, external_id)
    }
}

impl WritableStorage for Storage {
    fn begin_statement(&mut self) -> Result<()> {
        Storage::begin_statement(self)
    }

    fn commit_statement(&mut self) -> Result<()> {
        Storage::commit_statement(self)
    }

    fn rollback_statement(&mut self) -> Result<()> {
        Storage::rollback_statement(self)
    }

    fn create_node(&mut self, labels: Vec<String>, properties: Properties) -> Result<NodeId> {
        Storage::create_node(self, labels, properties)
    }

    fn create_relationship(
        &mut self,
        start: NodeId,
        end: NodeId,
        r#type: String,
        properties: Properties,
    ) -> Result<RelationshipId> {
        Storage::create_relationship(self, start, end, r#type, properties)
    }

    fn set_node_property(&mut self, id: NodeId, key: String, value: Value) -> Result<()> {
        Storage::set_node_property(self, id, key, value)
    }

    fn remove_node_property(&mut self, id: NodeId, key: &str) -> Result<()> {
        Storage::remove_node_property(self, id, key)
    }

    fn replace_node_properties(&mut self, id: NodeId, properties: Properties) -> Result<()> {
        Storage::replace_node_properties(self, id, properties)
    }

    fn set_node_label(&mut self, id: NodeId, label: String) -> Result<()> {
        Storage::set_node_label(self, id, label)
    }

    fn remove_node_label(&mut self, id: NodeId, label: &str) -> Result<()> {
        Storage::remove_node_label(self, id, label)
    }

    fn set_relationship_property(
        &mut self,
        id: RelationshipId,
        key: String,
        value: Value,
    ) -> Result<()> {
        Storage::set_relationship_property(self, id, key, value)
    }

    fn remove_relationship_property(&mut self, id: RelationshipId, key: &str) -> Result<()> {
        Storage::remove_relationship_property(self, id, key)
    }

    fn replace_relationship_properties(
        &mut self,
        id: RelationshipId,
        properties: Properties,
    ) -> Result<()> {
        Storage::replace_relationship_properties(self, id, properties)
    }

    fn delete_relationship(&mut self, id: RelationshipId) -> Result<()> {
        Storage::delete_relationship(self, id)
    }

    fn delete_node(&mut self, id: NodeId) -> Result<()> {
        Storage::delete_node(self, id)
    }

    fn detach_delete_node(&mut self, id: NodeId) -> Result<()> {
        Storage::detach_delete_node(self, id)
    }
}
