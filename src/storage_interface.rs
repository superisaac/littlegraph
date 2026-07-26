use crate::storage::{Node, NodeId, Relationship, RelationshipId, Storage};

/// Read-only storage operations required to execute a query plan.
pub(crate) trait StorageInterface {
    fn node_ids(&self) -> Vec<NodeId>;

    fn node(&self, id: NodeId) -> Option<&Node>;

    fn relationship(&self, id: RelationshipId) -> Option<&Relationship>;

    fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId];

    fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId];

    fn nodes_with_label(&self, label: &str) -> &[NodeId];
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
}
