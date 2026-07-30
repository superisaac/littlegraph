use crate::error::{Error, Result, TransactionErrorKind};
use crate::graph_model::{Node, NodeId, Relationship, RelationshipId};
use crate::value::{Properties, Value};

/// Read-only storage operations required to execute a query plan.
pub(crate) trait StorageInterface {
    fn check_query_control(&self) -> Result<()> {
        Ok(())
    }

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TransactionState {
    Active,
    Failed,
}

pub(crate) trait TransactionalStorage: StorageInterface {
    fn begin_transaction(&mut self) -> Result<()>;

    fn commit_transaction(&mut self) -> Result<()>;

    fn rollback_transaction(&mut self) -> Result<()>;

    fn mark_transaction_failed(&mut self) {
        if let Some(state) = self.transaction_state_mut() {
            *state = TransactionState::Failed;
        }
    }

    fn transaction_state(&self) -> Option<TransactionState>;

    fn transaction_state_mut(&mut self) -> Option<&mut TransactionState>;

    fn require_active_transaction(&self) -> Result<()> {
        match self.transaction_state() {
            Some(TransactionState::Active) => Ok(()),
            Some(TransactionState::Failed) => {
                Err(Error::Transaction(TransactionErrorKind::RollbackOnly))
            }
            None => Err(Error::Transaction(TransactionErrorKind::NotActive)),
        }
    }
}

/// Mutating operations used by Cypher write statements.
pub(crate) trait WritableStorage: TransactionalStorage {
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
