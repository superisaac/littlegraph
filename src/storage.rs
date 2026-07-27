use std::collections::{BTreeMap, BTreeSet};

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
    statement_snapshot: Option<Box<Storage>>,
}

#[allow(dead_code)]
impl Storage {
    pub(crate) fn begin_statement(&mut self) -> Result<()> {
        if self.statement_snapshot.is_some() {
            return Err(Error::Execution(
                "a storage statement transaction is already active".to_owned(),
            ));
        }
        self.statement_snapshot = Some(Box::new(self.clone()));
        Ok(())
    }

    pub(crate) fn commit_statement(&mut self) -> Result<()> {
        if self.statement_snapshot.take().is_none() {
            return Err(Error::Execution(
                "no storage statement transaction is active".to_owned(),
            ));
        }
        Ok(())
    }

    pub(crate) fn rollback_statement(&mut self) -> Result<()> {
        let snapshot = self.statement_snapshot.take().ok_or_else(|| {
            Error::Execution("no storage statement transaction is active".to_owned())
        })?;
        *self = *snapshot;
        Ok(())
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
}
