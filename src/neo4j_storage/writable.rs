use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::error::{Error, Result};
use crate::storage::{Node, NodeId, Relationship, RelationshipId};
use crate::storage_interface::{StorageInterface, WritableStorage};
use crate::value::{Properties, Value};

use super::page::PageLayout;
use super::transaction::{self, ChangeSet, DatabaseLock};
use super::Neo4jStorage;

const PROPERTY_STORE: &str = "neostore.propertystore.db";
const PROPERTY_ID_STORE: &str = "neostore.propertystore.db.id";
const STRING_STORE: &str = "neostore.propertystore.db.strings";
const STRING_ID_STORE: &str = "neostore.propertystore.db.strings.id";
const ARRAY_STORE: &str = "neostore.propertystore.db.arrays";
const ARRAY_ID_STORE: &str = "neostore.propertystore.db.arrays.id";
const PROPERTY_KEY_TOKEN_STORE: &str = "neostore.propertystore.db.index";
const PROPERTY_KEY_TOKEN_ID_STORE: &str = "neostore.propertystore.db.index.id";
const PROPERTY_KEY_NAME_STORE: &str = "neostore.propertystore.db.index.keys";
const PROPERTY_KEY_NAME_ID_STORE: &str = "neostore.propertystore.db.index.keys.id";
const NODE_STORE: &str = "neostore.nodestore.db";
const NODE_ID_STORE: &str = "neostore.nodestore.db.id";
const NODE_LABEL_STORE: &str = "neostore.nodestore.db.labels";
const NODE_LABEL_ID_STORE: &str = "neostore.nodestore.db.labels.id";
const LABEL_TOKEN_STORE: &str = "neostore.labeltokenstore.db";
const LABEL_TOKEN_ID_STORE: &str = "neostore.labeltokenstore.db.id";
const LABEL_NAME_STORE: &str = "neostore.labeltokenstore.db.names";
const LABEL_NAME_ID_STORE: &str = "neostore.labeltokenstore.db.names.id";
const COUNTS_STORE: &str = "neostore.counts.db";
const RELATIONSHIP_STORE: &str = "neostore.relationshipstore.db";
const PROPERTY_RECORD_SIZE: usize = 41;
const NODE_RECORD_SIZE: usize = 15;
const RELATIONSHIP_RECORD_SIZE: usize = 34;
const PROPERTY_KEY_TOKEN_RECORD_SIZE: usize = 9;
const LABEL_TOKEN_RECORD_SIZE: usize = 5;
const DYNAMIC_LABEL_FLAG: u64 = 0x80_0000_0000;
const MAX_DYNAMIC_LABEL_REFERENCE: u64 = 0x0f_ffff_ffff;

#[derive(Debug)]
struct PendingStatement {
    snapshot: Neo4jStorage,
    property_records: BTreeMap<u64, [u8; PROPERTY_RECORD_SIZE]>,
    node_records: BTreeMap<u64, [u8; NODE_RECORD_SIZE]>,
    node_label_records: BTreeMap<u64, Vec<u8>>,
    relationship_records: BTreeMap<u64, [u8; RELATIONSHIP_RECORD_SIZE]>,
    string_records: BTreeMap<u64, Vec<u8>>,
    array_records: BTreeMap<u64, Vec<u8>>,
    property_key_token_records: BTreeMap<u64, [u8; PROPERTY_KEY_TOKEN_RECORD_SIZE]>,
    property_key_name_records: BTreeMap<u64, Vec<u8>>,
    label_token_records: BTreeMap<u64, [u8; LABEL_TOKEN_RECORD_SIZE]>,
    label_name_records: BTreeMap<u64, Vec<u8>>,
    string_chain_ids: BTreeMap<u64, Vec<u64>>,
    array_chain_ids: BTreeMap<u64, Vec<u64>>,
    node_label_chain_ids: BTreeMap<u64, Vec<u64>>,
    allocated_property_records: u64,
    allocated_string_records: u64,
    allocated_array_records: u64,
    allocated_property_key_tokens: u64,
    allocated_property_key_name_records: u64,
    allocated_label_tokens: u64,
    allocated_label_name_records: u64,
    allocated_node_records: u64,
    allocated_node_label_records: u64,
    node_label_count_deltas: BTreeMap<u32, i64>,
    allowed_missing_node_label_count_keys: BTreeSet<u32>,
}

#[derive(Debug)]
pub(crate) struct Neo4jWritableStorage {
    storage: Neo4jStorage,
    _lock: DatabaseLock,
    pending: Option<PendingStatement>,
    property_id_header: super::id_generator::IdGeneratorHeader,
    property_record_capacity: u64,
    string_id_header: super::id_generator::IdGeneratorHeader,
    string_layout: super::dynamic::DynamicStoreLayout,
    array_id_header: super::id_generator::IdGeneratorHeader,
    array_layout: super::dynamic::DynamicStoreLayout,
    property_key_token_id_header: super::id_generator::IdGeneratorHeader,
    property_key_token_capacity: u64,
    property_key_name_id_header: super::id_generator::IdGeneratorHeader,
    property_key_name_layout: super::dynamic::DynamicStoreLayout,
    label_token_id_header: super::id_generator::IdGeneratorHeader,
    label_token_capacity: u64,
    label_name_id_header: super::id_generator::IdGeneratorHeader,
    label_name_layout: super::dynamic::DynamicStoreLayout,
    node_id_header: super::id_generator::IdGeneratorHeader,
    node_record_capacity: u64,
    node_label_id_header: super::id_generator::IdGeneratorHeader,
    node_label_layout: super::dynamic::DynamicStoreLayout,
}

impl Neo4jWritableStorage {
    pub(crate) fn open(database_directory: impl AsRef<Path>) -> Result<Self> {
        let database_directory = database_directory.as_ref();
        let database_lock = DatabaseLock::acquire(database_directory)?;
        transaction::recover(database_directory)?;
        super::checkpoint::validate_clean_shutdown(database_directory)?;
        let storage = Neo4jStorage::open(database_directory)?;
        super::schema::validate_writable(database_directory, storage.format())?;
        let property_path = database_directory.join(PROPERTY_STORE);
        let property_layout =
            PageLayout::new(&property_path, storage.format(), PROPERTY_RECORD_SIZE)?;
        let property_records = std::fs::metadata(&property_path)
            .map_err(|source| crate::Neo4jStoreError::Read {
                path: property_path,
                source,
            })?
            .len();
        let property_record_capacity = property_layout.record_count(property_records);
        let property_id_header = super::id_generator::validate_writable(
            database_directory,
            PROPERTY_STORE,
            property_record_capacity,
        )?;
        let string_path = database_directory.join(STRING_STORE);
        let string_layout = super::dynamic::store_layout(&string_path, storage.format())?;
        let string_id_header = super::id_generator::validate_writable(
            database_directory,
            STRING_STORE,
            string_layout.record_capacity,
        )?;
        let array_path = database_directory.join(ARRAY_STORE);
        let array_layout = super::dynamic::store_layout(&array_path, storage.format())?;
        let array_id_header = super::id_generator::validate_writable(
            database_directory,
            ARRAY_STORE,
            array_layout.record_capacity,
        )?;
        let property_key_token_path = database_directory.join(PROPERTY_KEY_TOKEN_STORE);
        let property_key_token_layout = PageLayout::new(
            &property_key_token_path,
            storage.format(),
            PROPERTY_KEY_TOKEN_RECORD_SIZE,
        )?;
        let property_key_token_file_size = std::fs::metadata(&property_key_token_path)
            .map_err(|source| crate::Neo4jStoreError::Read {
                path: property_key_token_path,
                source,
            })?
            .len();
        let property_key_token_capacity =
            property_key_token_layout.record_count(property_key_token_file_size);
        let property_key_token_id_header = super::id_generator::validate_writable(
            database_directory,
            PROPERTY_KEY_TOKEN_STORE,
            property_key_token_capacity,
        )?;
        let property_key_name_path = database_directory.join(PROPERTY_KEY_NAME_STORE);
        let property_key_name_layout =
            super::dynamic::store_layout(&property_key_name_path, storage.format())?;
        let property_key_name_id_header = super::id_generator::validate_writable(
            database_directory,
            PROPERTY_KEY_NAME_STORE,
            property_key_name_layout.record_capacity,
        )?;
        let label_token_path = database_directory.join(LABEL_TOKEN_STORE);
        let label_token_layout =
            PageLayout::new(&label_token_path, storage.format(), LABEL_TOKEN_RECORD_SIZE)?;
        let label_token_file_size = std::fs::metadata(&label_token_path)
            .map_err(|source| crate::Neo4jStoreError::Read {
                path: label_token_path,
                source,
            })?
            .len();
        let label_token_capacity = label_token_layout.record_count(label_token_file_size);
        let label_token_id_header = super::id_generator::validate_writable(
            database_directory,
            LABEL_TOKEN_STORE,
            label_token_capacity,
        )?;
        let label_name_path = database_directory.join(LABEL_NAME_STORE);
        let label_name_layout = super::dynamic::store_layout(&label_name_path, storage.format())?;
        let label_name_id_header = super::id_generator::validate_writable(
            database_directory,
            LABEL_NAME_STORE,
            label_name_layout.record_capacity,
        )?;
        let node_path = database_directory.join(NODE_STORE);
        let node_layout = PageLayout::new(&node_path, storage.format(), NODE_RECORD_SIZE)?;
        let node_file_size = std::fs::metadata(&node_path)
            .map_err(|source| crate::Neo4jStoreError::Read {
                path: node_path,
                source,
            })?
            .len();
        let node_record_capacity = node_layout.record_count(node_file_size);
        let node_id_header = super::id_generator::validate_writable(
            database_directory,
            NODE_STORE,
            node_record_capacity,
        )?;
        let node_label_path = database_directory.join(NODE_LABEL_STORE);
        let node_label_layout = super::dynamic::store_layout(&node_label_path, storage.format())?;
        let node_label_id_header = super::id_generator::validate_writable(
            database_directory,
            NODE_LABEL_STORE,
            node_label_layout.record_capacity,
        )?;
        Ok(Self {
            storage,
            _lock: database_lock,
            pending: None,
            property_id_header,
            property_record_capacity,
            string_id_header,
            string_layout,
            array_id_header,
            array_layout,
            property_key_token_id_header,
            property_key_token_capacity,
            property_key_name_id_header,
            property_key_name_layout,
            label_token_id_header,
            label_token_capacity,
            label_name_id_header,
            label_name_layout,
            node_id_header,
            node_record_capacity,
            node_label_id_header,
            node_label_layout,
        })
    }

    fn pending_mut(&mut self) -> Result<&mut PendingStatement> {
        self.pending
            .as_mut()
            .ok_or_else(|| Error::Execution("no Neo4j statement transaction is active".to_owned()))
    }

    fn unsupported(operation: &str) -> Error {
        Error::UnsupportedWriteQuery(format!(
            "writable Neo4j storage does not yet support {operation}"
        ))
    }

    fn property_allocation_candidate(&self) -> Option<u64> {
        let allocated = self.pending.as_ref()?.allocated_property_records;
        self.property_id_header
            .high_id
            .checked_add(allocated)
            .filter(|id| *id < self.property_record_capacity)
    }

    fn stage_node_head(&mut self, record_id: u64, new_head: u64) -> Result<()> {
        let database_directory = self.storage.database_directory().to_path_buf();
        let format = self.storage.format();
        let pending = self.pending_mut()?;
        if let Some(bytes) = pending.node_records.get_mut(&record_id) {
            super::node::set_next_property(bytes, new_head);
        } else {
            let bytes = super::node::read_with_next_property(
                &database_directory,
                format,
                record_id,
                new_head,
            )?;
            pending.node_records.insert(record_id, bytes);
        }
        Ok(())
    }

    fn stage_relationship_head(&mut self, record_id: u64, new_head: u64) -> Result<()> {
        let database_directory = self.storage.database_directory().to_path_buf();
        let format = self.storage.format();
        let pending = self.pending_mut()?;
        if let Some(bytes) = pending.relationship_records.get_mut(&record_id) {
            super::relationship::set_next_property(bytes, new_head);
        } else {
            let bytes = super::relationship::read_with_next_property(
                &database_directory,
                format,
                record_id,
                new_head,
            )?;
            pending.relationship_records.insert(record_id, bytes);
        }
        Ok(())
    }

    fn collect_property_update(&mut self, update: super::StagedPropertyUpdate) -> Result<()> {
        let allocated = update.new_head.is_some();
        let pending = self.pending_mut()?;
        for (record_id, bytes) in update.property_records {
            pending.property_records.insert(record_id, bytes);
        }
        if allocated {
            pending.allocated_property_records += 1;
        }
        Ok(())
    }

    fn prepare_dynamic_string(
        &self,
        value: &Value,
        existing: Option<super::property::DynamicPropertyReference>,
    ) -> Result<Option<DynamicStringUpdate>> {
        let Value::String(value) = value else {
            return Ok(None);
        };
        if value.len() <= 27 {
            return Ok(None);
        }
        if let Some(existing) = existing {
            if existing.kind != super::property::DynamicPropertyKind::String {
                return Err(Error::UnsupportedWriteQuery(
                    "replacing a dynamic array requires dynamic record reclamation".to_owned(),
                ));
            }
            let pending = self.pending.as_ref().ok_or_else(|| {
                Error::Execution("no Neo4j statement transaction is active".to_owned())
            })?;
            let mut ids = if let Some(ids) = pending.string_chain_ids.get(&existing.first_record_id)
            {
                ids.clone()
            } else {
                let path = self.storage.database_directory().join(STRING_STORE);
                let mut store = super::dynamic::DynamicStore::open(
                    &path,
                    self.storage.format(),
                    "dynamic string property",
                )?;
                store
                    .read_chain_with_ids(
                        existing.first_record_id,
                        "existing dynamic string replacement",
                    )?
                    .1
            };
            let required_records = value.len().div_ceil(self.string_layout.payload_size);
            let allocated_records = extend_dynamic_chain_ids(
                &mut ids,
                required_records,
                self.string_id_header.high_id,
                pending.allocated_string_records,
                self.string_layout.record_capacity,
                "string",
            )?;
            let records =
                super::dynamic::encode_chain_for_ids(value.as_bytes(), &ids, self.string_layout)
                    .map_err(Error::UnsupportedWriteQuery)?;
            return Ok(Some(DynamicStringUpdate {
                first_id: existing.first_record_id,
                allocated_records: allocated_records as u64,
                record_ids: ids,
                records,
            }));
        }
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        let first_id = self
            .string_id_header
            .high_id
            .checked_add(pending.allocated_string_records)
            .ok_or_else(|| Error::UnsupportedWriteQuery("dynamic string ID overflow".to_owned()))?;
        let records = super::dynamic::encode_append_only_chain(
            value.as_bytes(),
            first_id,
            self.string_layout,
        )
        .map_err(Error::UnsupportedWriteQuery)?;
        Ok(Some(DynamicStringUpdate {
            first_id,
            allocated_records: records.len() as u64,
            record_ids: records.iter().map(|record| record.0).collect(),
            records,
        }))
    }

    fn collect_dynamic_string(&mut self, update: Option<DynamicStringUpdate>) -> Result<()> {
        let Some(update) = update else {
            return Ok(());
        };
        let pending = self.pending_mut()?;
        pending.allocated_string_records += update.allocated_records;
        pending
            .string_chain_ids
            .insert(update.first_id, update.record_ids);
        for (record_id, bytes) in update.records {
            pending.string_records.insert(record_id, bytes);
        }
        Ok(())
    }

    fn prepare_dynamic_array(
        &self,
        value: &Value,
        existing: Option<super::property::DynamicPropertyReference>,
    ) -> Result<Option<DynamicArrayUpdate>> {
        let Some(payload) = super::property::encode_dynamic_array_payload(value)
            .map_err(Error::UnsupportedWriteQuery)?
        else {
            return Ok(None);
        };
        if let Some(existing) = existing {
            if existing.kind != super::property::DynamicPropertyKind::Array {
                return Err(Error::UnsupportedWriteQuery(
                    "replacing a dynamic string requires dynamic record reclamation".to_owned(),
                ));
            }
            let pending = self.pending.as_ref().ok_or_else(|| {
                Error::Execution("no Neo4j statement transaction is active".to_owned())
            })?;
            let mut ids = if let Some(ids) = pending.array_chain_ids.get(&existing.first_record_id)
            {
                ids.clone()
            } else {
                let path = self.storage.database_directory().join(ARRAY_STORE);
                let mut store = super::dynamic::DynamicStore::open(
                    &path,
                    self.storage.format(),
                    "dynamic array property",
                )?;
                store
                    .read_chain_with_ids(
                        existing.first_record_id,
                        "existing dynamic array replacement",
                    )?
                    .1
            };
            let required_records = payload.len().div_ceil(self.array_layout.payload_size);
            let allocated_records = extend_dynamic_chain_ids(
                &mut ids,
                required_records,
                self.array_id_header.high_id,
                pending.allocated_array_records,
                self.array_layout.record_capacity,
                "array",
            )?;
            let records = super::dynamic::encode_chain_for_ids(&payload, &ids, self.array_layout)
                .map_err(Error::UnsupportedWriteQuery)?;
            return Ok(Some(DynamicArrayUpdate {
                first_id: existing.first_record_id,
                allocated_records: allocated_records as u64,
                record_ids: ids,
                records,
            }));
        }
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        let first_id = self
            .array_id_header
            .high_id
            .checked_add(pending.allocated_array_records)
            .ok_or_else(|| Error::UnsupportedWriteQuery("dynamic array ID overflow".to_owned()))?;
        let records =
            super::dynamic::encode_append_only_chain(&payload, first_id, self.array_layout)
                .map_err(Error::UnsupportedWriteQuery)?;
        Ok(Some(DynamicArrayUpdate {
            first_id,
            allocated_records: records.len() as u64,
            record_ids: records.iter().map(|record| record.0).collect(),
            records,
        }))
    }

    fn collect_dynamic_array(&mut self, update: Option<DynamicArrayUpdate>) -> Result<()> {
        let Some(update) = update else {
            return Ok(());
        };
        let pending = self.pending_mut()?;
        pending.allocated_array_records += update.allocated_records;
        pending
            .array_chain_ids
            .insert(update.first_id, update.record_ids);
        for (record_id, bytes) in update.records {
            pending.array_records.insert(record_id, bytes);
        }
        Ok(())
    }

    fn prepare_node_label_update(
        &self,
        record_id: u64,
        label_ids: &[u32],
    ) -> Result<NodeLabelUpdate> {
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        let mut node_record = if let Some(bytes) = pending.node_records.get(&record_id) {
            *bytes
        } else {
            super::node::read_record(
                self.storage.database_directory(),
                self.storage.format(),
                record_id,
            )?
        };
        let current_field = super::node::label_field(&node_record);
        if current_field & DYNAMIC_LABEL_FLAG != 0 {
            if label_ids.is_empty() {
                return Err(Self::unsupported(
                    "removing a dynamic node-label chain requires record reclamation",
                ));
            }
            let first_id = current_field & MAX_DYNAMIC_LABEL_REFERENCE;
            let mut record_ids = if let Some(ids) = pending.node_label_chain_ids.get(&first_id) {
                ids.clone()
            } else {
                let path = self.storage.database_directory().join(NODE_LABEL_STORE);
                let mut store = super::dynamic::DynamicStore::open(
                    &path,
                    self.storage.format(),
                    "dynamic node label",
                )?;
                store
                    .read_chain_with_ids(
                        first_id,
                        &format!("node {record_id} dynamic label replacement"),
                    )?
                    .1
            };
            let payload = super::node::encode_dynamic_label_payload(record_id, label_ids)
                .map_err(Error::UnsupportedWriteQuery)?;
            let required_records = payload.len().div_ceil(self.node_label_layout.payload_size);
            let allocated_records = extend_dynamic_chain_ids(
                &mut record_ids,
                required_records,
                self.node_label_id_header.high_id,
                pending.allocated_node_label_records,
                self.node_label_layout.record_capacity,
                "node label",
            )?;
            let records =
                super::dynamic::encode_chain_for_ids(&payload, &record_ids, self.node_label_layout)
                    .map_err(Error::UnsupportedWriteQuery)?;
            return Ok(NodeLabelUpdate {
                node_record,
                first_id: Some(first_id),
                record_ids,
                records,
                allocated_records: allocated_records as u64,
            });
        }

        if let Ok(label_field) = super::node::encode_inline_label_field(label_ids) {
            super::node::set_label_field(&mut node_record, label_field);
            return Ok(NodeLabelUpdate {
                node_record,
                first_id: None,
                record_ids: Vec::new(),
                records: Vec::new(),
                allocated_records: 0,
            });
        }

        let payload = super::node::encode_dynamic_label_payload(record_id, label_ids)
            .map_err(Error::UnsupportedWriteQuery)?;
        let first_id = self
            .node_label_id_header
            .high_id
            .checked_add(pending.allocated_node_label_records)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery("dynamic node-label record ID overflow".to_owned())
            })?;
        if first_id > MAX_DYNAMIC_LABEL_REFERENCE {
            return Err(Error::UnsupportedWriteQuery(format!(
                "dynamic node-label record ID {first_id} exceeds the node record field"
            )));
        }
        let records =
            super::dynamic::encode_append_only_chain(&payload, first_id, self.node_label_layout)
                .map_err(Error::UnsupportedWriteQuery)?;
        let record_ids = records.iter().map(|(record_id, _)| *record_id).collect();
        super::node::set_label_field(&mut node_record, DYNAMIC_LABEL_FLAG | first_id);
        Ok(NodeLabelUpdate {
            node_record,
            first_id: Some(first_id),
            record_ids,
            allocated_records: records.len() as u64,
            records,
        })
    }

    fn collect_node_label_update(&mut self, record_id: u64, update: NodeLabelUpdate) -> Result<()> {
        let pending = self.pending_mut()?;
        pending.node_records.insert(record_id, update.node_record);
        pending.allocated_node_label_records = pending
            .allocated_node_label_records
            .checked_add(update.allocated_records)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery("dynamic node-label allocation overflow".to_owned())
            })?;
        if let Some(first_id) = update.first_id {
            pending
                .node_label_chain_ids
                .insert(first_id, update.record_ids);
        }
        pending.node_label_records.extend(update.records);
        Ok(())
    }

    fn ensure_label_token(&mut self, label: &str) -> Result<()> {
        if self.storage.has_label(label) {
            return Ok(());
        }
        if label.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "Neo4j label token names cannot be empty".to_owned(),
            ));
        }
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        let token_id = self
            .label_token_id_header
            .high_id
            .checked_add(pending.allocated_label_tokens)
            .filter(|id| *id < self.label_token_capacity)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery(
                    "label token store has no preallocated record capacity".to_owned(),
                )
            })?;
        let token_id = u32::try_from(token_id).map_err(|_| {
            Error::UnsupportedWriteQuery("label token ID exceeds 32 bits".to_owned())
        })?;
        i32::try_from(token_id).map_err(|_| {
            Error::UnsupportedWriteQuery("label token ID exceeds counts key range".to_owned())
        })?;
        let name_id = self
            .label_name_id_header
            .high_id
            .checked_add(pending.allocated_label_name_records)
            .ok_or_else(|| Error::UnsupportedWriteQuery("label name ID overflow".to_owned()))?;
        let name_records = super::dynamic::encode_append_only_chain(
            label.as_bytes(),
            name_id,
            self.label_name_layout,
        )
        .map_err(Error::UnsupportedWriteQuery)?;
        let name_id = u32::try_from(name_id).map_err(|_| {
            Error::UnsupportedWriteQuery("label name ID exceeds 32 bits".to_owned())
        })?;
        let token_record = super::token::encode_label_token(name_id);
        self.storage
            .insert_label_token(token_id, label.to_owned())?;
        let pending = self.pending_mut()?;
        pending.allocated_label_tokens += 1;
        pending.allocated_label_name_records += name_records.len() as u64;
        pending
            .label_token_records
            .insert(token_id as u64, token_record);
        pending
            .allowed_missing_node_label_count_keys
            .insert(token_id);
        for (record_id, bytes) in name_records {
            pending.label_name_records.insert(record_id, bytes);
        }
        Ok(())
    }

    fn ensure_property_key_token(&mut self, key: &str) -> Result<()> {
        if self.storage.has_property_key(key) {
            return Ok(());
        }
        if key.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "Neo4j property key token names cannot be empty".to_owned(),
            ));
        }
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        let token_id = self
            .property_key_token_id_header
            .high_id
            .checked_add(pending.allocated_property_key_tokens)
            .filter(|id| *id < self.property_key_token_capacity)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery(
                    "property key token store has no preallocated record capacity".to_owned(),
                )
            })?;
        if token_id > 0x00ff_ffff {
            return Err(Error::UnsupportedWriteQuery(format!(
                "property key token ID {token_id} exceeds 24 bits"
            )));
        }
        let name_id = self
            .property_key_name_id_header
            .high_id
            .checked_add(pending.allocated_property_key_name_records)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery("property key name ID overflow".to_owned())
            })?;
        let name_records = super::dynamic::encode_append_only_chain(
            key.as_bytes(),
            name_id,
            self.property_key_name_layout,
        )
        .map_err(Error::UnsupportedWriteQuery)?;
        let name_id = u32::try_from(name_id).map_err(|_| {
            Error::UnsupportedWriteQuery("property key name ID exceeds 32 bits".to_owned())
        })?;
        let token_id = token_id as u32;
        let token_record = super::token::encode_property_key_token(name_id);
        self.storage
            .insert_property_key_token(token_id, key.to_owned())?;
        let pending = self.pending_mut()?;
        pending.allocated_property_key_tokens += 1;
        pending.allocated_property_key_name_records += name_records.len() as u64;
        pending
            .property_key_token_records
            .insert(token_id as u64, token_record);
        for (record_id, bytes) in name_records {
            pending.property_key_name_records.insert(record_id, bytes);
        }
        Ok(())
    }
}

fn extend_dynamic_chain_ids(
    ids: &mut Vec<u64>,
    required_records: usize,
    high_id: u64,
    pending_allocations: u64,
    record_capacity: u64,
    value_kind: &str,
) -> Result<u64> {
    if required_records < ids.len() {
        return Err(Error::UnsupportedWriteQuery(format!(
            "shrinking a dynamic {value_kind} requires dynamic record reclamation"
        )));
    }
    let additional_records = required_records - ids.len();
    if additional_records == 0 {
        return Ok(0);
    }
    let additional_records = u64::try_from(additional_records).map_err(|_| {
        Error::UnsupportedWriteQuery(format!("dynamic {value_kind} record count overflow"))
    })?;
    let first_new_id = high_id
        .checked_add(pending_allocations)
        .ok_or_else(|| Error::UnsupportedWriteQuery(format!("dynamic {value_kind} ID overflow")))?;
    let end_id = first_new_id
        .checked_add(additional_records)
        .filter(|end| *end <= record_capacity)
        .ok_or_else(|| {
            Error::UnsupportedWriteQuery(format!(
                "dynamic {value_kind} store has no preallocated record capacity"
            ))
        })?;
    ids.extend(first_new_id..end_id);
    Ok(additional_records)
}

struct DynamicStringUpdate {
    first_id: u64,
    allocated_records: u64,
    record_ids: Vec<u64>,
    records: Vec<(u64, Vec<u8>)>,
}

struct DynamicArrayUpdate {
    first_id: u64,
    allocated_records: u64,
    record_ids: Vec<u64>,
    records: Vec<(u64, Vec<u8>)>,
}

struct NodeLabelUpdate {
    node_record: [u8; NODE_RECORD_SIZE],
    first_id: Option<u64>,
    record_ids: Vec<u64>,
    records: Vec<(u64, Vec<u8>)>,
    allocated_records: u64,
}

impl StorageInterface for Neo4jWritableStorage {
    fn node_ids(&self) -> Vec<NodeId> {
        self.storage.node_ids()
    }

    fn node(&self, id: NodeId) -> Option<&Node> {
        self.storage.node(id)
    }

    fn relationship(&self, id: RelationshipId) -> Option<&Relationship> {
        self.storage.relationship(id)
    }

    fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.storage.outgoing_relationships(id)
    }

    fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.storage.incoming_relationships(id)
    }

    fn nodes_with_label(&self, label: &str) -> &[NodeId] {
        self.storage.nodes_with_label(label)
    }

    fn node_by_external_id(&self, external_id: &str) -> Option<NodeId> {
        self.storage.node_by_external_id(external_id)
    }

    fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId> {
        self.storage.relationship_by_external_id(external_id)
    }
}

impl WritableStorage for Neo4jWritableStorage {
    fn begin_statement(&mut self) -> Result<()> {
        if self.pending.is_some() {
            return Err(Error::Execution(
                "a Neo4j statement transaction is already active".to_owned(),
            ));
        }
        self.pending = Some(PendingStatement {
            snapshot: self.storage.clone(),
            property_records: BTreeMap::new(),
            node_records: BTreeMap::new(),
            node_label_records: BTreeMap::new(),
            relationship_records: BTreeMap::new(),
            string_records: BTreeMap::new(),
            array_records: BTreeMap::new(),
            property_key_token_records: BTreeMap::new(),
            property_key_name_records: BTreeMap::new(),
            label_token_records: BTreeMap::new(),
            label_name_records: BTreeMap::new(),
            string_chain_ids: BTreeMap::new(),
            array_chain_ids: BTreeMap::new(),
            node_label_chain_ids: BTreeMap::new(),
            allocated_property_records: 0,
            allocated_string_records: 0,
            allocated_array_records: 0,
            allocated_property_key_tokens: 0,
            allocated_property_key_name_records: 0,
            allocated_label_tokens: 0,
            allocated_label_name_records: 0,
            allocated_node_records: 0,
            allocated_node_label_records: 0,
            node_label_count_deltas: BTreeMap::new(),
            allowed_missing_node_label_count_keys: BTreeSet::new(),
        });
        Ok(())
    }

    fn commit_statement(&mut self) -> Result<()> {
        let pending = self.pending.take().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        if pending.property_records.is_empty()
            && pending.node_records.is_empty()
            && pending.node_label_records.is_empty()
            && pending.relationship_records.is_empty()
            && pending.string_records.is_empty()
            && pending.array_records.is_empty()
            && pending.property_key_token_records.is_empty()
            && pending.property_key_name_records.is_empty()
            && pending.label_token_records.is_empty()
            && pending.label_name_records.is_empty()
        {
            return Ok(());
        }
        let database_directory = self.storage.database_directory().to_path_buf();
        let commit_result = (|| {
            let property_path = database_directory.join(PROPERTY_STORE);
            let layout =
                PageLayout::new(&property_path, self.storage.format(), PROPERTY_RECORD_SIZE)?;
            let mut change_set = ChangeSet::new(&database_directory)?;
            for (record_id, bytes) in pending.property_records {
                let offset = layout.offset(record_id, &property_path)?;
                change_set.overwrite(PROPERTY_STORE, offset, bytes.to_vec())?;
            }
            let node_path = database_directory.join(NODE_STORE);
            let node_layout = PageLayout::new(&node_path, self.storage.format(), NODE_RECORD_SIZE)?;
            for (record_id, bytes) in pending.node_records {
                let offset = node_layout.offset(record_id, &node_path)?;
                change_set.overwrite(NODE_STORE, offset, bytes.to_vec())?;
            }
            let node_label_path = database_directory.join(NODE_LABEL_STORE);
            let node_label_layout = PageLayout::new(
                &node_label_path,
                self.storage.format(),
                self.node_label_layout.record_size,
            )?;
            for (record_id, bytes) in pending.node_label_records {
                let offset = node_label_layout.offset(record_id, &node_label_path)?;
                change_set.overwrite(NODE_LABEL_STORE, offset, bytes)?;
            }
            let relationship_path = database_directory.join(RELATIONSHIP_STORE);
            let relationship_layout = PageLayout::new(
                &relationship_path,
                self.storage.format(),
                RELATIONSHIP_RECORD_SIZE,
            )?;
            for (record_id, bytes) in pending.relationship_records {
                let offset = relationship_layout.offset(record_id, &relationship_path)?;
                change_set.overwrite(RELATIONSHIP_STORE, offset, bytes.to_vec())?;
            }
            let string_path = database_directory.join(STRING_STORE);
            let string_layout = PageLayout::new(
                &string_path,
                self.storage.format(),
                self.string_layout.record_size,
            )?;
            for (record_id, bytes) in pending.string_records {
                let offset = string_layout.offset(record_id, &string_path)?;
                change_set.overwrite(STRING_STORE, offset, bytes)?;
            }
            let array_path = database_directory.join(ARRAY_STORE);
            let array_layout = PageLayout::new(
                &array_path,
                self.storage.format(),
                self.array_layout.record_size,
            )?;
            for (record_id, bytes) in pending.array_records {
                let offset = array_layout.offset(record_id, &array_path)?;
                change_set.overwrite(ARRAY_STORE, offset, bytes)?;
            }
            let property_key_token_path = database_directory.join(PROPERTY_KEY_TOKEN_STORE);
            let property_key_token_layout = PageLayout::new(
                &property_key_token_path,
                self.storage.format(),
                PROPERTY_KEY_TOKEN_RECORD_SIZE,
            )?;
            for (record_id, bytes) in pending.property_key_token_records {
                let offset =
                    property_key_token_layout.offset(record_id, &property_key_token_path)?;
                change_set.overwrite(PROPERTY_KEY_TOKEN_STORE, offset, bytes.to_vec())?;
            }
            let property_key_name_path = database_directory.join(PROPERTY_KEY_NAME_STORE);
            let property_key_name_layout = PageLayout::new(
                &property_key_name_path,
                self.storage.format(),
                self.property_key_name_layout.record_size,
            )?;
            for (record_id, bytes) in pending.property_key_name_records {
                let offset = property_key_name_layout.offset(record_id, &property_key_name_path)?;
                change_set.overwrite(PROPERTY_KEY_NAME_STORE, offset, bytes)?;
            }
            let label_token_path = database_directory.join(LABEL_TOKEN_STORE);
            let label_token_layout = PageLayout::new(
                &label_token_path,
                self.storage.format(),
                LABEL_TOKEN_RECORD_SIZE,
            )?;
            for (record_id, bytes) in pending.label_token_records {
                let offset = label_token_layout.offset(record_id, &label_token_path)?;
                change_set.overwrite(LABEL_TOKEN_STORE, offset, bytes.to_vec())?;
            }
            let label_name_path = database_directory.join(LABEL_NAME_STORE);
            let label_name_layout = PageLayout::new(
                &label_name_path,
                self.storage.format(),
                self.label_name_layout.record_size,
            )?;
            for (record_id, bytes) in pending.label_name_records {
                let offset = label_name_layout.offset(record_id, &label_name_path)?;
                change_set.overwrite(LABEL_NAME_STORE, offset, bytes)?;
            }
            if pending.allocated_property_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.property_id_header,
                    pending.allocated_property_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(PROPERTY_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_string_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.string_id_header,
                    pending.allocated_string_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(STRING_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_array_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.array_id_header,
                    pending.allocated_array_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(ARRAY_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_property_key_tokens > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.property_key_token_id_header,
                    pending.allocated_property_key_tokens,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(PROPERTY_KEY_TOKEN_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_property_key_name_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.property_key_name_id_header,
                    pending.allocated_property_key_name_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(PROPERTY_KEY_NAME_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_label_tokens > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.label_token_id_header,
                    pending.allocated_label_tokens,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(LABEL_TOKEN_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_label_name_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.label_name_id_header,
                    pending.allocated_label_name_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(LABEL_NAME_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_node_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.node_id_header,
                    pending.allocated_node_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(NODE_ID_STORE, offset, bytes)?;
                }
            }
            if pending.allocated_node_records > 0 || !pending.node_label_count_deltas.is_empty() {
                let mut count_increments = Vec::new();
                if pending.allocated_node_records > 0 {
                    let increment =
                        i64::try_from(pending.allocated_node_records).map_err(|_| {
                            Error::UnsupportedWriteQuery(
                                "node count increment exceeds i64".to_owned(),
                            )
                        })?;
                    count_increments.push((-1, increment));
                }
                for (label_id, increment) in &pending.node_label_count_deltas {
                    let label_id = i32::try_from(*label_id).map_err(|_| {
                        Error::UnsupportedWriteQuery(format!(
                            "label token ID {label_id} exceeds counts key range"
                        ))
                    })?;
                    count_increments.push((label_id, *increment));
                }
                let new_keys = pending
                    .allowed_missing_node_label_count_keys
                    .iter()
                    .map(|label_id| i32::try_from(*label_id))
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|_| {
                        Error::UnsupportedWriteQuery(
                            "new label token ID exceeds counts key range".to_owned(),
                        )
                    })?;
                let counts = super::counts::prepare_node_count_changes(
                    &database_directory.join(COUNTS_STORE),
                    &count_increments,
                    &new_keys,
                )?;
                change_set.append(COUNTS_STORE, counts.appended_page)?;
                change_set.overwrite(COUNTS_STORE, counts.state_page_offset, counts.state_page)?;
            }
            if pending.allocated_node_label_records > 0 {
                let allocation = super::id_generator::allocate_high_ids(
                    self.node_label_id_header,
                    pending.allocated_node_label_records,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                for (offset, bytes) in allocation.header_patches {
                    change_set.overwrite(NODE_LABEL_ID_STORE, offset, bytes)?;
                }
            }
            transaction::commit(&change_set)
        })();
        if let Err(error) = commit_result {
            self.storage = pending.snapshot;
            transaction::recover(&database_directory)?;
            self.storage = Neo4jStorage::open(&database_directory)?;
            self.property_id_header = super::id_generator::validate_writable(
                &database_directory,
                PROPERTY_STORE,
                self.property_record_capacity,
            )?;
            self.string_id_header = super::id_generator::validate_writable(
                &database_directory,
                STRING_STORE,
                self.string_layout.record_capacity,
            )?;
            self.array_id_header = super::id_generator::validate_writable(
                &database_directory,
                ARRAY_STORE,
                self.array_layout.record_capacity,
            )?;
            self.property_key_token_id_header = super::id_generator::validate_writable(
                &database_directory,
                PROPERTY_KEY_TOKEN_STORE,
                self.property_key_token_capacity,
            )?;
            self.property_key_name_id_header = super::id_generator::validate_writable(
                &database_directory,
                PROPERTY_KEY_NAME_STORE,
                self.property_key_name_layout.record_capacity,
            )?;
            self.label_token_id_header = super::id_generator::validate_writable(
                &database_directory,
                LABEL_TOKEN_STORE,
                self.label_token_capacity,
            )?;
            self.label_name_id_header = super::id_generator::validate_writable(
                &database_directory,
                LABEL_NAME_STORE,
                self.label_name_layout.record_capacity,
            )?;
            self.node_id_header = super::id_generator::validate_writable(
                &database_directory,
                NODE_STORE,
                self.node_record_capacity,
            )?;
            self.node_label_id_header = super::id_generator::validate_writable(
                &database_directory,
                NODE_LABEL_STORE,
                self.node_label_layout.record_capacity,
            )?;
            return Err(error);
        }
        if pending.allocated_property_records > 0 {
            self.property_id_header = super::id_generator::validate_writable(
                &database_directory,
                PROPERTY_STORE,
                self.property_record_capacity,
            )?;
        }
        if pending.allocated_string_records > 0 {
            self.string_id_header = super::id_generator::validate_writable(
                &database_directory,
                STRING_STORE,
                self.string_layout.record_capacity,
            )?;
        }
        if pending.allocated_array_records > 0 {
            self.array_id_header = super::id_generator::validate_writable(
                &database_directory,
                ARRAY_STORE,
                self.array_layout.record_capacity,
            )?;
        }
        if pending.allocated_property_key_tokens > 0 {
            self.property_key_token_id_header = super::id_generator::validate_writable(
                &database_directory,
                PROPERTY_KEY_TOKEN_STORE,
                self.property_key_token_capacity,
            )?;
        }
        if pending.allocated_property_key_name_records > 0 {
            self.property_key_name_id_header = super::id_generator::validate_writable(
                &database_directory,
                PROPERTY_KEY_NAME_STORE,
                self.property_key_name_layout.record_capacity,
            )?;
        }
        if pending.allocated_label_tokens > 0 {
            self.label_token_id_header = super::id_generator::validate_writable(
                &database_directory,
                LABEL_TOKEN_STORE,
                self.label_token_capacity,
            )?;
        }
        if pending.allocated_label_name_records > 0 {
            self.label_name_id_header = super::id_generator::validate_writable(
                &database_directory,
                LABEL_NAME_STORE,
                self.label_name_layout.record_capacity,
            )?;
        }
        if pending.allocated_node_records > 0 {
            self.node_id_header = super::id_generator::validate_writable(
                &database_directory,
                NODE_STORE,
                self.node_record_capacity,
            )?;
        }
        if pending.allocated_node_label_records > 0 {
            self.node_label_id_header = super::id_generator::validate_writable(
                &database_directory,
                NODE_LABEL_STORE,
                self.node_label_layout.record_capacity,
            )?;
        }
        Ok(())
    }

    fn rollback_statement(&mut self) -> Result<()> {
        let pending = self.pending.take().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        transaction::recover(self.storage.database_directory())?;
        self.storage = pending.snapshot;
        Ok(())
    }

    fn create_node(&mut self, labels: Vec<String>, properties: Properties) -> Result<NodeId> {
        for label in &labels {
            self.ensure_label_token(label)?;
        }
        let labels = self.storage.existing_labels(&labels)?;
        let labels_without_counts = labels
            .iter()
            .filter_map(|(label_id, label)| {
                self.storage
                    .nodes_with_label(label)
                    .is_empty()
                    .then_some(*label_id)
            })
            .collect::<Vec<_>>();
        let label_ids = labels.iter().map(|(id, _)| *id).collect::<Vec<_>>();
        let pending = self.pending.as_ref().ok_or_else(|| {
            Error::Execution("no Neo4j statement transaction is active".to_owned())
        })?;
        let record_id = self
            .node_id_header
            .high_id
            .checked_add(pending.allocated_node_records)
            .filter(|id| *id < self.node_record_capacity)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery(
                    "node store has no preallocated record capacity".to_owned(),
                )
            })?;
        let dynamic_label_records = match super::node::encode_inline_label_field(&label_ids) {
            Ok(label_field) => (label_field, Vec::new()),
            Err(_) => {
                let payload = super::node::encode_dynamic_label_payload(record_id, &label_ids)
                    .map_err(Error::UnsupportedWriteQuery)?;
                let first_id = self
                    .node_label_id_header
                    .high_id
                    .checked_add(pending.allocated_node_label_records)
                    .ok_or_else(|| {
                        Error::UnsupportedWriteQuery(
                            "dynamic node-label record ID overflow".to_owned(),
                        )
                    })?;
                if first_id > MAX_DYNAMIC_LABEL_REFERENCE {
                    return Err(Error::UnsupportedWriteQuery(format!(
                        "dynamic node-label record ID {first_id} exceeds the node record field"
                    )));
                }
                let records = super::dynamic::encode_append_only_chain(
                    &payload,
                    first_id,
                    self.node_label_layout,
                )
                .map_err(Error::UnsupportedWriteQuery)?;
                (DYNAMIC_LABEL_FLAG | first_id, records)
            }
        };
        let (label_field, dynamic_label_records) = dynamic_label_records;
        let bytes = super::node::encode_record(None, None, false, label_field)
            .map_err(Error::UnsupportedWriteQuery)?;
        let id = self.storage.insert_node(record_id, labels)?;
        let pending = self.pending_mut()?;
        pending.node_records.insert(record_id, bytes);
        pending.allocated_node_records += 1;
        pending.allocated_node_label_records = pending
            .allocated_node_label_records
            .checked_add(dynamic_label_records.len() as u64)
            .ok_or_else(|| {
                Error::UnsupportedWriteQuery("dynamic node-label allocation overflow".to_owned())
            })?;
        if label_field & DYNAMIC_LABEL_FLAG != 0 {
            pending.node_label_chain_ids.insert(
                label_field & MAX_DYNAMIC_LABEL_REFERENCE,
                dynamic_label_records
                    .iter()
                    .map(|(record_id, _)| *record_id)
                    .collect(),
            );
        }
        pending.node_label_records.extend(dynamic_label_records);
        for label_id in label_ids {
            *pending.node_label_count_deltas.entry(label_id).or_default() += 1;
        }
        pending
            .allowed_missing_node_label_count_keys
            .extend(labels_without_counts);
        for (key, value) in properties {
            self.set_node_property(id, key, value)?;
        }
        Ok(id)
    }

    fn create_relationship(
        &mut self,
        _start: NodeId,
        _end: NodeId,
        _type: String,
        _properties: Properties,
    ) -> Result<RelationshipId> {
        Err(Self::unsupported("CREATE relationship"))
    }

    fn set_node_property(&mut self, id: NodeId, key: String, value: Value) -> Result<()> {
        self.pending_mut()?;
        let node = self
            .storage
            .node(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        if node.properties.get(&key) == Some(&value) {
            return Ok(());
        }
        let existing_dynamic = self.storage.node_dynamic_property(id, &key)?;
        self.ensure_property_key_token(&key)?;
        let allocation_id = self.property_allocation_candidate();
        let dynamic_string = self.prepare_dynamic_string(&value, existing_dynamic)?;
        let dynamic_string_id = dynamic_string.as_ref().map(|update| update.first_id);
        let dynamic_array = self.prepare_dynamic_array(&value, existing_dynamic)?;
        let dynamic_array_id = dynamic_array.as_ref().map(|update| update.first_id);
        let update = self.storage.stage_node_property_update(
            id,
            key,
            value,
            allocation_id,
            dynamic_string_id,
            dynamic_array_id,
        )?;
        if let Some(new_head) = update.new_head {
            self.stage_node_head(update.owner_record_id, new_head)?;
        }
        self.collect_property_update(update)?;
        self.collect_dynamic_string(dynamic_string)?;
        self.collect_dynamic_array(dynamic_array)?;
        Ok(())
    }

    fn remove_node_property(&mut self, id: NodeId, key: &str) -> Result<()> {
        self.pending_mut()?;
        if let Some(records) = self.storage.stage_node_property_removal(id, key)? {
            for (record_id, bytes) in records {
                self.pending_mut()?
                    .property_records
                    .insert(record_id, bytes);
            }
        }
        Ok(())
    }

    fn replace_node_properties(&mut self, id: NodeId, properties: Properties) -> Result<()> {
        self.pending_mut()?;
        let current = self
            .storage
            .node(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?
            .properties
            .clone();
        for (key, value) in &properties {
            if current.get(key) != Some(value) {
                self.set_node_property(id, key.clone(), value.clone())?;
            }
        }
        for key in current.keys() {
            if !properties.contains_key(key) {
                self.remove_node_property(id, key)?;
            }
        }
        Ok(())
    }

    fn set_node_label(&mut self, id: NodeId, label: String) -> Result<()> {
        self.pending_mut()?;
        let node = self
            .storage
            .node(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        if node.labels.contains(&label) {
            return Ok(());
        }
        self.ensure_label_token(&label)?;
        let resolved = self.storage.existing_labels(std::slice::from_ref(&label))?;
        let label_id = resolved[0].0;
        let allow_missing_count = self.storage.nodes_with_label(&label).is_empty();
        let mut label_ids = self.storage.node_label_ids(id)?;
        label_ids.push(label_id);
        let neo4j_id = self.storage.node_neo4j_id(id)?;
        let update = self.prepare_node_label_update(neo4j_id, &label_ids)?;
        let next_increment = self
            .pending
            .as_ref()
            .and_then(|pending| pending.node_label_count_deltas.get(&label_id))
            .copied()
            .unwrap_or_default()
            .checked_add(1)
            .ok_or_else(|| Error::UnsupportedWriteQuery("label count overflow".to_owned()))?;
        self.collect_node_label_update(neo4j_id, update)?;
        self.storage.insert_node_label(id, label)?;
        let pending = self.pending_mut()?;
        if allow_missing_count {
            pending
                .allowed_missing_node_label_count_keys
                .insert(label_id);
        }
        if next_increment == 0 {
            pending.node_label_count_deltas.remove(&label_id);
        } else {
            pending
                .node_label_count_deltas
                .insert(label_id, next_increment);
        }
        Ok(())
    }

    fn remove_node_label(&mut self, id: NodeId, label: &str) -> Result<()> {
        self.pending_mut()?;
        let node = self
            .storage
            .node(id)
            .ok_or_else(|| Error::Execution(format!("node id {id} does not exist")))?;
        if !node.labels.iter().any(|node_label| node_label == label) {
            return Ok(());
        }
        let resolved = self.storage.existing_labels(&[label.to_owned()])?;
        let label_id = resolved[0].0;
        let mut label_ids = self.storage.node_label_ids(id)?;
        label_ids.retain(|existing| *existing != label_id);
        let neo4j_id = self.storage.node_neo4j_id(id)?;
        let update = self.prepare_node_label_update(neo4j_id, &label_ids)?;
        let next_delta = self
            .pending
            .as_ref()
            .and_then(|pending| pending.node_label_count_deltas.get(&label_id))
            .copied()
            .unwrap_or_default()
            .checked_sub(1)
            .ok_or_else(|| Error::UnsupportedWriteQuery("label count delta overflow".to_owned()))?;
        self.collect_node_label_update(neo4j_id, update)?;
        self.storage.remove_node_label(id, label)?;
        let pending = self.pending_mut()?;
        if next_delta == 0 {
            pending.node_label_count_deltas.remove(&label_id);
        } else {
            pending.node_label_count_deltas.insert(label_id, next_delta);
        }
        Ok(())
    }

    fn set_relationship_property(
        &mut self,
        id: RelationshipId,
        key: String,
        value: Value,
    ) -> Result<()> {
        self.pending_mut()?;
        let relationship = self
            .storage
            .relationship(id)
            .ok_or_else(|| Error::Execution(format!("relationship id {id} does not exist")))?;
        if relationship.properties.get(&key) == Some(&value) {
            return Ok(());
        }
        let existing_dynamic = self.storage.relationship_dynamic_property(id, &key)?;
        self.ensure_property_key_token(&key)?;
        let allocation_id = self.property_allocation_candidate();
        let dynamic_string = self.prepare_dynamic_string(&value, existing_dynamic)?;
        let dynamic_string_id = dynamic_string.as_ref().map(|update| update.first_id);
        let dynamic_array = self.prepare_dynamic_array(&value, existing_dynamic)?;
        let dynamic_array_id = dynamic_array.as_ref().map(|update| update.first_id);
        let update = self.storage.stage_relationship_property_update(
            id,
            key,
            value,
            allocation_id,
            dynamic_string_id,
            dynamic_array_id,
        )?;
        if let Some(new_head) = update.new_head {
            self.stage_relationship_head(update.owner_record_id, new_head)?;
        }
        self.collect_property_update(update)?;
        self.collect_dynamic_string(dynamic_string)?;
        self.collect_dynamic_array(dynamic_array)?;
        Ok(())
    }

    fn remove_relationship_property(&mut self, id: RelationshipId, key: &str) -> Result<()> {
        self.pending_mut()?;
        if let Some(records) = self.storage.stage_relationship_property_removal(id, key)? {
            for (record_id, bytes) in records {
                self.pending_mut()?
                    .property_records
                    .insert(record_id, bytes);
            }
        }
        Ok(())
    }

    fn replace_relationship_properties(
        &mut self,
        id: RelationshipId,
        properties: Properties,
    ) -> Result<()> {
        self.pending_mut()?;
        let current = self
            .storage
            .relationship(id)
            .ok_or_else(|| Error::Execution(format!("relationship id {id} does not exist")))?
            .properties
            .clone();
        for (key, value) in &properties {
            if current.get(key) != Some(value) {
                self.set_relationship_property(id, key.clone(), value.clone())?;
            }
        }
        for key in current.keys() {
            if !properties.contains_key(key) {
                self.remove_relationship_property(id, key)?;
            }
        }
        Ok(())
    }

    fn delete_relationship(&mut self, _id: RelationshipId) -> Result<()> {
        Err(Self::unsupported("DELETE relationship"))
    }

    fn delete_node(&mut self, _id: NodeId) -> Result<()> {
        Err(Self::unsupported("DELETE node"))
    }

    fn detach_delete_node(&mut self, _id: NodeId) -> Result<()> {
        Err(Self::unsupported("DETACH DELETE"))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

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
    fn extends_dynamic_chain_after_all_pending_allocations() {
        let mut ids = vec![3, 9];
        let allocated = extend_dynamic_chain_ids(&mut ids, 5, 20, 4, 30, "string").unwrap();
        assert_eq!(allocated, 3);
        assert_eq!(ids, [3, 9, 24, 25, 26]);

        let allocated = extend_dynamic_chain_ids(&mut ids, 5, u64::MAX, 1, 30, "string").unwrap();
        assert_eq!(allocated, 0);
        assert_eq!(ids, [3, 9, 24, 25, 26]);
    }

    #[test]
    fn rejects_invalid_dynamic_chain_extensions_without_mutating_ids() {
        let original = vec![3, 9];

        let mut ids = original.clone();
        let error = extend_dynamic_chain_ids(&mut ids, 1, 20, 0, 30, "array").unwrap_err();
        assert!(error.to_string().contains("reclamation"));
        assert_eq!(ids, original);

        let mut ids = original.clone();
        let error =
            extend_dynamic_chain_ids(&mut ids, 3, u64::MAX, 1, u64::MAX, "array").unwrap_err();
        assert!(error.to_string().contains("ID overflow"));
        assert_eq!(ids, original);

        let mut ids = original.clone();
        let error = extend_dynamic_chain_ids(&mut ids, 4, 20, 0, 21, "array").unwrap_err();
        assert!(error.to_string().contains("preallocated record capacity"));
        assert_eq!(ids, original);
    }

    #[test]
    #[ignore = "requires NEO4J_REAL_FIXTURE generated by tools/neo4j-fixture-generator"]
    fn commits_and_rolls_back_fixed_size_properties_on_a_real_store() {
        let source = std::env::var("NEO4J_REAL_FIXTURE").unwrap();
        let directory = tempfile::tempdir().unwrap();
        let source = Path::new(&source);
        let source_data = source.parent().unwrap().parent().unwrap();
        let source_transactions = source_data
            .join("transactions")
            .join(source.file_name().unwrap());
        let database = directory.path().join("data/databases/neo4j");
        let transactions = directory.path().join("data/transactions/neo4j");
        copy_directory(source, &database);
        copy_directory(&source_transactions, &transactions);

        let mut writable = Neo4jWritableStorage::open(&database).unwrap();
        let alice_id = writable
            .storage
            .query_nodes
            .iter()
            .position(|node| node.properties.get("name") == Some(&Value::String("Alice".into())))
            .unwrap();
        let relationship_id = writable
            .storage
            .query_relationships
            .iter()
            .position(|relationship| relationship.properties.contains_key("since"))
            .unwrap();
        writable.begin_statement().unwrap();
        writable
            .set_node_property(alice_id, "age".into(), Value::Integer(43))
            .unwrap();
        writable
            .set_node_property(alice_id, "active".into(), Value::Boolean(false))
            .unwrap();
        writable
            .set_relationship_property(relationship_id, "since".into(), Value::Integer(2026))
            .unwrap();
        assert_eq!(
            writable.node(alice_id).unwrap().properties.get("age"),
            Some(&Value::Integer(43))
        );
        assert_eq!(
            writable
                .relationship(relationship_id)
                .unwrap()
                .properties
                .get("since"),
            Some(&Value::Integer(2026))
        );
        writable.commit_statement().unwrap();
        assert!(!database.join(".littlegraph-write-journal").exists());

        writable.begin_statement().unwrap();
        writable.remove_node_property(alice_id, "active").unwrap();
        writable.commit_statement().unwrap();
        assert_eq!(
            writable.node(alice_id).unwrap().properties.get("active"),
            None
        );

        writable.begin_statement().unwrap();
        writable
            .set_node_property(alice_id, "age".into(), Value::Integer(44))
            .unwrap();
        writable.rollback_statement().unwrap();
        assert_eq!(
            writable.node(alice_id).unwrap().properties.get("age"),
            Some(&Value::Integer(43))
        );
        drop(writable);

        let reopened = Neo4jStorage::open(&database).unwrap();
        let alice = reopened
            .query_nodes
            .iter()
            .find(|node| node.properties.get("name") == Some(&Value::String("Alice".into())))
            .unwrap();
        assert_eq!(alice.properties.get("age"), Some(&Value::Integer(43)));
        assert_eq!(alice.properties.get("active"), None);
        assert!(reopened
            .query_relationships
            .iter()
            .any(
                |relationship| relationship.properties.get("since") == Some(&Value::Integer(2026))
            ));
    }
}
