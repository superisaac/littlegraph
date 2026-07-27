use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::error::{Neo4jStoreError, Result};
use crate::value::Properties;

use super::page::{PageLayout, RecordReader};
use super::Neo4jStoreFormat;

const RELATIONSHIP_RECORD_SIZE: usize = 34;

#[derive(Clone, Debug, Default)]
pub(super) struct RelationshipCatalog {
    pub(super) records: Vec<RelationshipRecord>,
    pub(super) outgoing: BTreeMap<u64, Vec<u64>>,
    pub(super) incoming: BTreeMap<u64, Vec<u64>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) struct RelationshipRecord {
    pub(super) neo4j_id: u64,
    pub(super) start: u64,
    pub(super) end: u64,
    pub(super) type_id: u32,
    pub(super) next_property: Option<u64>,
    pub(super) properties: Properties,
}

pub(super) fn load(
    database_directory: &Path,
    format: Neo4jStoreFormat,
    relationship_types: &BTreeMap<u32, String>,
    nodes: &BTreeSet<u64>,
    node_relationship_heads: impl IntoIterator<Item = (u64, Option<u64>)>,
) -> Result<RelationshipCatalog> {
    let path = database_directory.join("neostore.relationshipstore.db");
    let layout = PageLayout::new(&path, format, RELATIONSHIP_RECORD_SIZE)?;
    let mut reader = RecordReader::open(&path, "relationship", layout)?;
    let mut records = Vec::new();
    let mut outgoing: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let mut incoming: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let record_count = reader.record_count();
    let mut in_use = BTreeSet::new();
    for id in 0..record_count {
        if reader.read(id)?[0] & 1 != 0 {
            in_use.insert(id);
        }
    }
    for (node_id, head) in node_relationship_heads {
        if let Some(target) = head {
            if target >= record_count || !in_use.contains(&target) {
                return Err(invalid(
                    &reader,
                    target,
                    format!(
                        "node {node_id} next relationship reference {target} is not an in-use record"
                    ),
                ));
            }
        }
    }
    for id in 0..record_count {
        let bytes = reader.read(id)?;
        if bytes[0] & 1 == 0 {
            continue;
        }
        let decoded = decode_record(&bytes);
        for (name, reference) in [
            ("first previous", decoded.first_previous),
            ("first next", decoded.first_next),
            ("second previous", decoded.second_previous),
            ("second next", decoded.second_next),
        ] {
            if let Some(target) = reference {
                if target >= record_count || !in_use.contains(&target) {
                    return Err(invalid(
                        &reader,
                        id,
                        format!("{name} relationship reference {target} is not an in-use record"),
                    ));
                }
            }
        }
        if !nodes.contains(&decoded.start) || !nodes.contains(&decoded.end) {
            return Err(invalid(
                &reader,
                id,
                "relationship endpoint node is not in use",
            ));
        }
        if !relationship_types.contains_key(&decoded.type_id) {
            return Err(invalid(
                &reader,
                id,
                format!("unknown relationship type token ID {}", decoded.type_id),
            ));
        }
        records.push(RelationshipRecord {
            neo4j_id: id,
            start: decoded.start,
            end: decoded.end,
            type_id: decoded.type_id,
            next_property: decoded.next_property,
            properties: Properties::new(),
        });
        outgoing.entry(decoded.start).or_default().push(id);
        incoming.entry(decoded.end).or_default().push(id);
    }
    Ok(RelationshipCatalog {
        records,
        outgoing,
        incoming,
    })
}

struct DecodedRelationship {
    start: u64,
    end: u64,
    type_id: u32,
    next_property: Option<u64>,
    first_previous: Option<u64>,
    first_next: Option<u64>,
    second_previous: Option<u64>,
    second_next: Option<u64>,
}

fn decode_record(bytes: &[u8]) -> DecodedRelationship {
    let header = bytes[0];
    let start_low = read_u32(&bytes[1..5]);
    let end_low = read_u32(&bytes[5..9]);
    let type_and_modifiers = read_u32(&bytes[9..13]);
    let next_property_low = read_u32(&bytes[29..33]);
    DecodedRelationship {
        start: (((header & 0x0e) as u64) << 31) | start_low as u64,
        end: (((type_and_modifiers & 0x7000_0000) as u64) << 4) | end_low as u64,
        type_id: type_and_modifiers & 0xffff,
        next_property: decode_reference(next_property_low, ((header & 0xf0) as u64) << 28),
        first_previous: decode_reference(
            read_u32(&bytes[13..17]),
            ((type_and_modifiers & 0x0e00_0000) as u64) << 7,
        ),
        first_next: decode_reference(
            read_u32(&bytes[17..21]),
            ((type_and_modifiers & 0x01c0_0000) as u64) << 10,
        ),
        second_previous: decode_reference(
            read_u32(&bytes[21..25]),
            ((type_and_modifiers & 0x0038_0000) as u64) << 13,
        ),
        second_next: decode_reference(
            read_u32(&bytes[25..29]),
            ((type_and_modifiers & 0x0007_0000) as u64) << 16,
        ),
    }
}

fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("fixed-size relationship field"))
}

fn decode_reference(low: u32, modifier: u64) -> Option<u64> {
    if modifier == 0 && low == u32::MAX {
        None
    } else {
        Some(modifier | low as u64)
    }
}

fn invalid(reader: &RecordReader, record_id: u64, message: impl Into<String>) -> crate::Error {
    Neo4jStoreError::InvalidRecord {
        path: reader.path().to_path_buf(),
        record_type: "relationship".to_owned(),
        record_id,
        offset: reader.offset(record_id).unwrap_or(u64::MAX),
        context: "relationship scan".to_owned(),
        message: message.into(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_relationship_endpoint_and_property_modifiers() {
        let mut bytes = [0_u8; RELATIONSHIP_RECORD_SIZE];
        let start = 0x05_1234_5678_u64;
        let end = 0x07_2345_6789_u64;
        let property = 0x0f_3456_789a_u64;
        bytes[0] = 1 | ((start >> 31) as u8 & 0x0e) | ((property >> 28) as u8 & 0xf0);
        bytes[1..5].copy_from_slice(&(start as u32).to_be_bytes());
        bytes[5..9].copy_from_slice(&(end as u32).to_be_bytes());
        let type_and_modifiers = 42_u32 | (((end >> 32) as u32 & 0x7) << 28);
        bytes[9..13].copy_from_slice(&type_and_modifiers.to_be_bytes());
        bytes[29..33].copy_from_slice(&(property as u32).to_be_bytes());
        let decoded = decode_record(&bytes);
        assert_eq!(decoded.start, start);
        assert_eq!(decoded.end, end);
        assert_eq!(decoded.type_id, 42);
        assert_eq!(decoded.next_property, Some(property));
    }

    #[test]
    fn decodes_unused_property_reference() {
        let mut bytes = [0_u8; RELATIONSHIP_RECORD_SIZE];
        bytes[0] = 1;
        bytes[1..5].copy_from_slice(&1_u32.to_be_bytes());
        bytes[5..9].copy_from_slice(&2_u32.to_be_bytes());
        bytes[9..13].copy_from_slice(&7_u32.to_be_bytes());
        bytes[29..33].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(decode_record(&bytes).next_property, None);
    }
}
