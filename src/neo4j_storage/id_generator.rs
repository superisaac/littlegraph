use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{Neo4jStoreError, Result};

const META_SIZE: usize = 40;
const STATE_SIZE: usize = 114;
const STATE_FIELDS_SIZE: usize = STATE_SIZE / 2;
const HEADER_LENGTH_SIZE: usize = 4;
const ID_HEADER_SIZE: usize = 36;
const EXPECTED_IDS_PER_ENTRY: u32 = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct IdGeneratorHeader {
    pub(super) high_id: u64,
    pub(super) highest_written_id: u64,
    pub(super) generation: u64,
    pub(super) ids_per_entry: u32,
    pub(super) num_unused_ids: u64,
    pub(super) state_header_offsets: [u64; 2],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TreeState {
    page_id: u64,
    stable_generation: u32,
    unstable_generation: u32,
    clean: bool,
    valid: bool,
}

#[allow(dead_code)]
pub(super) struct IdAllocation {
    pub(super) first_id: u64,
    pub(super) header_patches: [(u64, Vec<u8>); 2],
}

pub(super) fn read(path: &Path) -> Result<IdGeneratorHeader> {
    let bytes = fs::read(path).map_err(|source| Neo4jStoreError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    if bytes.len() < META_SIZE {
        return Err(invalid(path, 0, "truncated GB+Tree metadata"));
    }
    let payload_size = read_u32(path, &bytes, 4)? as usize;
    if payload_size < STATE_SIZE + HEADER_LENGTH_SIZE + ID_HEADER_SIZE {
        return Err(invalid(path, 4, "invalid GB+Tree payload size"));
    }
    let required_len = payload_size
        .checked_mul(3)
        .ok_or_else(|| invalid(path, 4, "GB+Tree file length overflow"))?;
    if bytes.len() < required_len {
        return Err(invalid(path, bytes.len(), "truncated GB+Tree state pages"));
    }

    let state_a = read_state(path, &bytes, payload_size, 1)?;
    let state_b = read_state(path, &bytes, payload_size, 2)?;
    let selected = select_newest(path, state_a, state_b)?;
    let header = read_embedded_header(path, &bytes, payload_size, selected.page_id)?;
    let offsets = [
        state_header_offset(payload_size, 1) as u64,
        state_header_offset(payload_size, 2) as u64,
    ];
    Ok(IdGeneratorHeader {
        state_header_offsets: offsets,
        ..header
    })
}

pub(super) fn validate_writable(
    database_directory: &Path,
    store_name: &str,
    physical_record_count: u64,
) -> Result<IdGeneratorHeader> {
    let path = database_directory.join(format!("{store_name}.id"));
    let header = read(&path)?;
    if header.generation <= 1 || header.ids_per_entry != EXPECTED_IDS_PER_ENTRY {
        return Err(unsupported(
            database_directory,
            format!(
                "ID generator {} requires rebuild or uses an unsupported range size",
                path.display()
            ),
        ));
    }
    if header.high_id > physical_record_count {
        return Err(unsupported(
            database_directory,
            format!(
                "ID generator {} has high ID {}, beyond physical record capacity {physical_record_count}",
                path.display(),
                header.high_id
            ),
        ));
    }
    if header.high_id == 0 {
        if header.highest_written_id != u64::MAX {
            return Err(invalid(
                &path,
                0,
                "zero high ID has a non-empty highest-written ID",
            ));
        }
    } else if header.highest_written_id >= header.high_id {
        return Err(invalid(&path, 0, "highest-written ID is not below high ID"));
    }
    Ok(header)
}

#[allow(dead_code)]
pub(super) fn allocate_high_ids(
    header: IdGeneratorHeader,
    count: u64,
) -> std::result::Result<IdAllocation, String> {
    if count == 0 {
        return Err("ID allocation count must be greater than zero".to_owned());
    }
    let first_id = header.high_id;
    let next_high_id = first_id
        .checked_add(count)
        .ok_or_else(|| "ID generator high ID overflow".to_owned())?;
    let highest_written_id = next_high_id - 1;
    let mut values = Vec::with_capacity(16);
    values.extend_from_slice(&next_high_id.to_be_bytes());
    values.extend_from_slice(&highest_written_id.to_be_bytes());
    Ok(IdAllocation {
        first_id,
        header_patches: header
            .state_header_offsets
            .map(|offset| (offset, values.clone())),
    })
}

fn read_state(path: &Path, bytes: &[u8], page_size: usize, page_id: u64) -> Result<TreeState> {
    let offset = page_size
        .checked_mul(page_id as usize)
        .ok_or_else(|| invalid(path, 0, "state page offset overflow"))?;
    let state = bytes
        .get(offset..offset + STATE_SIZE)
        .ok_or_else(|| invalid(path, offset, "truncated tree state"))?;
    let first = &state[..STATE_FIELDS_SIZE];
    let second = &state[STATE_FIELDS_SIZE..];
    let stable_generation = u32::from_be_bytes(first[0..4].try_into().expect("fixed field"));
    let unstable_generation = u32::from_be_bytes(first[4..8].try_into().expect("fixed field"));
    let empty = first[..56].iter().all(|byte| *byte == 0);
    Ok(TreeState {
        page_id,
        stable_generation,
        unstable_generation,
        clean: first[56] == 1,
        valid: first == second && !empty,
    })
}

fn select_newest(path: &Path, a: TreeState, b: TreeState) -> Result<TreeState> {
    match (a.valid, b.valid) {
        (true, false) => Ok(a),
        (false, true) => Ok(b),
        (false, false) => Err(invalid(path, 0, "both GB+Tree state pages are invalid")),
        (true, true)
            if a.stable_generation == b.stable_generation
                && a.unstable_generation == b.unstable_generation
                && a.clean != b.clean =>
        {
            Ok(if a.clean { a } else { b })
        }
        (true, true)
            if a.stable_generation >= b.stable_generation
                && a.unstable_generation > b.unstable_generation =>
        {
            Ok(a)
        }
        (true, true)
            if b.stable_generation >= a.stable_generation
                && b.unstable_generation > a.unstable_generation =>
        {
            Ok(b)
        }
        _ => Err(invalid(
            path,
            0,
            "GB+Tree state generations do not identify a newest page",
        )),
    }
}

fn read_embedded_header(
    path: &Path,
    bytes: &[u8],
    page_size: usize,
    page_id: u64,
) -> Result<IdGeneratorHeader> {
    let offset = state_header_offset(page_size, page_id);
    let header_len = read_u32(path, bytes, offset - HEADER_LENGTH_SIZE)? as usize;
    if header_len < ID_HEADER_SIZE {
        return Err(invalid(
            path,
            offset - HEADER_LENGTH_SIZE,
            "truncated ID header",
        ));
    }
    let header = bytes
        .get(offset..offset + header_len)
        .ok_or_else(|| invalid(path, offset, "ID header extends beyond file"))?;
    Ok(IdGeneratorHeader {
        high_id: u64::from_be_bytes(header[0..8].try_into().expect("fixed field")),
        highest_written_id: u64::from_be_bytes(header[8..16].try_into().expect("fixed field")),
        generation: u64::from_be_bytes(header[16..24].try_into().expect("fixed field")),
        ids_per_entry: u32::from_be_bytes(header[24..28].try_into().expect("fixed field")),
        num_unused_ids: u64::from_be_bytes(header[28..36].try_into().expect("fixed field")),
        state_header_offsets: [0; 2],
    })
}

fn state_header_offset(page_size: usize, page_id: u64) -> usize {
    page_size * page_id as usize + STATE_SIZE + HEADER_LENGTH_SIZE
}

fn read_u32(path: &Path, bytes: &[u8], offset: usize) -> Result<u32> {
    let value = bytes
        .get(offset..offset + 4)
        .ok_or_else(|| invalid(path, offset, "truncated 32-bit field"))?;
    Ok(u32::from_be_bytes(value.try_into().expect("fixed field")))
}

fn invalid(path: &Path, offset: usize, message: impl Into<String>) -> crate::Error {
    Neo4jStoreError::InvalidMetadata {
        path: path.to_path_buf(),
        offset: offset as u64,
        message: message.into(),
    }
    .into()
}

fn unsupported(path: &Path, message: impl Into<String>) -> crate::Error {
    Neo4jStoreError::UnsupportedWritableStore {
        path: PathBuf::from(path),
        message: message.into(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_state(bytes: &mut [u8], page_size: usize, page_id: usize, unstable: u32) {
        let offset = page_size * page_id;
        let mut fields = [0_u8; STATE_FIELDS_SIZE];
        fields[0..4].copy_from_slice(&4_u32.to_be_bytes());
        fields[4..8].copy_from_slice(&unstable.to_be_bytes());
        fields[8..16].copy_from_slice(&3_u64.to_be_bytes());
        fields[56] = 1;
        bytes[offset..offset + STATE_FIELDS_SIZE].copy_from_slice(&fields);
        bytes[offset + STATE_FIELDS_SIZE..offset + STATE_SIZE].copy_from_slice(&fields);
        let header_offset = offset + STATE_SIZE;
        bytes[header_offset..header_offset + 4].copy_from_slice(&36_u32.to_be_bytes());
        let header = &mut bytes[header_offset + 4..header_offset + 40];
        header[0..8].copy_from_slice(&133_u64.to_be_bytes());
        header[8..16].copy_from_slice(&132_u64.to_be_bytes());
        header[16..24].copy_from_slice(&2_u64.to_be_bytes());
        header[24..28].copy_from_slice(&128_u32.to_be_bytes());
        header[28..36].copy_from_slice(&0_u64.to_be_bytes());
    }

    #[test]
    fn reads_the_newest_valid_id_generator_header() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        let page_size = 512;
        let mut bytes = vec![0_u8; page_size * 3];
        bytes[4..8].copy_from_slice(&(page_size as u32).to_be_bytes());
        write_state(&mut bytes, page_size, 1, 5);
        write_state(&mut bytes, page_size, 2, 4);
        fs::write(&path, bytes).unwrap();

        let header = read(&path).unwrap();
        assert_eq!(header.high_id, 133);
        assert_eq!(header.highest_written_id, 132);
        assert_eq!(header.generation, 2);
        assert_eq!(header.ids_per_entry, 128);
        assert_eq!(header.state_header_offsets, [630, 1142]);
    }

    #[test]
    fn rejects_invalid_state_copies() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        let page_size = 512;
        let mut bytes = vec![0_u8; page_size * 3];
        bytes[4..8].copy_from_slice(&(page_size as u32).to_be_bytes());
        write_state(&mut bytes, page_size, 1, 5);
        write_state(&mut bytes, page_size, 2, 4);
        bytes[page_size + STATE_FIELDS_SIZE] ^= 1;
        bytes[page_size * 2 + STATE_FIELDS_SIZE] ^= 1;
        fs::write(&path, bytes).unwrap();

        assert!(read(&path)
            .unwrap_err()
            .to_string()
            .contains("both GB+Tree state pages are invalid"));
    }

    #[test]
    fn encodes_append_only_high_id_updates_for_both_state_pages() {
        let header = IdGeneratorHeader {
            high_id: 133,
            highest_written_id: 132,
            generation: 2,
            ids_per_entry: 128,
            num_unused_ids: 0,
            state_header_offsets: [8310, 16502],
        };

        let allocation = allocate_high_ids(header, 2).unwrap();
        let patches = allocation.header_patches;
        assert_eq!(allocation.first_id, 133);
        assert_eq!(patches[0].0, 8310);
        assert_eq!(patches[1].0, 16502);
        assert_eq!(
            u64::from_be_bytes(patches[0].1[0..8].try_into().unwrap()),
            135
        );
        assert_eq!(
            u64::from_be_bytes(patches[0].1[8..16].try_into().unwrap()),
            134
        );
        assert_eq!(patches[0].1, patches[1].1);
    }

    #[test]
    #[ignore = "requires NEO4J_REAL_FIXTURE generated by tools/neo4j-fixture-generator"]
    fn reads_a_real_property_id_generator() {
        let database = std::env::var("NEO4J_REAL_FIXTURE").unwrap();
        let path = Path::new(&database).join("neostore.propertystore.db.id");
        let header = read(&path).unwrap();
        assert_eq!(header.ids_per_entry, 128);
        assert_eq!(header.highest_written_id + 1, header.high_id);
        assert_eq!(header.high_id, 133);

        let string_path = Path::new(&database).join("neostore.propertystore.db.strings.id");
        let string_header = read(&string_path).unwrap();
        assert_eq!(string_header.ids_per_entry, 128);
        assert!(string_header.high_id > 0);
        assert!(string_header.highest_written_id < string_header.high_id);

        let array_path = Path::new(&database).join("neostore.propertystore.db.arrays.id");
        let array_header = read(&array_path).unwrap();
        assert_eq!(array_header.ids_per_entry, 128);
        assert!(array_header.high_id > 0);
        assert!(array_header.highest_written_id < array_header.high_id);

        for store in [
            "neostore.propertystore.db.index",
            "neostore.propertystore.db.index.keys",
        ] {
            let token_path = Path::new(&database).join(format!("{store}.id"));
            let token_header = read(&token_path).unwrap();
            assert_eq!(token_header.ids_per_entry, 128);
            assert!(token_header.high_id > 0);
            assert!(token_header.highest_written_id < token_header.high_id);
        }
    }
}
