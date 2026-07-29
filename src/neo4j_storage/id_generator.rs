use std::fs;
use std::path::{Path, PathBuf};

use crate::error::{Neo4jStoreError, Result};

const META_SIZE: usize = 40;
const STATE_SIZE: usize = 114;
const STATE_FIELDS_SIZE: usize = STATE_SIZE / 2;
const HEADER_LENGTH_SIZE: usize = 4;
const ID_HEADER_SIZE: usize = 36;
const EXPECTED_IDS_PER_ENTRY: u32 = 128;
const PAGE_SIZE: usize = 8192;
const BASE_HEADER_SIZE: usize = 82;
const KEY_SIZE: usize = 8;
const LONGS_PER_ENTRY: usize = EXPECTED_IDS_PER_ENTRY as usize / u64::BITS as usize;
const BITSET_COUNT: usize = 3;
const VALUE_SIZE: usize = 8 + LONGS_PER_ENTRY * 8 * BITSET_COUNT;
const MAX_KEY_COUNT: usize = (PAGE_SIZE - BASE_HEADER_SIZE) / (KEY_SIZE + VALUE_SIZE);
const VALUE_AREA_OFFSET: usize = BASE_HEADER_SIZE + MAX_KEY_COUNT * KEY_SIZE;
const ID_RANGE_LAYOUT_IDENTIFIER: u64 = 3_735_929_054 + EXPECTED_IDS_PER_ENTRY as u64;
const TREE_NODE: u8 = 1;
const LEAF_NODE: u8 = 1;
const DATA_LAYER: u8 = 0;
const BITSET_COMMIT: usize = 0;
const BITSET_REUSE: usize = 1;
const BITSET_RESERVED: usize = 2;

pub(super) fn empty_file(high_id: u64) -> Vec<u8> {
    let highest_written_id = high_id.checked_sub(1).unwrap_or(u64::MAX);
    let mut bytes = vec![0_u8; PAGE_SIZE * 4];
    bytes[4..8].copy_from_slice(&(PAGE_SIZE as u32).to_be_bytes());
    bytes[8..16].copy_from_slice(&ID_RANGE_LAYOUT_IDENTIFIER.to_be_bytes());
    write_empty_state(&mut bytes, 1, 5, high_id, highest_written_id);
    write_empty_state(&mut bytes, 2, 4, high_id, highest_written_id);
    let root = &mut bytes[3 * PAGE_SIZE..4 * PAGE_SIZE];
    root[0] = TREE_NODE;
    root[1] = LEAF_NODE;
    root[2..6].copy_from_slice(&3_u32.to_be_bytes());
    bytes
}

fn write_empty_state(
    bytes: &mut [u8],
    page_id: usize,
    unstable: u32,
    high_id: u64,
    highest_written_id: u64,
) {
    let offset = PAGE_SIZE * page_id;
    let mut fields = [0_u8; STATE_FIELDS_SIZE];
    fields[0..4].copy_from_slice(&4_u32.to_be_bytes());
    fields[4..8].copy_from_slice(&unstable.to_be_bytes());
    fields[8..16].copy_from_slice(&3_u64.to_be_bytes());
    fields[16..24].copy_from_slice(&3_u64.to_be_bytes());
    fields[56] = 1;
    bytes[offset..offset + STATE_FIELDS_SIZE].copy_from_slice(&fields);
    bytes[offset + STATE_FIELDS_SIZE..offset + STATE_SIZE].copy_from_slice(&fields);
    let header_offset = offset + STATE_SIZE;
    bytes[header_offset..header_offset + HEADER_LENGTH_SIZE]
        .copy_from_slice(&(ID_HEADER_SIZE as u32).to_be_bytes());
    let header = &mut bytes
        [header_offset + HEADER_LENGTH_SIZE..header_offset + HEADER_LENGTH_SIZE + ID_HEADER_SIZE];
    header[0..8].copy_from_slice(&high_id.to_be_bytes());
    header[8..16].copy_from_slice(&highest_written_id.to_be_bytes());
    header[16..24].copy_from_slice(&2_u64.to_be_bytes());
    header[24..28].copy_from_slice(&EXPECTED_IDS_PER_ENTRY.to_be_bytes());
}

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
    root_id: u64,
    root_generation: u64,
    clean: bool,
    valid: bool,
}

#[allow(dead_code)]
pub(super) struct IdAllocation {
    pub(super) first_id: u64,
    pub(super) header_patches: [(u64, Vec<u8>); 2],
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct IdFreeUpdate {
    pub(super) root_page_offset: u64,
    pub(super) root_page: Vec<u8>,
    pub(super) header_patches: [(u64, Vec<u8>); 2],
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct IdReuseUpdate {
    pub(super) ids: Vec<u64>,
    pub(super) root_page_offset: u64,
    pub(super) root_page: Vec<u8>,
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

pub(super) fn prepare_mark_deleted_and_free(path: &Path, ids: &[u64]) -> Result<IdFreeUpdate> {
    if ids.is_empty() {
        return Err(invalid(path, 0, "ID free list cannot be empty"));
    }
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    if ids.windows(2).any(|pair| pair[0] == pair[1]) {
        return Err(invalid(path, 0, "ID free list contains a duplicate ID"));
    }

    let bytes = fs::read(path).map_err(|source| Neo4jStoreError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    validate_range_metadata(path, &bytes)?;
    let state_a = read_state(path, &bytes, PAGE_SIZE, 1)?;
    let state_b = read_state(path, &bytes, PAGE_SIZE, 2)?;
    let selected = select_newest(path, state_a, state_b)?;
    let header = read_embedded_header(path, &bytes, PAGE_SIZE, selected.page_id)?;
    if header.ids_per_entry != EXPECTED_IDS_PER_ENTRY {
        return Err(invalid(path, 0, "unsupported ID range size"));
    }
    if ids.iter().any(|id| *id >= header.high_id) {
        return Err(invalid(
            path,
            0,
            "cannot free an ID at or above the high ID",
        ));
    }

    let root_offset = usize::try_from(selected.root_id)
        .ok()
        .and_then(|id| id.checked_mul(PAGE_SIZE))
        .ok_or_else(|| invalid(path, 0, "ID range root page offset overflow"))?;
    let mut root = bytes
        .get(root_offset..root_offset + PAGE_SIZE)
        .ok_or_else(|| invalid(path, root_offset, "ID range root page is truncated"))?
        .to_vec();
    validate_range_root(path, root_offset, &root, selected.root_generation)?;
    let key_count = read_u32_from(&root, 6) as usize;
    let mut entries = (0..key_count)
        .map(|position| {
            let key_offset = BASE_HEADER_SIZE + position * KEY_SIZE;
            let value_offset = VALUE_AREA_OFFSET + position * VALUE_SIZE;
            let key = read_u64_from(&root, key_offset);
            let value: [u8; VALUE_SIZE] = root[value_offset..value_offset + VALUE_SIZE]
                .try_into()
                .expect("validated fixed-size ID range value");
            (key, value)
        })
        .collect::<Vec<_>>();

    for id in &ids {
        let range_index = *id / EXPECTED_IDS_PER_ENTRY as u64;
        let offset_in_range = (*id % EXPECTED_IDS_PER_ENTRY as u64) as usize;
        let position = entries.iter().position(|(key, _)| *key == range_index);
        let position = if let Some(position) = position {
            position
        } else {
            let mut value = [0_u8; VALUE_SIZE];
            value[..8].copy_from_slice(&header.generation.to_be_bytes());
            entries.push((range_index, value));
            entries.len() - 1
        };
        let value = &mut entries[position].1;
        let existing_generation = read_u64_from(value, 0);
        if existing_generation != header.generation {
            for long_index in 0..LONGS_PER_ENTRY {
                let commit = read_bitset_long(value, BITSET_COMMIT, long_index);
                write_bitset_long(value, BITSET_REUSE, long_index, commit);
                write_bitset_long(value, BITSET_RESERVED, long_index, 0);
            }
            value[..8].copy_from_slice(&header.generation.to_be_bytes());
        }
        let long_index = offset_in_range / u64::BITS as usize;
        let bit_index = offset_in_range % u64::BITS as usize;
        let mask = 1_u64 << bit_index;
        let commit = read_bitset_long(value, BITSET_COMMIT, long_index);
        if commit & mask != 0 {
            return Err(invalid(
                path,
                root_offset,
                format!("ID {id} is already unused"),
            ));
        }
        write_bitset_long(value, BITSET_COMMIT, long_index, commit | mask);
        let reuse = read_bitset_long(value, BITSET_REUSE, long_index);
        write_bitset_long(value, BITSET_REUSE, long_index, reuse | mask);
        let reserved = read_bitset_long(value, BITSET_RESERVED, long_index);
        write_bitset_long(value, BITSET_RESERVED, long_index, reserved & !mask);
    }

    entries.sort_unstable_by_key(|(key, _)| *key as i64);
    if entries.len() > MAX_KEY_COUNT {
        return Err(invalid(
            path,
            root_offset,
            "ID range leaf has no capacity for a new key",
        ));
    }
    root[6..10].copy_from_slice(&(entries.len() as u32).to_be_bytes());
    root[BASE_HEADER_SIZE..VALUE_AREA_OFFSET].fill(0);
    root[VALUE_AREA_OFFSET..VALUE_AREA_OFFSET + MAX_KEY_COUNT * VALUE_SIZE].fill(0);
    for (position, (key, value)) in entries.into_iter().enumerate() {
        let key_offset = BASE_HEADER_SIZE + position * KEY_SIZE;
        root[key_offset..key_offset + KEY_SIZE].copy_from_slice(&key.to_be_bytes());
        let value_offset = VALUE_AREA_OFFSET + position * VALUE_SIZE;
        root[value_offset..value_offset + VALUE_SIZE].copy_from_slice(&value);
    }

    let num_unused_ids = header
        .num_unused_ids
        .checked_add(ids.len() as u64)
        .ok_or_else(|| invalid(path, 0, "unused ID count overflow"))?;
    Ok(IdFreeUpdate {
        root_page_offset: root_offset as u64,
        root_page: root,
        header_patches: [1_u64, 2_u64].map(|page_id| {
            (
                (state_header_offset(PAGE_SIZE, page_id) + 28) as u64,
                num_unused_ids.to_be_bytes().to_vec(),
            )
        }),
    })
}

pub(super) fn prepare_take_free_ids(path: &Path, count: usize) -> Result<Option<IdReuseUpdate>> {
    if count == 0 {
        return Err(invalid(path, 0, "ID reuse count must be greater than zero"));
    }
    let bytes = fs::read(path).map_err(|source| Neo4jStoreError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    validate_range_metadata(path, &bytes)?;
    let state_a = read_state(path, &bytes, PAGE_SIZE, 1)?;
    let state_b = read_state(path, &bytes, PAGE_SIZE, 2)?;
    let selected = select_newest(path, state_a, state_b)?;
    let header = read_embedded_header(path, &bytes, PAGE_SIZE, selected.page_id)?;
    if header.ids_per_entry != EXPECTED_IDS_PER_ENTRY {
        return Err(invalid(path, 0, "unsupported ID range size"));
    }
    if header.num_unused_ids == 0 {
        return Ok(None);
    }

    let root_offset = usize::try_from(selected.root_id)
        .ok()
        .and_then(|id| id.checked_mul(PAGE_SIZE))
        .ok_or_else(|| invalid(path, 0, "ID range root page offset overflow"))?;
    let mut root = bytes
        .get(root_offset..root_offset + PAGE_SIZE)
        .ok_or_else(|| invalid(path, root_offset, "ID range root page is truncated"))?
        .to_vec();
    validate_range_root(path, root_offset, &root, selected.root_generation)?;
    let key_count = read_u32_from(&root, 6) as usize;
    let mut ids = Vec::with_capacity(count);

    for position in 0..key_count {
        let key_offset = BASE_HEADER_SIZE + position * KEY_SIZE;
        let range_index = read_u64_from(&root, key_offset);
        let value_offset = VALUE_AREA_OFFSET + position * VALUE_SIZE;
        let value = &mut root[value_offset..value_offset + VALUE_SIZE];
        if read_u64_from(value, 0) != header.generation {
            for long_index in 0..LONGS_PER_ENTRY {
                let commit = read_bitset_long(value, BITSET_COMMIT, long_index);
                write_bitset_long(value, BITSET_REUSE, long_index, commit);
                write_bitset_long(value, BITSET_RESERVED, long_index, 0);
            }
            value[..8].copy_from_slice(&header.generation.to_be_bytes());
        }
        for long_index in 0..LONGS_PER_ENTRY {
            let mut commit = read_bitset_long(value, BITSET_COMMIT, long_index);
            let mut reuse = read_bitset_long(value, BITSET_REUSE, long_index);
            let mut reserved = read_bitset_long(value, BITSET_RESERVED, long_index);
            let mut available = commit & reuse & !reserved;
            while available != 0 && ids.len() < count {
                let bit_index = available.trailing_zeros() as usize;
                let offset_in_range = long_index * u64::BITS as usize + bit_index;
                let id = range_index
                    .checked_mul(EXPECTED_IDS_PER_ENTRY as u64)
                    .and_then(|base| base.checked_add(offset_in_range as u64))
                    .ok_or_else(|| invalid(path, root_offset, "reused ID overflow"))?;
                let mask = 1_u64 << bit_index;
                available &= !mask;
                if id >= header.high_id {
                    continue;
                }
                ids.push(id);
                commit &= !mask;
                reuse &= !mask;
                reserved &= !mask;
            }
            write_bitset_long(value, BITSET_COMMIT, long_index, commit);
            write_bitset_long(value, BITSET_REUSE, long_index, reuse);
            write_bitset_long(value, BITSET_RESERVED, long_index, reserved);
            if ids.len() == count {
                break;
            }
        }
        if ids.len() == count {
            break;
        }
    }
    if ids.is_empty() {
        return Ok(None);
    }
    let num_unused_ids = header
        .num_unused_ids
        .checked_sub(ids.len() as u64)
        .ok_or_else(|| invalid(path, 0, "unused ID count underflow"))?;
    Ok(Some(IdReuseUpdate {
        ids,
        root_page_offset: root_offset as u64,
        root_page: root,
        header_patches: [1_u64, 2_u64].map(|page_id| {
            (
                (state_header_offset(PAGE_SIZE, page_id) + 28) as u64,
                num_unused_ids.to_be_bytes().to_vec(),
            )
        }),
    }))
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
        root_id: u64::from_be_bytes(first[8..16].try_into().expect("fixed field")),
        root_generation: u64::from_be_bytes(first[16..24].try_into().expect("fixed field")),
        clean: first[56] == 1,
        valid: first == second && !empty,
    })
}

fn validate_range_metadata(path: &Path, bytes: &[u8]) -> Result<()> {
    if read_u32(path, bytes, 4)? as usize != PAGE_SIZE {
        return Err(invalid(
            path,
            4,
            "ID range tree does not use 8192-byte pages",
        ));
    }
    let identifier = bytes
        .get(8..16)
        .ok_or_else(|| invalid(path, 8, "truncated ID range layout identifier"))?;
    if identifier != ID_RANGE_LAYOUT_IDENTIFIER.to_be_bytes() {
        return Err(invalid(
            path,
            8,
            "unexpected ID range tree layout identifier",
        ));
    }
    Ok(())
}

fn validate_range_root(
    path: &Path,
    root_offset: usize,
    root: &[u8],
    root_generation: u64,
) -> Result<()> {
    if root[0] != TREE_NODE || root[1] & 0x0f != LEAF_NODE || (root[1] >> 4) & 0x0f != DATA_LAYER {
        return Err(invalid(
            path,
            root_offset,
            "ID range tree root is not a single data leaf",
        ));
    }
    if read_u32_from(root, 2) as u64 != root_generation {
        return Err(invalid(
            path,
            root_offset + 2,
            "ID range root generation does not match state",
        ));
    }
    if read_u32_from(root, 6) as usize > MAX_KEY_COUNT {
        return Err(invalid(
            path,
            root_offset + 6,
            "ID range leaf key count exceeds capacity",
        ));
    }
    Ok(())
}

fn bitset_offset(bitset: usize, long_index: usize) -> usize {
    8 + (bitset * LONGS_PER_ENTRY + long_index) * 8
}

fn read_bitset_long(value: &[u8], bitset: usize, long_index: usize) -> u64 {
    read_u64_from(value, bitset_offset(bitset, long_index))
}

fn write_bitset_long(value: &mut [u8], bitset: usize, long_index: usize, bits: u64) {
    let offset = bitset_offset(bitset, long_index);
    value[offset..offset + 8].copy_from_slice(&bits.to_be_bytes());
}

fn read_u32_from(bytes: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes(
        bytes[offset..offset + 4]
            .try_into()
            .expect("validated field"),
    )
}

fn read_u64_from(bytes: &[u8], offset: usize) -> u64 {
    u64::from_be_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("validated field"),
    )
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

    fn id_range_file(entries: &[(u64, [u8; VALUE_SIZE])]) -> Vec<u8> {
        let mut bytes = vec![0_u8; PAGE_SIZE * 4];
        bytes[4..8].copy_from_slice(&(PAGE_SIZE as u32).to_be_bytes());
        bytes[8..16].copy_from_slice(&ID_RANGE_LAYOUT_IDENTIFIER.to_be_bytes());
        write_state(&mut bytes, PAGE_SIZE, 1, 5);
        write_state(&mut bytes, PAGE_SIZE, 2, 4);
        for page_id in [1, 2] {
            let offset = PAGE_SIZE * page_id;
            for copy in [0, STATE_FIELDS_SIZE] {
                bytes[offset + copy + 16..offset + copy + 24].copy_from_slice(&3_u64.to_be_bytes());
            }
        }
        let root = &mut bytes[3 * PAGE_SIZE..4 * PAGE_SIZE];
        root[0] = TREE_NODE;
        root[1] = LEAF_NODE;
        root[2..6].copy_from_slice(&3_u32.to_be_bytes());
        root[6..10].copy_from_slice(&(entries.len() as u32).to_be_bytes());
        for (position, (key, value)) in entries.iter().enumerate() {
            let key_offset = BASE_HEADER_SIZE + position * KEY_SIZE;
            root[key_offset..key_offset + KEY_SIZE].copy_from_slice(&key.to_be_bytes());
            let value_offset = VALUE_AREA_OFFSET + position * VALUE_SIZE;
            root[value_offset..value_offset + VALUE_SIZE].copy_from_slice(value);
        }
        bytes
    }

    fn set_num_unused_ids(bytes: &mut [u8], count: u64) {
        for page_id in [1, 2] {
            let offset = state_header_offset(PAGE_SIZE, page_id) + 28;
            bytes[offset..offset + 8].copy_from_slice(&count.to_be_bytes());
        }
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
    fn inserts_deleted_and_free_bits_in_the_correct_range_slot() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        fs::write(&path, id_range_file(&[])).unwrap();

        let update = prepare_mark_deleted_and_free(&path, &[70]).unwrap();
        assert_eq!(update.root_page_offset, (3 * PAGE_SIZE) as u64);
        assert_eq!(read_u32_from(&update.root_page, 6), 1);
        assert_eq!(read_u64_from(&update.root_page, BASE_HEADER_SIZE), 0);
        let value = &update.root_page[VALUE_AREA_OFFSET..VALUE_AREA_OFFSET + VALUE_SIZE];
        assert_eq!(read_u64_from(value, 0), 2);
        assert_eq!(read_bitset_long(value, BITSET_COMMIT, 0), 0);
        assert_eq!(read_bitset_long(value, BITSET_COMMIT, 1), 1 << 6);
        assert_eq!(read_bitset_long(value, BITSET_REUSE, 1), 1 << 6);
        assert_eq!(read_bitset_long(value, BITSET_RESERVED, 1), 0);
        assert_eq!(update.header_patches[0].1, 1_u64.to_be_bytes());
        assert_eq!(update.header_patches[1].1, 1_u64.to_be_bytes());
    }

    #[test]
    fn normalizes_an_old_range_and_rejects_freeing_an_unused_id() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        let mut value = [0_u8; VALUE_SIZE];
        value[..8].copy_from_slice(&1_u64.to_be_bytes());
        write_bitset_long(&mut value, BITSET_COMMIT, 0, 1 << 5);
        write_bitset_long(&mut value, BITSET_RESERVED, 0, 1 << 5);
        fs::write(&path, id_range_file(&[(0, value)])).unwrap();

        let update = prepare_mark_deleted_and_free(&path, &[6]).unwrap();
        let value = &update.root_page[VALUE_AREA_OFFSET..VALUE_AREA_OFFSET + VALUE_SIZE];
        assert_eq!(read_u64_from(value, 0), 2);
        assert_eq!(
            read_bitset_long(value, BITSET_COMMIT, 0),
            (1 << 5) | (1 << 6)
        );
        assert_eq!(
            read_bitset_long(value, BITSET_REUSE, 0),
            (1 << 5) | (1 << 6)
        );
        assert_eq!(read_bitset_long(value, BITSET_RESERVED, 0), 0);

        fs::write(&path, id_range_file(&[(0, value.try_into().unwrap())])).unwrap();
        assert!(prepare_mark_deleted_and_free(&path, &[6])
            .unwrap_err()
            .to_string()
            .contains("already unused"));
    }

    #[test]
    fn rejects_duplicate_and_out_of_range_ids() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        fs::write(&path, id_range_file(&[])).unwrap();

        assert!(prepare_mark_deleted_and_free(&path, &[4, 4])
            .unwrap_err()
            .to_string()
            .contains("duplicate"));
        assert!(prepare_mark_deleted_and_free(&path, &[133])
            .unwrap_err()
            .to_string()
            .contains("high ID"));
    }

    #[test]
    fn takes_reusable_ids_and_clears_their_range_bits() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        let mut value = [0_u8; VALUE_SIZE];
        value[..8].copy_from_slice(&2_u64.to_be_bytes());
        write_bitset_long(&mut value, BITSET_COMMIT, 0, (1 << 5) | (1 << 6));
        write_bitset_long(&mut value, BITSET_REUSE, 0, (1 << 5) | (1 << 6));
        write_bitset_long(&mut value, BITSET_RESERVED, 0, 1 << 6);
        write_bitset_long(&mut value, BITSET_COMMIT, 1, 1 << 6);
        write_bitset_long(&mut value, BITSET_REUSE, 1, 1 << 6);
        let mut bytes = id_range_file(&[(0, value)]);
        set_num_unused_ids(&mut bytes, 3);
        fs::write(&path, bytes).unwrap();

        let update = prepare_take_free_ids(&path, 2).unwrap().unwrap();
        assert_eq!(update.ids, [5, 70]);
        let value = &update.root_page[VALUE_AREA_OFFSET..VALUE_AREA_OFFSET + VALUE_SIZE];
        assert_eq!(read_bitset_long(value, BITSET_COMMIT, 0), 1 << 6);
        assert_eq!(read_bitset_long(value, BITSET_REUSE, 0), 1 << 6);
        assert_eq!(read_bitset_long(value, BITSET_RESERVED, 0), 1 << 6);
        assert_eq!(read_bitset_long(value, BITSET_COMMIT, 1), 0);
        assert_eq!(read_bitset_long(value, BITSET_REUSE, 1), 0);
        assert_eq!(update.header_patches[0].1, 1_u64.to_be_bytes());
        assert_eq!(update.header_patches[1].1, 1_u64.to_be_bytes());
    }

    #[test]
    fn normalizes_an_old_range_before_reusing_an_id() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("records.db.id");
        let mut value = [0_u8; VALUE_SIZE];
        value[..8].copy_from_slice(&1_u64.to_be_bytes());
        write_bitset_long(&mut value, BITSET_COMMIT, 0, 1 << 9);
        write_bitset_long(&mut value, BITSET_RESERVED, 0, 1 << 9);
        let mut bytes = id_range_file(&[(0, value)]);
        set_num_unused_ids(&mut bytes, 1);
        fs::write(&path, bytes).unwrap();

        let update = prepare_take_free_ids(&path, 1).unwrap().unwrap();
        assert_eq!(update.ids, [9]);
        let value = &update.root_page[VALUE_AREA_OFFSET..VALUE_AREA_OFFSET + VALUE_SIZE];
        assert_eq!(read_u64_from(value, 0), 2);
        assert_eq!(read_bitset_long(value, BITSET_COMMIT, 0), 0);
        assert_eq!(read_bitset_long(value, BITSET_REUSE, 0), 0);
        assert_eq!(read_bitset_long(value, BITSET_RESERVED, 0), 0);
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
