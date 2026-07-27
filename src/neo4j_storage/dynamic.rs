use std::collections::BTreeSet;
use std::fs::File;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::error::{Neo4jStoreError, Result};

use super::page::{PageLayout, RecordReader, PAGE_SIZE};
use super::Neo4jStoreFormat;

pub(super) const HEADER_SIZE: usize = 8;
pub(super) const NO_NEXT_BLOCK: u32 = u32::MAX;

pub(super) struct DynamicStore {
    reader: RecordReader,
    record_type: String,
    payload_size: usize,
}

impl DynamicStore {
    pub(super) fn open(
        path: &Path,
        format: Neo4jStoreFormat,
        record_type: impl Into<String>,
    ) -> Result<Self> {
        let record_size = read_record_size(path)?;
        let layout = PageLayout::new(path, format, record_size)?;
        let record_type = record_type.into();
        Ok(Self {
            reader: RecordReader::open(path, record_type.clone(), layout)?,
            record_type,
            payload_size: record_size - HEADER_SIZE,
        })
    }

    pub(super) fn read_chain(&mut self, first_id: u64, context: &str) -> Result<Vec<u8>> {
        let mut id = first_id;
        let mut first = true;
        let mut seen = BTreeSet::new();
        let mut value = Vec::new();

        loop {
            if !seen.insert(id) {
                return Err(self.invalid(
                    id,
                    context,
                    format!("dynamic chain cycle at record {id}"),
                ));
            }
            if id >= self.reader.record_count() {
                return Err(self.invalid(
                    id,
                    context,
                    format!(
                        "dynamic chain points outside store containing {} records",
                        self.reader.record_count()
                    ),
                ));
            }
            let bytes = self.reader.read(id)?;
            let header = bytes[0];
            if header & 0x10 == 0 {
                return Err(self.invalid(id, context, "dynamic record is not in use"));
            }
            let is_start = header & 0x80 == 0;
            if is_start != first {
                let expected = if first { "start" } else { "linked" };
                return Err(self.invalid(
                    id,
                    context,
                    format!("expected a {expected} dynamic record"),
                ));
            }

            let length = read_u24(&bytes[1..4]) as usize;
            if length > self.payload_size {
                return Err(self.invalid(
                    id,
                    context,
                    format!(
                        "payload length {length} exceeds dynamic record capacity {}",
                        self.payload_size
                    ),
                ));
            }
            let low_next = read_u32(&bytes[4..8]);
            let high_next = (header & 0x0f) as u64;
            let next = if high_next == 0 && low_next == NO_NEXT_BLOCK {
                None
            } else {
                Some((high_next << 32) | low_next as u64)
            };
            if next.is_some() && length != self.payload_size {
                return Err(self.invalid(
                    id,
                    context,
                    format!(
                        "non-terminal dynamic record uses {length} of {} payload bytes",
                        self.payload_size
                    ),
                ));
            }
            value.extend_from_slice(&bytes[HEADER_SIZE..HEADER_SIZE + length]);

            match next {
                Some(next_id) => {
                    id = next_id;
                    first = false;
                }
                None => return Ok(value),
            }
        }
    }

    pub(super) fn invalid(
        &self,
        record_id: u64,
        context: &str,
        message: impl Into<String>,
    ) -> crate::Error {
        let offset = self.reader.offset(record_id).unwrap_or(u64::MAX);
        Neo4jStoreError::InvalidRecord {
            path: PathBuf::from(self.reader.path()),
            record_type: self.record_type.clone(),
            record_id,
            offset,
            context: context.to_owned(),
            message: message.into(),
        }
        .into()
    }
}

fn read_record_size(path: &Path) -> Result<usize> {
    let mut file = File::open(path).map_err(|source| Neo4jStoreError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    let mut bytes = [0_u8; 4];
    file.read_exact(&mut bytes)
        .map_err(|source| Neo4jStoreError::Read {
            path: path.to_path_buf(),
            source,
        })?;
    let record_size = u32::from_be_bytes(bytes) as usize;
    if !(HEADER_SIZE + 1..=PAGE_SIZE).contains(&record_size) {
        return Err(Neo4jStoreError::InvalidPageLayout {
            path: path.to_path_buf(),
            message: format!(
                "dynamic record size {record_size} must be between {} and {PAGE_SIZE}",
                HEADER_SIZE + 1
            ),
        }
        .into());
    }
    Ok(record_size)
}

fn read_u24(bytes: &[u8]) -> u32 {
    (bytes[0] as u32) << 16 | (bytes[1] as u32) << 8 | bytes[2] as u32
}

pub(super) fn read_u32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes(bytes.try_into().expect("caller provides four bytes"))
}
