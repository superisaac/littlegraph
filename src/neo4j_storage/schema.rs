use std::path::Path;

use crate::error::{Neo4jStoreError, Result};

use super::page::{PageLayout, RecordReader};
use super::Neo4jStoreFormat;

const SCHEMA_STORE: &str = "neostore.schemastore.db";
const SCHEMA_RECORD_SIZE: usize = 8;
const IN_USE: u8 = 0x01;

pub(super) fn validate_writable(database_directory: &Path, format: Neo4jStoreFormat) -> Result<()> {
    let path = database_directory.join(SCHEMA_STORE);
    let layout = PageLayout::new(&path, format, SCHEMA_RECORD_SIZE)?;
    let mut reader = RecordReader::open(&path, "schema", layout)?;

    for record_id in 0..reader.record_count() {
        let bytes = reader.read(record_id)?;
        if bytes[0] & IN_USE != 0 {
            return Err(Neo4jStoreError::UnsupportedWritableStore {
                path,
                message: format!(
                    "schema record {record_id} is in use; indexes and constraints are not maintained"
                ),
            }
            .into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn accepts_a_schema_store_without_active_rules() {
        for format in [
            Neo4jStoreFormat::StandardV5_0,
            Neo4jStoreFormat::AlignedV5_0,
        ] {
            let directory = tempfile::tempdir().unwrap();
            fs::write(
                directory.path().join(SCHEMA_STORE),
                [[0_u8; SCHEMA_RECORD_SIZE]; 3].concat(),
            )
            .unwrap();

            validate_writable(directory.path(), format).unwrap();
        }
    }

    #[test]
    fn rejects_any_active_schema_rule() {
        let directory = tempfile::tempdir().unwrap();
        let mut records = [[0_u8; SCHEMA_RECORD_SIZE]; 3];
        records[2][0] = IN_USE;
        fs::write(directory.path().join(SCHEMA_STORE), records.concat()).unwrap();

        let error = validate_writable(directory.path(), Neo4jStoreFormat::StandardV5_0)
            .expect_err("active schema must prevent writable access");
        assert!(matches!(
            error,
            crate::Error::Neo4jStore(Neo4jStoreError::UnsupportedWritableStore {
                message,
                ..
            }) if message.contains("schema record 2")
        ));
    }
}
