use crate::error::{Error, Result};
use crate::neo4j_storage::{Neo4jStorage, Neo4jWritableStorage};
use crate::storage::Storage;
use crate::storage_interface::{StorageInterface, WritableStorage};

#[derive(Debug)]
pub(crate) enum StorageBackend {
    Memory(Storage),
    Neo4j(Neo4jStorage),
    Neo4jWritable(Box<Neo4jWritableStorage>),
}

impl Default for StorageBackend {
    fn default() -> Self {
        Self::Memory(Storage::default())
    }
}

impl StorageBackend {
    pub(crate) fn read(&self) -> &dyn StorageInterface {
        match self {
            Self::Memory(storage) => storage,
            Self::Neo4j(storage) => storage,
            Self::Neo4jWritable(storage) => storage.as_ref(),
        }
    }

    pub(crate) fn write(&mut self) -> Result<&mut dyn WritableStorage> {
        match self {
            Self::Memory(storage) => Ok(storage),
            Self::Neo4j(_) => Err(Error::UnsupportedWriteQuery(
                "Neo4j storage is read-only".to_owned(),
            )),
            Self::Neo4jWritable(storage) => Ok(storage.as_mut()),
        }
    }

    pub(crate) fn is_writable(&self) -> bool {
        matches!(self, Self::Memory(_) | Self::Neo4jWritable(_))
    }
}
