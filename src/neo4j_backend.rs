use crate::error::{Error, Result};
use crate::neo4j_storage::{Neo4jStorage, Neo4jWritableStorage};
use crate::storage_interface::{StorageInterface, TransactionalStorage, WritableStorage};

#[derive(Debug)]
pub(crate) enum Neo4jBackend {
    ReadOnly(Box<Neo4jStorage>),
    Writable(Box<Neo4jWritableStorage>),
}

impl Neo4jBackend {
    pub(crate) fn read(&self) -> &dyn StorageInterface {
        match self {
            Self::ReadOnly(storage) => storage.as_ref(),
            Self::Writable(storage) => storage.as_ref(),
        }
    }

    pub(crate) fn write(&mut self) -> Result<&mut dyn WritableStorage> {
        match self {
            Self::ReadOnly(_) => Err(Error::UnsupportedWriteQuery(
                "Neo4j storage is read-only".to_owned(),
            )),
            Self::Writable(storage) => Ok(storage.as_mut()),
        }
    }

    pub(crate) fn is_writable(&self) -> bool {
        matches!(self, Self::Writable(_))
    }

    pub(crate) fn begin_transaction(&mut self) -> Result<()> {
        if let Self::Writable(storage) = self {
            storage.begin_transaction()?;
        }
        Ok(())
    }

    pub(crate) fn commit_transaction(&mut self) -> Result<()> {
        if let Self::Writable(storage) = self {
            storage.commit_transaction()?;
        }
        Ok(())
    }

    pub(crate) fn rollback_transaction(&mut self) -> Result<()> {
        if let Self::Writable(storage) = self {
            storage.rollback_transaction()?;
        }
        Ok(())
    }

    pub(crate) fn mark_transaction_failed(&mut self) {
        if let Self::Writable(storage) = self {
            storage.mark_transaction_failed();
        }
    }
}
