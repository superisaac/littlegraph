//! Bolt protocol support for littlegraph.
//!
//! The crate currently provides the bounded Bolt 5.4 wire codecs. Server
//! lifecycle and query execution are added in later implementation phases.

#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod chunk;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod connection;
mod error;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod handshake;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod message;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod packstream;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod state;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub use error::{BoltError, Result};

/// Resource and timeout limits applied to each Bolt connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoltLimits {
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub max_message_bytes: usize,
    pub max_chunks_per_message: usize,
    pub outbound_chunk_bytes: usize,
    pub max_nesting_depth: usize,
    pub max_collection_items: usize,
    pub max_string_bytes: usize,
}

impl Default for BoltLimits {
    fn default() -> Self {
        Self {
            max_connections: 64,
            handshake_timeout: Duration::from_secs(5),
            max_message_bytes: 8 * 1024 * 1024,
            max_chunks_per_message: 4096,
            outbound_chunk_bytes: u16::MAX as usize,
            max_nesting_depth: 64,
            max_collection_items: 1_000_000,
            max_string_bytes: 4 * 1024 * 1024,
        }
    }
}

impl BoltLimits {
    pub fn validate(&self) -> Result<()> {
        if self.max_connections == 0 {
            return Err(BoltError::InvalidConfiguration(
                "max_connections must be positive".into(),
            ));
        }
        if self.handshake_timeout.is_zero() {
            return Err(BoltError::InvalidConfiguration(
                "handshake_timeout must be positive".into(),
            ));
        }
        if self.max_message_bytes == 0 {
            return Err(BoltError::InvalidConfiguration(
                "max_message_bytes must be positive".into(),
            ));
        }
        if self.max_chunks_per_message == 0 {
            return Err(BoltError::InvalidConfiguration(
                "max_chunks_per_message must be positive".into(),
            ));
        }
        if !(1..=u16::MAX as usize).contains(&self.outbound_chunk_bytes) {
            return Err(BoltError::InvalidConfiguration(
                "outbound_chunk_bytes must be between 1 and 65535".into(),
            ));
        }
        if self.max_nesting_depth == 0
            || self.max_collection_items == 0
            || self.max_string_bytes == 0
        {
            return Err(BoltError::InvalidConfiguration(
                "PackStream limits must be positive".into(),
            ));
        }
        Ok(())
    }
}

impl From<&BoltLimits> for packstream::PackstreamLimits {
    fn from(limits: &BoltLimits) -> Self {
        Self {
            max_input_bytes: limits.max_message_bytes,
            max_string_bytes: limits.max_string_bytes,
            max_collection_items: limits.max_collection_items,
            max_nesting_depth: limits.max_nesting_depth,
        }
    }
}

/// Configuration for a Bolt server instance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoltServerConfig {
    pub listen_addr: SocketAddr,
    pub advertised_addr: SocketAddr,
    pub database_path: PathBuf,
    pub limits: BoltLimits,
}

impl BoltServerConfig {
    pub fn validate(&self) -> Result<()> {
        if self.database_path.as_os_str().is_empty() {
            return Err(BoltError::InvalidConfiguration(
                "database_path must not be empty".into(),
            ));
        }
        self.limits.validate()
    }
}
