//! Neo4j Query API v2 support for littlegraph.
//!
//! The server exposes the single littlegraph database as `self` under
//! `/db/self/query/v2`. Query results are materialized by the core engine, so
//! HTTP response limits bound retained rows and encoded bytes rather than
//! providing incremental database execution.

mod database;
mod error;
mod request;
mod response;
mod server;
mod transaction;
mod value;

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub use error::{QueryApiError, Result};
pub use server::QueryApiServer;
pub use tokio_util::sync::CancellationToken;

/// Resource limits applied by the Query API server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryApiLimits {
    pub max_concurrent_requests: usize,
    pub max_request_bytes: usize,
    pub max_result_rows: usize,
    pub max_result_bytes: usize,
    pub max_open_transactions: usize,
    pub transaction_idle_timeout: Duration,
    pub transaction_timeout: Duration,
    pub max_transaction_workspace_bytes: usize,
    pub max_transaction_records: usize,
    pub max_transaction_journal_bytes: u64,
    pub max_query_memory_bytes: usize,
    pub database_command_capacity: usize,
    pub tls_handshake_timeout: Duration,
    pub shutdown_grace_period: Duration,
}

impl Default for QueryApiLimits {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 64,
            max_request_bytes: 8 * 1024 * 1024,
            max_result_rows: 100_000,
            max_result_bytes: 64 * 1024 * 1024,
            max_open_transactions: 64,
            transaction_idle_timeout: Duration::from_secs(60),
            transaction_timeout: Duration::from_secs(30),
            max_transaction_workspace_bytes: 64 * 1024 * 1024,
            max_transaction_records: 1_000_000,
            max_transaction_journal_bytes: 256 * 1024 * 1024,
            max_query_memory_bytes: 64 * 1024 * 1024,
            database_command_capacity: 4,
            tls_handshake_timeout: Duration::from_secs(5),
            shutdown_grace_period: Duration::from_secs(5),
        }
    }
}

impl QueryApiLimits {
    fn validate(&self) -> Result<()> {
        if self.max_concurrent_requests == 0
            || self.max_request_bytes == 0
            || self.max_result_rows == 0
            || self.max_result_bytes == 0
            || self.max_open_transactions == 0
            || self.transaction_idle_timeout.is_zero()
            || self.transaction_timeout.is_zero()
            || self.max_transaction_workspace_bytes == 0
            || self.max_transaction_records == 0
            || self.max_transaction_journal_bytes == 0
            || self.max_query_memory_bytes == 0
            || self.database_command_capacity == 0
            || self.tls_handshake_timeout.is_zero()
            || self.shutdown_grace_period.is_zero()
        {
            return Err(QueryApiError::InvalidConfiguration(
                "Query API resource limits must be positive".into(),
            ));
        }
        Ok(())
    }
}

/// PEM files used by a TLS-enabled Query API listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryApiTlsConfig {
    pub certificate_file: PathBuf,
    pub ca_file: Option<PathBuf>,
}

/// A bearer credential whose debug representation never exposes the secret.
#[derive(Clone, PartialEq, Eq)]
pub struct QueryBearerToken(String);

impl QueryBearerToken {
    pub fn new(token: impl Into<String>) -> Result<Self> {
        let token = Self(token.into());
        token.validate()?;
        Ok(token)
    }

    /// Construct a redacted token before server configuration validation.
    ///
    /// This is intended for command-line parsers which must not echo an
    /// invalid secret in their own diagnostics.
    pub fn from_cli_argument(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    pub(crate) fn expose(&self) -> &str {
        &self.0
    }

    fn validate(&self) -> Result<()> {
        if self.0.is_empty() || self.0.bytes().any(|byte| byte.is_ascii_whitespace()) {
            return Err(QueryApiError::InvalidConfiguration(
                "Query API bearer token must be non-empty and contain no whitespace".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for QueryBearerToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("QueryBearerToken([REDACTED])")
    }
}

/// Configuration for one Query API server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryApiServerConfig {
    pub listen_addr: SocketAddr,
    pub database_path: PathBuf,
    pub bearer_token: Option<QueryBearerToken>,
    pub tls: Option<QueryApiTlsConfig>,
    pub limits: QueryApiLimits,
}

impl QueryApiServerConfig {
    fn validate(&self) -> Result<()> {
        if self.database_path.as_os_str().is_empty() {
            return Err(QueryApiError::InvalidConfiguration(
                "database_path must not be empty".into(),
            ));
        }
        if let Some(tls) = &self.tls {
            if tls.certificate_file.as_os_str().is_empty() {
                return Err(QueryApiError::InvalidConfiguration(
                    "TLS certificate file must not be empty".into(),
                ));
            }
            if tls
                .ca_file
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
            {
                return Err(QueryApiError::InvalidConfiguration(
                    "TLS CA file must not be empty".into(),
                ));
            }
        }
        if let Some(token) = &self.bearer_token {
            token.validate()?;
        }
        self.limits.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_zero_tls_handshake_timeout() {
        let limits = QueryApiLimits {
            tls_handshake_timeout: Duration::ZERO,
            ..QueryApiLimits::default()
        };

        assert!(matches!(
            limits.validate(),
            Err(QueryApiError::InvalidConfiguration(_))
        ));
    }
}
