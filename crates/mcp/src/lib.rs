//! Neo4j-compatible Model Context Protocol server for littlegraph.
//!
//! The server exposes a stateless Streamable HTTP endpoint at `/mcp` and the
//! `get-schema`, `read-cypher`, and `write-cypher` tools.

mod database;
mod error;
mod handler;
mod server;
mod value;

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

pub use error::{McpServerError, Result};
pub use server::McpServer;
pub use tokio_util::sync::CancellationToken;

/// Resource limits applied by the MCP server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpLimits {
    pub max_concurrent_requests: usize,
    pub max_request_bytes: usize,
    pub max_argument_depth: usize,
    pub max_argument_items: usize,
    pub max_result_rows: usize,
    pub max_result_bytes: usize,
    pub transaction_timeout: Duration,
    pub max_transaction_workspace_bytes: usize,
    pub max_transaction_records: usize,
    pub max_transaction_journal_bytes: u64,
    pub max_query_memory_bytes: usize,
    pub tls_handshake_timeout: Duration,
    pub shutdown_grace_period: Duration,
}

impl Default for McpLimits {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 64,
            max_request_bytes: 4 * 1024 * 1024,
            max_argument_depth: 64,
            max_argument_items: 100_000,
            max_result_rows: 100_000,
            max_result_bytes: 64 * 1024 * 1024,
            transaction_timeout: Duration::from_secs(30),
            max_transaction_workspace_bytes: 64 * 1024 * 1024,
            max_transaction_records: 1_000_000,
            max_transaction_journal_bytes: 256 * 1024 * 1024,
            max_query_memory_bytes: 64 * 1024 * 1024,
            tls_handshake_timeout: Duration::from_secs(5),
            shutdown_grace_period: Duration::from_secs(5),
        }
    }
}

impl McpLimits {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.max_concurrent_requests == 0
            || self.max_request_bytes == 0
            || self.max_argument_depth == 0
            || self.max_argument_items == 0
            || self.max_result_rows == 0
            || self.max_result_bytes == 0
            || self.transaction_timeout.is_zero()
            || self.max_transaction_workspace_bytes == 0
            || self.max_transaction_records == 0
            || self.max_transaction_journal_bytes == 0
            || self.max_query_memory_bytes == 0
            || self.tls_handshake_timeout.is_zero()
            || self.shutdown_grace_period.is_zero()
        {
            return Err(McpServerError::InvalidConfiguration(
                "MCP resource limits must be positive".into(),
            ));
        }
        Ok(())
    }
}

/// PEM files used by a TLS-enabled MCP listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpTlsConfig {
    pub certificate_file: PathBuf,
    pub ca_file: Option<PathBuf>,
}

/// A bearer credential whose debug representation never exposes the secret.
#[derive(Clone, PartialEq, Eq)]
pub struct McpBearerToken(String);

impl McpBearerToken {
    pub fn new(token: impl Into<String>) -> Result<Self> {
        let token = Self(token.into());
        token.validate()?;
        Ok(token)
    }

    /// Construct a redacted token before server configuration validation.
    pub fn from_cli_argument(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    pub(crate) fn expose(&self) -> &str {
        &self.0
    }

    fn validate(&self) -> Result<()> {
        if self.0.is_empty() || self.0.bytes().any(|byte| byte.is_ascii_whitespace()) {
            return Err(McpServerError::InvalidConfiguration(
                "MCP bearer token must be non-empty and contain no whitespace".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for McpBearerToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("McpBearerToken([REDACTED])")
    }
}

/// Configuration for one MCP server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerConfig {
    pub listen_addr: SocketAddr,
    /// Additional hostnames or authorities accepted by MCP Host validation.
    pub allowed_hosts: Vec<String>,
    pub database_path: PathBuf,
    pub bearer_token: Option<McpBearerToken>,
    pub tls: Option<McpTlsConfig>,
    pub limits: McpLimits,
}

impl McpServerConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.database_path.as_os_str().is_empty() {
            return Err(McpServerError::InvalidConfiguration(
                "database_path must not be empty".into(),
            ));
        }
        if self.allowed_hosts.iter().any(|host| host.trim().is_empty()) {
            return Err(McpServerError::InvalidConfiguration(
                "MCP allowed hosts must not contain empty entries".into(),
            ));
        }
        if let Some(tls) = &self.tls {
            if tls.certificate_file.as_os_str().is_empty() {
                return Err(McpServerError::InvalidConfiguration(
                    "TLS certificate file must not be empty".into(),
                ));
            }
            if tls
                .ca_file
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
            {
                return Err(McpServerError::InvalidConfiguration(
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
    fn bearer_token_debug_is_redacted() {
        let token = McpBearerToken::new("secret-token").unwrap();
        assert_eq!(format!("{token:?}"), "McpBearerToken([REDACTED])");
        assert!(!format!("{token:?}").contains("secret-token"));
    }

    #[test]
    fn bearer_token_rejects_empty_or_whitespace() {
        assert!(McpBearerToken::new("").is_err());
        assert!(McpBearerToken::new("two tokens").is_err());
    }
}
