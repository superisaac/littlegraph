//! Neo4j-compatible Model Context Protocol server for littlegraph.
//!
//! The server exposes a stateless Streamable HTTP endpoint at `/mcp` and the
//! `get-schema`, `read-cypher`, and `write-cypher` tools.

mod database;
mod error;
mod handler;
mod server;
mod value;

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};
use subtle::{Choice, ConstantTimeEq};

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

/// Fixed MCP credentials loaded from an authentication file.
#[derive(Clone, PartialEq, Eq)]
pub struct McpAuth(std::sync::Arc<McpAuthData>);

#[derive(PartialEq, Eq)]
struct McpAuthData {
    credentials: Vec<McpCredential>,
}

#[derive(PartialEq, Eq)]
struct McpCredential {
    read_only: bool,
    username_digest: [u8; 32],
    password_digest: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct AuthContext {
    pub(crate) read_only: bool,
}

impl McpAuth {
    /// Load newline-delimited `<rw|ro>:<user>:<password>` credentials from a UTF-8 file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path).map_err(|error| {
            McpServerError::InvalidConfiguration(format!(
                "failed to read MCP auth file {}: {error}",
                path.display()
            ))
        })?;
        Self::from_lines(
            contents
                .lines()
                .enumerate()
                .map(|(index, line)| (index + 1, line)),
        )
    }

    fn from_lines<'a>(lines: impl IntoIterator<Item = (usize, &'a str)>) -> Result<Self> {
        let mut credentials = Vec::new();
        let mut usernames = HashSet::new();
        for (line_number, line) in lines {
            let mut fields = line.splitn(3, ':');
            let access = fields.next().expect("split returns at least one field");
            let Some(username) = fields.next() else {
                return Err(invalid_auth_file_line(
                    line_number,
                    "must use the format <rw|ro>:<user>:<password>",
                ));
            };
            let Some(password) = fields.next() else {
                return Err(invalid_auth_file_line(
                    line_number,
                    "must use the format <rw|ro>:<user>:<password>",
                ));
            };
            let read_only = match access {
                "rw" => false,
                "ro" => true,
                _ => {
                    return Err(invalid_auth_file_line(
                        line_number,
                        "access must be `rw` or `ro`",
                    ));
                }
            };
            if password.is_empty() {
                return Err(invalid_auth_file_line(
                    line_number,
                    "password must not be empty",
                ));
            }
            let username_digest: [u8; 32] = Sha256::digest(username.as_bytes()).into();
            if !usernames.insert(username_digest) {
                return Err(invalid_auth_file_line(
                    line_number,
                    "username is duplicated",
                ));
            }
            credentials.push(McpCredential {
                read_only,
                username_digest,
                password_digest: Sha256::digest(password.as_bytes()).into(),
            });
        }
        if credentials.is_empty() {
            return Err(McpServerError::InvalidConfiguration(
                "MCP auth file must contain at least one credential".into(),
            ));
        }
        Ok(Self(std::sync::Arc::new(McpAuthData { credentials })))
    }

    pub(crate) fn authenticate(&self, username: &str, password: &str) -> Option<AuthContext> {
        let username_digest: [u8; 32] = Sha256::digest(username.as_bytes()).into();
        let password_digest: [u8; 32] = Sha256::digest(password.as_bytes()).into();
        let mut read_only_match = Choice::from(0);
        let mut read_write_match = Choice::from(0);
        for credential in &self.0.credentials {
            let matched = credential.username_digest.ct_eq(&username_digest)
                & credential.password_digest.ct_eq(&password_digest);
            if credential.read_only {
                read_only_match |= matched;
            } else {
                read_write_match |= matched;
            }
        }
        if bool::from(read_only_match) {
            Some(AuthContext { read_only: true })
        } else if bool::from(read_write_match) {
            Some(AuthContext { read_only: false })
        } else {
            None
        }
    }
}

fn invalid_auth_file_line(line_number: usize, reason: &str) -> McpServerError {
    McpServerError::InvalidConfiguration(format!("MCP auth file line {line_number} {reason}"))
}

impl fmt::Debug for McpAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("McpAuth([REDACTED])")
    }
}

/// Configuration for one MCP server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerConfig {
    pub listen_addr: SocketAddr,
    /// Additional hostnames or authorities accepted by MCP Host validation.
    pub allowed_hosts: Vec<String>,
    pub database_path: PathBuf,
    pub auth: Option<McpAuth>,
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
        self.limits.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auth_file_supports_empty_user_password_colons_and_permissions() {
        let auth = McpAuth::from_lines([(1, "rw:alice:secret:part"), (2, "ro::token")]).unwrap();
        assert_eq!(
            auth.authenticate("alice", "secret:part"),
            Some(AuthContext { read_only: false })
        );
        assert_eq!(
            auth.authenticate("", "token"),
            Some(AuthContext { read_only: true })
        );
        assert_eq!(auth.authenticate("alice", "wrong"), None);
        assert_eq!(format!("{auth:?}"), "McpAuth([REDACTED])");
    }

    #[test]
    fn auth_file_rejects_invalid_lines_and_duplicate_users() {
        assert!(McpAuth::from_lines([]).is_err());
        assert!(McpAuth::from_lines([(1, "rw:alice:")]).is_err());
        assert!(McpAuth::from_lines([(1, "admin:alice:secret")]).is_err());
        assert!(McpAuth::from_lines([(1, "rw:alice:a"), (2, "ro:alice:b")]).is_err());
    }
}
