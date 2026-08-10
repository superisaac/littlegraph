//! Bolt protocol support for littlegraph.
//!
//! The crate provides a bounded Bolt 5.4 server backed by littlegraph.

#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod chunk;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod connection;
#[allow(dead_code)] // Used by the public server once listener lifecycle is connected.
mod database;
mod error;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod handshake;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod message;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod packstream;
mod server;
#[allow(dead_code)] // Used by the public server once the database adapter is connected.
mod state;
#[allow(dead_code)] // Used by the database adapter in the next implementation step.
mod value;

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing {
    use crate::packstream::PackstreamLimits;

    const FUZZ_INPUT_BYTES: usize = 64 * 1024;

    fn limits() -> PackstreamLimits {
        PackstreamLimits {
            max_input_bytes: FUZZ_INPUT_BYTES,
            max_string_bytes: FUZZ_INPUT_BYTES,
            max_byte_array_bytes: FUZZ_INPUT_BYTES,
            max_collection_items: 4096,
            max_nesting_depth: 16,
        }
    }

    pub fn handshake(data: &[u8]) {
        let mut request = [0_u8; 20];
        let length = request.len().min(data.len());
        request[..length].copy_from_slice(&data[..length]);
        let _ = crate::handshake::negotiate_request(&request);

        request[..4].copy_from_slice(&crate::handshake::BOLT_MAGIC_PREAMBLE.to_be_bytes());
        let _ = crate::handshake::negotiate_request(&request);
    }

    pub async fn chunk_frames(data: &[u8]) {
        let mut input = data;
        while !input.is_empty() {
            if crate::chunk::read_frame(&mut input, FUZZ_INPUT_BYTES, 4096)
                .await
                .is_err()
            {
                break;
            }
        }
    }

    pub fn packstream(data: &[u8]) {
        let _ = crate::packstream::decode(data, limits());
    }

    pub fn message(data: &[u8]) {
        let _ = crate::message::decode_request(data, limits());
    }
}

use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use sha2::{Digest, Sha256};
use subtle::{Choice, ConstantTimeEq};

pub use error::{BoltError, Result};
pub use server::BoltServer;
pub use tokio_util::sync::CancellationToken;

/// Resource and timeout limits applied to each Bolt connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoltLimits {
    pub max_connections: usize,
    pub handshake_timeout: Duration,
    pub authentication_timeout: Duration,
    pub connection_idle_timeout: Duration,
    pub max_unauthenticated_message_bytes: usize,
    pub max_unauthenticated_collection_items: usize,
    pub max_unauthenticated_nesting_depth: usize,
    pub max_message_bytes: usize,
    pub max_chunks_per_message: usize,
    pub outbound_chunk_bytes: usize,
    pub max_nesting_depth: usize,
    pub max_collection_items: usize,
    pub max_string_bytes: usize,
    pub max_byte_array_bytes: usize,
    pub database_command_capacity: usize,
    pub transaction_timeout: Duration,
    pub max_transaction_workspace_bytes: usize,
    pub max_transaction_records: usize,
    pub max_transaction_journal_bytes: u64,
    pub max_query_memory_bytes: usize,
    pub max_open_results_per_transaction: usize,
    pub max_retained_rows: usize,
    pub max_retained_bytes: usize,
    pub shutdown_grace_period: Duration,
}

impl Default for BoltLimits {
    fn default() -> Self {
        Self {
            max_connections: 64,
            handshake_timeout: Duration::from_secs(5),
            authentication_timeout: Duration::from_secs(30),
            connection_idle_timeout: Duration::from_secs(30),
            max_unauthenticated_message_bytes: 8 * 1024,
            max_unauthenticated_collection_items: 64,
            max_unauthenticated_nesting_depth: 4,
            max_message_bytes: 8 * 1024 * 1024,
            max_chunks_per_message: 4096,
            outbound_chunk_bytes: u16::MAX as usize,
            max_nesting_depth: 64,
            max_collection_items: 1_000_000,
            max_string_bytes: 4 * 1024 * 1024,
            max_byte_array_bytes: 4 * 1024 * 1024,
            database_command_capacity: 8,
            transaction_timeout: Duration::from_secs(30),
            max_transaction_workspace_bytes: 64 * 1024 * 1024,
            max_transaction_records: 1_000_000,
            max_transaction_journal_bytes: 256 * 1024 * 1024,
            max_query_memory_bytes: 64 * 1024 * 1024,
            max_open_results_per_transaction: 64,
            max_retained_rows: 100_000,
            max_retained_bytes: 64 * 1024 * 1024,
            shutdown_grace_period: Duration::from_secs(5),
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
        if self.handshake_timeout.is_zero()
            || self.authentication_timeout.is_zero()
            || self.connection_idle_timeout.is_zero()
        {
            return Err(BoltError::InvalidConfiguration(
                "connection timeouts must be positive".into(),
            ));
        }
        if self.max_unauthenticated_message_bytes == 0
            || self.max_unauthenticated_collection_items == 0
            || self.max_unauthenticated_nesting_depth == 0
        {
            return Err(BoltError::InvalidConfiguration(
                "unauthenticated message limits must be positive".into(),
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
            || self.max_byte_array_bytes == 0
        {
            return Err(BoltError::InvalidConfiguration(
                "PackStream limits must be positive".into(),
            ));
        }
        if self.database_command_capacity == 0
            || self.transaction_timeout.is_zero()
            || self.max_transaction_workspace_bytes == 0
            || self.max_transaction_records == 0
            || self.max_transaction_journal_bytes == 0
            || self.max_query_memory_bytes == 0
            || self.max_open_results_per_transaction == 0
            || self.max_retained_rows == 0
            || self.max_retained_bytes == 0
            || self.shutdown_grace_period.is_zero()
        {
            return Err(BoltError::InvalidConfiguration(
                "database, query, and retained-result limits must be positive".into(),
            ));
        }
        Ok(())
    }

    fn inbound_message_bytes(&self, authenticated: bool) -> usize {
        if authenticated {
            self.max_message_bytes
        } else {
            self.max_message_bytes
                .min(self.max_unauthenticated_message_bytes)
        }
    }

    fn packstream_limits(&self, authenticated: bool) -> packstream::PackstreamLimits {
        let mut limits: packstream::PackstreamLimits = self.into();
        if !authenticated {
            limits.max_input_bytes = limits
                .max_input_bytes
                .min(self.max_unauthenticated_message_bytes);
            limits.max_collection_items = limits
                .max_collection_items
                .min(self.max_unauthenticated_collection_items);
            limits.max_nesting_depth = limits
                .max_nesting_depth
                .min(self.max_unauthenticated_nesting_depth);
            limits.max_string_bytes = limits.max_string_bytes.min(limits.max_input_bytes);
            limits.max_byte_array_bytes = limits.max_byte_array_bytes.min(limits.max_input_bytes);
        }
        limits
    }
}

impl From<&BoltLimits> for packstream::PackstreamLimits {
    fn from(limits: &BoltLimits) -> Self {
        Self {
            max_input_bytes: limits.max_message_bytes,
            max_string_bytes: limits.max_string_bytes,
            max_byte_array_bytes: limits.max_byte_array_bytes,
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
    /// Optional fixed username/password authentication for Bolt clients.
    pub auth: Option<BoltAuth>,
    /// TLS certificate chain and private key configuration. When present, TLS is required.
    pub tls: Option<BoltTlsConfig>,
    pub limits: BoltLimits,
}

/// A fixed set of Bolt username/password credentials.
///
/// The cleartext values are hashed during construction and are never included
/// in debug output.
#[derive(Clone, PartialEq, Eq)]
pub struct BoltAuth(Arc<BoltAuthData>);

#[derive(PartialEq, Eq)]
struct BoltAuthData {
    credentials: Vec<BoltCredential>,
}

#[derive(PartialEq, Eq)]
struct BoltCredential {
    read_only: bool,
    username_digest: [u8; 32],
    password_digest: [u8; 32],
}

impl BoltAuth {
    pub fn new(username: impl AsRef<str>, password: impl AsRef<str>) -> Result<Self> {
        let username = username.as_ref();
        let password = password.as_ref();
        if username
            .chars()
            .any(|character| matches!(character, ':' | '\r' | '\n'))
        {
            return Err(BoltError::InvalidConfiguration(
                "Bolt authentication username contains an auth-file delimiter".into(),
            ));
        }
        if password.is_empty() {
            return Err(BoltError::InvalidConfiguration(
                "Bolt authentication password must not be empty".into(),
            ));
        }
        if password
            .chars()
            .any(|character| matches!(character, '\r' | '\n'))
        {
            return Err(BoltError::InvalidConfiguration(
                "Bolt authentication password contains an auth-file line ending".into(),
            ));
        }
        Ok(Self(Arc::new(BoltAuthData {
            credentials: vec![BoltCredential {
                read_only: false,
                username_digest: Sha256::digest(username.as_bytes()).into(),
                password_digest: Sha256::digest(password.as_bytes()).into(),
            }],
        })))
    }

    /// Load newline-delimited `<rw|ro>:<user>:<password>` credentials from a UTF-8 file.
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let contents = fs::read_to_string(path).map_err(|error| {
            BoltError::InvalidConfiguration(format!(
                "failed to read Bolt auth file {}: {error}",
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
            credentials.push(BoltCredential {
                read_only,
                username_digest,
                password_digest: Sha256::digest(password.as_bytes()).into(),
            });
        }
        if credentials.is_empty() {
            return Err(BoltError::InvalidConfiguration(
                "Bolt auth file must contain at least one credential".into(),
            ));
        }
        Ok(Self(Arc::new(BoltAuthData { credentials })))
    }

    pub(crate) fn authenticate(&self, username: &str, password: &str) -> Option<bool> {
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
            Some(true)
        } else if bool::from(read_write_match) {
            Some(false)
        } else {
            None
        }
    }
}

fn invalid_auth_file_line(line_number: usize, reason: &str) -> BoltError {
    BoltError::InvalidConfiguration(format!("Bolt auth file line {line_number} {reason}"))
}

impl fmt::Debug for BoltAuth {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("BoltAuth([REDACTED])")
    }
}

/// PEM files used by a TLS-enabled Bolt server.
///
/// `certificate_file` must contain the leaf certificate, any intermediate
/// certificates, and one unencrypted PKCS#1, PKCS#8, or SEC1 private key. An
/// optional CA file is appended to the certificate chain, which is useful for
/// certificates issued by a private or self-managed CA.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoltTlsConfig {
    pub certificate_file: PathBuf,
    pub ca_file: Option<PathBuf>,
}

impl BoltServerConfig {
    pub fn validate(&self) -> Result<()> {
        if self.database_path.as_os_str().is_empty() {
            return Err(BoltError::InvalidConfiguration(
                "database_path must not be empty".into(),
            ));
        }
        if let Some(tls) = &self.tls {
            if tls.certificate_file.as_os_str().is_empty() {
                return Err(BoltError::InvalidConfiguration(
                    "TLS certificate file must not be empty".into(),
                ));
            }
            if tls
                .ca_file
                .as_ref()
                .is_some_and(|path| path.as_os_str().is_empty())
            {
                return Err(BoltError::InvalidConfiguration(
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
    fn bolt_auth_validates_hashes_and_redacts_credentials() {
        let auth = BoltAuth::new("alice", "secret:with:colons").unwrap();
        assert_eq!(
            auth.authenticate("alice", "secret:with:colons"),
            Some(false)
        );
        assert_eq!(auth.authenticate("alice", "wrong"), None);
        assert_eq!(auth.authenticate("bob", "secret:with:colons"), None);
        let empty_username = BoltAuth::new("", "secret").unwrap();
        assert_eq!(empty_username.authenticate("", "secret"), Some(false));
        assert_eq!(format!("{auth:?}"), "BoltAuth([REDACTED])");
    }

    #[test]
    fn bolt_auth_file_loads_multiple_credentials_and_rejects_invalid_lines() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.txt");
        fs::write(&path, "rw:alice:secret:with:colons\r\nro::password\n").unwrap();
        let auth = BoltAuth::from_file(&path).unwrap();
        assert_eq!(
            auth.authenticate("alice", "secret:with:colons"),
            Some(false)
        );
        assert_eq!(auth.authenticate("", "password"), Some(true));
        assert_eq!(auth.authenticate("", "wrong"), None);
        assert_eq!(format!("{auth:?}"), "BoltAuth([REDACTED])");

        for (contents, expected) in [
            ("", "at least one credential"),
            ("missing-separator\n", "line 1 must use the format"),
            ("alice:password\n", "line 1 must use the format"),
            ("write:alice:password\n", "line 1 access must be"),
            ("rw:alice:\n", "line 1 password must not be empty"),
            ("rw:alice:one\n\nro:bob:two\n", "line 2 must use the format"),
            (
                "rw:alice:one\nro:alice:two\n",
                "line 2 username is duplicated",
            ),
        ] {
            fs::write(&path, contents).unwrap();
            assert!(matches!(
                BoltAuth::from_file(&path),
                Err(BoltError::InvalidConfiguration(message)) if message.contains(expected)
            ));
        }

        fs::write(&path, [0xff]).unwrap();
        assert!(matches!(
            BoltAuth::from_file(&path),
            Err(BoltError::InvalidConfiguration(message))
                if message.contains("failed to read Bolt auth file")
        ));
    }

    #[test]
    fn pre_authentication_limits_match_neo4j_defaults() {
        let limits = BoltLimits::default();
        let pre_authentication = limits.packstream_limits(false);
        assert_eq!(limits.inbound_message_bytes(false), 8 * 1024);
        assert_eq!(pre_authentication.max_input_bytes, 8 * 1024);
        assert_eq!(pre_authentication.max_collection_items, 64);
        assert_eq!(pre_authentication.max_nesting_depth, 4);

        let authenticated = limits.packstream_limits(true);
        assert_eq!(authenticated.max_input_bytes, limits.max_message_bytes);
        assert_eq!(
            authenticated.max_collection_items,
            limits.max_collection_items
        );
        assert_eq!(authenticated.max_nesting_depth, limits.max_nesting_depth);
    }

    #[test]
    fn pre_authentication_limits_cannot_weaken_general_limits() {
        let limits = BoltLimits {
            max_unauthenticated_message_bytes: 2048,
            max_unauthenticated_collection_items: 20,
            max_unauthenticated_nesting_depth: 10,
            max_message_bytes: 1024,
            max_collection_items: 10,
            max_nesting_depth: 5,
            ..BoltLimits::default()
        };
        let effective = limits.packstream_limits(false);
        assert_eq!(limits.inbound_message_bytes(false), 1024);
        assert_eq!(effective.max_input_bytes, 1024);
        assert_eq!(effective.max_collection_items, 10);
        assert_eq!(effective.max_nesting_depth, 5);
    }

    #[test]
    fn rejects_disabled_pre_authentication_limits() {
        for limits in [
            BoltLimits {
                max_unauthenticated_message_bytes: 0,
                ..BoltLimits::default()
            },
            BoltLimits {
                max_unauthenticated_collection_items: 0,
                ..BoltLimits::default()
            },
            BoltLimits {
                max_unauthenticated_nesting_depth: 0,
                ..BoltLimits::default()
            },
        ] {
            assert!(matches!(
                limits.validate(),
                Err(BoltError::InvalidConfiguration(message))
                    if message.contains("unauthenticated message limits")
            ));
        }
    }

    #[test]
    fn rejects_disabled_transaction_resource_limits() {
        for limits in [
            BoltLimits {
                max_transaction_records: 0,
                ..BoltLimits::default()
            },
            BoltLimits {
                max_transaction_journal_bytes: 0,
                ..BoltLimits::default()
            },
            BoltLimits {
                max_open_results_per_transaction: 0,
                ..BoltLimits::default()
            },
        ] {
            assert!(matches!(
                limits.validate(),
                Err(BoltError::InvalidConfiguration(message))
                    if message.contains("database, query, and retained-result limits")
            ));
        }
    }
}
