use std::io;

#[derive(Debug, thiserror::Error)]
pub enum BoltError {
    #[error("invalid Bolt server configuration: {0}")]
    InvalidConfiguration(String),
    #[error("Bolt handshake timed out")]
    HandshakeTimeout,
    #[error("Bolt authentication timeout exceeded")]
    AuthenticationTimeout,
    #[error("Bolt connection idle timeout exceeded")]
    ConnectionIdleTimeout,
    #[error("invalid Bolt handshake preamble")]
    InvalidPreamble,
    #[error("Bolt protocol error: {0}")]
    Protocol(String),
    #[error("database error: {0}")]
    Database(String),
    #[error("PackStream error at byte {offset}: {message}")]
    Packstream { offset: usize, message: String },
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub type Result<T> = std::result::Result<T, BoltError>;

impl BoltError {
    #[allow(dead_code)] // Used by the internal codec before the public server is connected.
    pub(crate) fn packstream(offset: usize, message: impl Into<String>) -> Self {
        Self::Packstream {
            offset,
            message: message.into(),
        }
    }
}
