pub type Result<T> = std::result::Result<T, McpServerError>;

#[derive(Debug, thiserror::Error)]
pub enum McpServerError {
    #[error("invalid MCP server configuration: {0}")]
    InvalidConfiguration(String),
    #[error("MCP database error: {0}")]
    Database(String),
    #[error("MCP HTTP error: {0}")]
    Http(String),
    #[error(transparent)]
    Io(#[from] std::io::Error),
}
