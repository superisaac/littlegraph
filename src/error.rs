use std::io;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("failed to load JSONL data: {0}")]
    JsonlLoad(String),
    #[error("invalid graph reference: {0}")]
    InvalidGraphReference(String),
    #[error("failed to parse Cypher query: {0}")]
    Parse(String),
    #[error("unsupported query feature: {0}")]
    UnsupportedQueryFeature(String),
    #[error("write queries are not supported: {0}")]
    UnsupportedWriteQuery(String),
    #[error("invalid query: {0}")]
    Validation(String),
    #[error("query execution failed: {0}")]
    Execution(String),
    #[error("console error: {0}")]
    Console(String),
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
