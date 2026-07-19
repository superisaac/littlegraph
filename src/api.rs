use std::collections::BTreeMap;
use std::path::Path;

use crate::error::Result;
use crate::value::Value;

pub type Params = BTreeMap<String, Value>;

#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub values: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Record>,
}

#[derive(Clone, Debug, Default)]
pub struct Graph;

impl Graph {
    pub fn load(
        _nodes_path: impl AsRef<Path>,
        _relationships_path: impl AsRef<Path>,
    ) -> Result<Self> {
        Ok(Self)
    }

    pub fn query(&self, _query: &str, _params: Params) -> Result<QueryResult> {
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
        })
    }
}
