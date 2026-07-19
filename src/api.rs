use std::collections::BTreeMap;
use std::path::Path;

use crate::cypher::executor::execute;
use crate::cypher::parser::parse_query;
use crate::cypher::planner::plan;
use crate::error::Result;
use crate::storage::Storage;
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
pub struct Graph {
    storage: Storage,
}

impl Graph {
    pub fn load(
        nodes_path: impl AsRef<Path>,
        relationships_path: impl AsRef<Path>,
    ) -> Result<Self> {
        let storage = Storage::load(nodes_path, relationships_path)?;
        Ok(Self { storage })
    }

    pub fn query(&self, query: &str, params: Params) -> Result<QueryResult> {
        let query = parse_query(query)?;
        let plan = plan(query)?;
        execute(&self.storage, plan, &params)
    }
}
