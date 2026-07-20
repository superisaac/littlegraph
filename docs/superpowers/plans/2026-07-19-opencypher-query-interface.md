# openCypher Query Interface Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the first read-only `MATCH ... RETURN ...` openCypher query interface for an embedded Rust in-memory graph database loaded from JSONL files.

**Architecture:** Create a Rust library crate with clear boundaries: `value` for Cypher values, `storage` for JSONL graph loading and adjacency indexes, `cypher::parser` for a pest-based query subset parser, `cypher::planner` for validation and a linear executable plan, `cypher::executor` for row production, and `api` for the public `Graph::load` and `Graph::query` surface. The implementation is intentionally simple and read-only; unsupported write clauses return structured errors.

**Tech Stack:** Rust 2021, `serde`, `serde_json`, `thiserror`, `pest`, `pest_derive`, `tempfile` for integration tests.

---

## File Structure

- Create `Cargo.toml`: crate metadata and dependencies.
- Create `src/lib.rs`: public module wiring and re-exports.
- Create `src/error.rs`: public `Error` and `Result` types.
- Create `src/value.rs`: `Value`, `NodeValue`, `RelationshipValue`, and helpers.
- Create `src/storage.rs`: graph data model, JSONL loaders, and adjacency access.
- Create `src/cypher/mod.rs`: Cypher module declarations.
- Create `src/cypher/ast.rs`: AST independent from pest.
- Create `src/cypher/parser.rs`: pest parser adapter.
- Create `src/cypher/cypher.pest`: supported Cypher subset grammar.
- Create `src/cypher/planner.rs`: validation and simple linear plan.
- Create `src/cypher/executor.rs`: pattern matching and projection.
- Create `src/api.rs`: public `Graph`, `Params`, `QueryResult`, and `Record` API.
- Create `tests/jsonl_loading.rs`: integration tests for JSONL loading.
- Create `tests/query_api.rs`: integration tests through public API.

## Task 1: Crate Skeleton And Public Errors

**Files:**
- Create: `Cargo.toml`
- Create: `src/lib.rs`
- Create: `src/error.rs`

- [ ] **Step 1: Create failing crate smoke test**

Create `src/lib.rs` with module declarations that reference files not yet defined enough to compile:

```rust
pub mod api;
pub mod error;
pub mod storage;
pub mod value;

pub mod cypher;

pub use api::{Graph, Params, QueryResult, Record};
pub use error::{Error, Result};
pub use value::{NodeValue, RelationshipValue, Value};
```

- [ ] **Step 2: Add manifest**

Create `Cargo.toml`:

```toml
[package]
name = "littlegraph"
version = "0.1.0"
edition = "2021"

[dependencies]
pest = "2.7"
pest_derive = "2.7"
serde = { version = "1.0", features = ["derive"] }
serde_json = "1.0"
thiserror = "1.0"

[dev-dependencies]
tempfile = "3.10"
```

- [ ] **Step 3: Run compile to verify missing modules**

Run: `cargo test`

Expected: FAIL with unresolved module errors for `api`, `storage`, `value`, or `cypher`.

- [ ] **Step 4: Add public error type**

Create `src/error.rs`:

```rust
use std::io;

#[derive(Debug, thiserror::Error)]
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
    #[error("io error: {0}")]
    Io(#[from] io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
```

- [ ] **Step 5: Add temporary module stubs**

Create `src/value.rs`:

```rust
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NodeValue {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipValue {
    pub id: String,
}
```

Create `src/api.rs`:

```rust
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
    pub fn load(_nodes_path: impl AsRef<Path>, _relationships_path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self)
    }

    pub fn query(&self, _query: &str, _params: Params) -> Result<QueryResult> {
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
        })
    }
}
```

Create `src/storage.rs`:

```rust
#[derive(Clone, Debug, Default)]
pub struct Storage;
```

Create `src/cypher/mod.rs`:

```rust
pub mod ast;
pub mod executor;
pub mod parser;
pub mod planner;
```

Create `src/cypher/ast.rs`:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct Query;
```

Create `src/cypher/parser.rs`:

```rust
use crate::cypher::ast::Query;
use crate::error::Result;

pub fn parse_query(_input: &str) -> Result<Query> {
    Ok(Query)
}
```

Create `src/cypher/planner.rs`:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct Plan;
```

Create `src/cypher/executor.rs`:

```rust
#[derive(Clone, Debug, Default)]
pub struct Executor;
```

- [ ] **Step 6: Run compile to verify skeleton passes**

Run: `cargo test`

Expected: PASS with no tests run.

- [ ] **Step 7: Commit**

```bash
git add Cargo.toml src
git commit -m "chore: scaffold Rust crate"
```

## Task 2: Value Model

**Files:**
- Modify: `src/value.rs`

- [ ] **Step 1: Write failing value conversion tests**

Replace `src/value.rs` with this test-first content:

```rust
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NodeValue {
    pub id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipValue {
    pub id: String,
}

#[cfg(test)]
mod tests {
    use super::Value;

    #[test]
    fn converts_json_scalars_and_collections() {
        let json = serde_json::json!({
            "none": null,
            "active": true,
            "age": 42,
            "score": 9.5,
            "name": "Alice",
            "tags": ["a", "b"],
            "nested": {"x": 1}
        });

        let value = Value::from_json(json);

        match value {
            Value::Map(map) => {
                assert_eq!(map["none"], Value::Null);
                assert_eq!(map["active"], Value::Boolean(true));
                assert_eq!(map["age"], Value::Integer(42));
                assert_eq!(map["score"], Value::Float(9.5));
                assert_eq!(map["name"], Value::String("Alice".to_string()));
                assert_eq!(
                    map["tags"],
                    Value::List(vec![Value::String("a".to_string()), Value::String("b".to_string())])
                );
            }
            other => panic!("expected map, got {other:?}"),
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cargo test value::tests::converts_json_scalars_and_collections`

Expected: FAIL because `Value::Map`, scalar variants, and `Value::from_json` do not exist.

- [ ] **Step 3: Implement value variants and JSON conversion**

Replace `src/value.rs` with:

```rust
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(f64),
    String(String),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
    Node(NodeValue),
    Relationship(RelationshipValue),
}

#[derive(Clone, Debug, PartialEq)]
pub struct NodeValue {
    pub id: String,
    pub labels: Vec<String>,
    pub properties: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipValue {
    pub id: String,
    pub start: String,
    pub end: String,
    pub r#type: String,
    pub properties: BTreeMap<String, Value>,
}

impl Value {
    pub fn from_json(value: serde_json::Value) -> Self {
        match value {
            serde_json::Value::Null => Value::Null,
            serde_json::Value::Bool(value) => Value::Boolean(value),
            serde_json::Value::Number(value) => {
                if let Some(integer) = value.as_i64() {
                    Value::Integer(integer)
                } else {
                    Value::Float(value.as_f64().unwrap_or(0.0))
                }
            }
            serde_json::Value::String(value) => Value::String(value),
            serde_json::Value::Array(values) => {
                Value::List(values.into_iter().map(Value::from_json).collect())
            }
            serde_json::Value::Object(values) => Value::Map(
                values
                    .into_iter()
                    .map(|(key, value)| (key, Value::from_json(value)))
                    .collect(),
            ),
        }
    }
}

pub type Properties = BTreeMap<String, Value>;

#[cfg(test)]
mod tests {
    use super::Value;

    #[test]
    fn converts_json_scalars_and_collections() {
        let json = serde_json::json!({
            "none": null,
            "active": true,
            "age": 42,
            "score": 9.5,
            "name": "Alice",
            "tags": ["a", "b"],
            "nested": {"x": 1}
        });

        let value = Value::from_json(json);

        match value {
            Value::Map(map) => {
                assert_eq!(map["none"], Value::Null);
                assert_eq!(map["active"], Value::Boolean(true));
                assert_eq!(map["age"], Value::Integer(42));
                assert_eq!(map["score"], Value::Float(9.5));
                assert_eq!(map["name"], Value::String("Alice".to_string()));
                assert_eq!(
                    map["tags"],
                    Value::List(vec![Value::String("a".to_string()), Value::String("b".to_string())])
                );
            }
            other => panic!("expected map, got {other:?}"),
        }
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cargo test value::tests::converts_json_scalars_and_collections`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/value.rs
git commit -m "feat: add Cypher value model"
```

## Task 3: JSONL Storage And Adjacency

**Files:**
- Modify: `src/storage.rs`
- Modify: `src/api.rs`
- Test: `tests/jsonl_loading.rs`

- [ ] **Step 1: Write failing JSONL loading integration tests**

Create `tests/jsonl_loading.rs`:

```rust
use std::fs;

use littlegraph::{Error, Graph, Value};
use tempfile::tempdir;

fn write_fixture(nodes: &str, relationships: &str) -> (tempfile::TempDir, std::path::PathBuf, std::path::PathBuf) {
    let dir = tempdir().expect("tempdir");
    let nodes_path = dir.path().join("nodes.jsonl");
    let relationships_path = dir.path().join("relationships.jsonl");
    fs::write(&nodes_path, nodes).expect("write nodes");
    fs::write(&relationships_path, relationships).expect("write relationships");
    (dir, nodes_path, relationships_path)
}

#[test]
fn loads_nodes_and_relationships_from_jsonl() {
    let (_dir, nodes, relationships) = write_fixture(
        r#"{"id":"1","labels":["Person"],"properties":{"name":"Alice"}}
{"id":"2","labels":["Person"],"properties":{"name":"Bob"}}"#,
        r#"{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{"since":2020}}"#,
    );

    let graph = Graph::load(&nodes, &relationships).expect("load graph");

    let alice = graph.storage().node_by_external_id("1").expect("node 1");
    assert_eq!(alice.labels, vec!["Person".to_string()]);
    assert_eq!(alice.properties["name"], Value::String("Alice".to_string()));

    let outgoing = graph.storage().outgoing_relationships(alice.internal_id);
    assert_eq!(outgoing.len(), 1);
    assert_eq!(graph.storage().relationship(outgoing[0]).external_id, "10");
}

#[test]
fn rejects_relationships_with_missing_nodes() {
    let (_dir, nodes, relationships) = write_fixture(
        r#"{"id":"1","labels":["Person"],"properties":{}}"#,
        r#"{"id":"10","start":"1","end":"99","type":"KNOWS","properties":{}}"#,
    );

    let error = Graph::load(&nodes, &relationships).expect_err("missing node");
    assert!(matches!(error, Error::InvalidGraphReference(message) if message.contains("99")));
}

#[test]
fn rejects_malformed_jsonl() {
    let (_dir, nodes, relationships) = write_fixture(
        r#"{"id":"1","labels":["Person"],"properties":{}}
not-json"#,
        "",
    );

    let error = Graph::load(&nodes, &relationships).expect_err("malformed json");
    assert!(matches!(error, Error::JsonlLoad(message) if message.contains("nodes.jsonl:2")));
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cargo test --test jsonl_loading`

Expected: FAIL because `Graph::storage`, real storage structs, and loaders do not exist.

- [ ] **Step 3: Implement storage**

Replace `src/storage.rs` with:

```rust
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::Path;

use serde::Deserialize;

use crate::error::{Error, Result};
use crate::value::{Properties, Value};

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct NodeId(pub usize);

#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct RelationshipId(pub usize);

#[derive(Clone, Debug, PartialEq)]
pub struct Node {
    pub internal_id: NodeId,
    pub external_id: String,
    pub labels: Vec<String>,
    pub properties: Properties,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Relationship {
    pub internal_id: RelationshipId,
    pub external_id: String,
    pub start: NodeId,
    pub end: NodeId,
    pub r#type: String,
    pub properties: Properties,
}

#[derive(Clone, Debug, Default)]
pub struct Storage {
    nodes: Vec<Node>,
    relationships: Vec<Relationship>,
    node_ids: HashMap<String, NodeId>,
    relationship_ids: HashMap<String, RelationshipId>,
    outgoing: Vec<Vec<RelationshipId>>,
    incoming: Vec<Vec<RelationshipId>>,
    labels: HashMap<String, Vec<NodeId>>,
}

#[derive(Deserialize)]
struct RawNode {
    id: String,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    properties: serde_json::Map<String, serde_json::Value>,
}

#[derive(Deserialize)]
struct RawRelationship {
    id: String,
    start: String,
    end: String,
    #[serde(rename = "type")]
    relationship_type: String,
    #[serde(default)]
    properties: serde_json::Map<String, serde_json::Value>,
}

impl Storage {
    pub fn load(nodes_path: impl AsRef<Path>, relationships_path: impl AsRef<Path>) -> Result<Self> {
        let mut storage = Self::default();
        storage.load_nodes(nodes_path.as_ref())?;
        storage.load_relationships(relationships_path.as_ref())?;
        Ok(storage)
    }

    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    pub fn relationship(&self, id: RelationshipId) -> &Relationship {
        &self.relationships[id.0]
    }

    pub fn node(&self, id: NodeId) -> &Node {
        &self.nodes[id.0]
    }

    pub fn node_by_external_id(&self, id: &str) -> Option<&Node> {
        self.node_ids.get(id).map(|internal| self.node(*internal))
    }

    pub fn outgoing_relationships(&self, node: NodeId) -> &[RelationshipId] {
        &self.outgoing[node.0]
    }

    pub fn incoming_relationships(&self, node: NodeId) -> &[RelationshipId] {
        &self.incoming[node.0]
    }

    pub fn nodes_with_label(&self, label: &str) -> Option<&[NodeId]> {
        self.labels.get(label).map(Vec::as_slice)
    }

    fn load_nodes(&mut self, path: &Path) -> Result<()> {
        for (line_number, line) in read_jsonl(path, "nodes")?.into_iter().enumerate() {
            let raw: RawNode = serde_json::from_str(&line).map_err(|error| {
                Error::JsonlLoad(format!("{}:{}: {error}", path.display(), line_number + 1))
            })?;
            if self.node_ids.contains_key(&raw.id) {
                return Err(Error::JsonlLoad(format!("duplicate node id {}", raw.id)));
            }
            let internal_id = NodeId(self.nodes.len());
            let properties = raw
                .properties
                .into_iter()
                .map(|(key, value)| (key, Value::from_json(value)))
                .collect();
            for label in &raw.labels {
                self.labels.entry(label.clone()).or_default().push(internal_id);
            }
            self.node_ids.insert(raw.id.clone(), internal_id);
            self.nodes.push(Node {
                internal_id,
                external_id: raw.id,
                labels: raw.labels,
                properties,
            });
            self.outgoing.push(Vec::new());
            self.incoming.push(Vec::new());
        }
        Ok(())
    }

    fn load_relationships(&mut self, path: &Path) -> Result<()> {
        for (line_number, line) in read_jsonl(path, "relationships")?.into_iter().enumerate() {
            let raw: RawRelationship = serde_json::from_str(&line).map_err(|error| {
                Error::JsonlLoad(format!("{}:{}: {error}", path.display(), line_number + 1))
            })?;
            if self.relationship_ids.contains_key(&raw.id) {
                return Err(Error::JsonlLoad(format!("duplicate relationship id {}", raw.id)));
            }
            let start = *self.node_ids.get(&raw.start).ok_or_else(|| {
                Error::InvalidGraphReference(format!(
                    "relationship {} references missing start node {}",
                    raw.id, raw.start
                ))
            })?;
            let end = *self.node_ids.get(&raw.end).ok_or_else(|| {
                Error::InvalidGraphReference(format!(
                    "relationship {} references missing end node {}",
                    raw.id, raw.end
                ))
            })?;
            let internal_id = RelationshipId(self.relationships.len());
            let properties = raw
                .properties
                .into_iter()
                .map(|(key, value)| (key, Value::from_json(value)))
                .collect();
            self.relationship_ids.insert(raw.id.clone(), internal_id);
            self.relationships.push(Relationship {
                internal_id,
                external_id: raw.id,
                start,
                end,
                r#type: raw.relationship_type,
                properties,
            });
            self.outgoing[start.0].push(internal_id);
            self.incoming[end.0].push(internal_id);
        }
        Ok(())
    }
}

fn read_jsonl(path: &Path, _kind: &str) -> Result<Vec<String>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut lines = Vec::new();
    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if !trimmed.is_empty() {
            lines.push(trimmed.to_string());
        }
    }
    Ok(lines)
}
```

- [ ] **Step 4: Wire Graph to Storage**

Replace `src/api.rs` with:

```rust
use std::collections::BTreeMap;
use std::path::Path;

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

#[derive(Clone, Debug)]
pub struct Graph {
    storage: Storage,
}

impl Graph {
    pub fn load(nodes_path: impl AsRef<Path>, relationships_path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            storage: Storage::load(nodes_path, relationships_path)?,
        })
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn query(&self, _query: &str, _params: Params) -> Result<QueryResult> {
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
        })
    }
}
```

- [ ] **Step 5: Run storage tests**

Run: `cargo test --test jsonl_loading`

Expected: PASS.

- [ ] **Step 6: Run full tests**

Run: `cargo test`

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add src/storage.rs src/api.rs tests/jsonl_loading.rs
git commit -m "feat: load graph data from JSONL"
```

## Task 4: AST And pest Parser

**Files:**
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/parser.rs`
- Create: `src/cypher/cypher.pest`

- [ ] **Step 1: Write failing parser unit tests**

Replace `src/cypher/ast.rs` with:

```rust
use crate::value::Value;

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub pattern: Pattern,
    pub returns: Vec<ReturnItem>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pattern {
    pub start: NodePattern,
    pub chains: Vec<PatternChain>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PatternChain {
    pub relationship: RelationshipPattern,
    pub node: NodePattern,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NodePattern {
    pub variable: String,
    pub label: Option<String>,
    pub properties: Vec<PropertyPredicate>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RelationshipPattern {
    pub variable: String,
    pub r#type: Option<String>,
    pub direction: Direction,
    pub properties: Vec<PropertyPredicate>,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Direction {
    Outgoing,
    Incoming,
    Undirected,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PropertyPredicate {
    pub key: String,
    pub value: Expression,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Expression {
    Literal(Value),
    Parameter(String),
}

#[derive(Clone, Debug, PartialEq)]
pub enum ReturnItem {
    Variable(String),
    Property { variable: String, key: String },
}
```

Replace `src/cypher/parser.rs` with tests while keeping a stub parser:

```rust
use crate::cypher::ast::Query;
use crate::error::Result;

pub fn parse_query(_input: &str) -> Result<Query> {
    unimplemented!("parser is implemented in this task")
}

#[cfg(test)]
mod tests {
    use crate::cypher::ast::{Direction, Expression, ReturnItem};
    use crate::cypher::parser::parse_query;
    use crate::error::Error;
    use crate::value::Value;

    #[test]
    fn parses_directed_match_with_labels_types_properties_and_params() {
        let query = parse_query(
            r#"MATCH (a:Person {name: $name})-[r:KNOWS {since: 2020}]->(b) RETURN a, r.since, b"#,
        )
        .expect("parse");

        assert_eq!(query.pattern.start.variable, "a");
        assert_eq!(query.pattern.start.label.as_deref(), Some("Person"));
        assert_eq!(query.pattern.start.properties[0].key, "name");
        assert_eq!(
            query.pattern.start.properties[0].value,
            Expression::Parameter("name".to_string())
        );
        assert_eq!(query.pattern.chains[0].relationship.variable, "r");
        assert_eq!(query.pattern.chains[0].relationship.r#type.as_deref(), Some("KNOWS"));
        assert_eq!(query.pattern.chains[0].relationship.direction, Direction::Outgoing);
        assert_eq!(
            query.pattern.chains[0].relationship.properties[0].value,
            Expression::Literal(Value::Integer(2020))
        );
        assert_eq!(
            query.returns,
            vec![
                ReturnItem::Variable("a".to_string()),
                ReturnItem::Property {
                    variable: "r".to_string(),
                    key: "since".to_string()
                },
                ReturnItem::Variable("b".to_string())
            ]
        );
    }

    #[test]
    fn parses_reverse_and_undirected_relationships() {
        let reverse = parse_query("MATCH (a)<-[r:KNOWS]-(b) RETURN r").expect("parse reverse");
        assert_eq!(reverse.pattern.chains[0].relationship.direction, Direction::Incoming);

        let undirected = parse_query("MATCH (a)-[r:KNOWS]-(b) RETURN r").expect("parse undirected");
        assert_eq!(undirected.pattern.chains[0].relationship.direction, Direction::Undirected);
    }

    #[test]
    fn rejects_write_queries() {
        let error = parse_query("CREATE (n) RETURN n").expect_err("write rejected");
        assert!(matches!(error, Error::UnsupportedWriteQuery(message) if message.contains("CREATE")));
    }
}
```

- [ ] **Step 2: Run parser tests to verify failure**

Run: `cargo test cypher::parser`

Expected: FAIL because `parse_query` is unimplemented.

- [ ] **Step 3: Add pest grammar**

Create `src/cypher/cypher.pest`:

```pest
WHITESPACE = _{ " " | "\t" | "\r" | "\n" }

query = { SOI ~ match_clause ~ return_clause ~ EOI }
match_clause = { keyword_match ~ pattern }
return_clause = { keyword_return ~ return_item ~ ("," ~ return_item)* }

pattern = { node_pattern ~ pattern_chain* }
pattern_chain = { relationship_out | relationship_in | relationship_undirected }
relationship_out = { "-" ~ relationship_pattern ~ "->" ~ node_pattern }
relationship_in = { "<-" ~ relationship_pattern ~ "-" ~ node_pattern }
relationship_undirected = { "-" ~ relationship_pattern ~ "-" ~ node_pattern }

node_pattern = { "(" ~ ident ~ label? ~ property_map? ~ ")" }
relationship_pattern = { "[" ~ ident ~ rel_type? ~ property_map? ~ "]" }
label = { ":" ~ ident }
rel_type = { ":" ~ ident }

property_map = { "{" ~ property_pair ~ ("," ~ property_pair)* ~ "}" }
property_pair = { ident ~ ":" ~ expression }
expression = { parameter | float | integer | string | boolean | null }
parameter = { "$" ~ ident }
null = { ASCII_CASE_INSENSITIVE<"null"> }
boolean = { ASCII_CASE_INSENSITIVE<"true"> | ASCII_CASE_INSENSITIVE<"false"> }
float = @{ "-"? ~ ASCII_DIGIT+ ~ "." ~ ASCII_DIGIT+ }
integer = @{ "-"? ~ ASCII_DIGIT+ }
string = @{ "\"" ~ ( "\\\"" | "\\\\" | !("\"") ~ ANY )* ~ "\"" }

return_item = { property_return | variable_return }
property_return = { ident ~ "." ~ ident }
variable_return = { ident }

ident = @{ (ASCII_ALPHA | "_") ~ (ASCII_ALPHANUMERIC | "_")* }
keyword_match = _{ ASCII_CASE_INSENSITIVE<"MATCH"> }
keyword_return = _{ ASCII_CASE_INSENSITIVE<"RETURN"> }
```

- [ ] **Step 4: Implement pest parser adapter**

Replace `src/cypher/parser.rs` with:

```rust
use pest::iterators::Pair;
use pest::Parser;
use pest_derive::Parser;

use crate::cypher::ast::{
    Direction, Expression, NodePattern, Pattern, PatternChain, PropertyPredicate, Query, RelationshipPattern,
    ReturnItem,
};
use crate::error::{Error, Result};
use crate::value::Value;

#[derive(Parser)]
#[grammar = "cypher/cypher.pest"]
struct CypherParser;

pub fn parse_query(input: &str) -> Result<Query> {
    let upper = input.trim_start().chars().take(16).collect::<String>().to_uppercase();
    for keyword in ["CREATE", "MERGE", "SET", "DELETE"] {
        if upper.starts_with(keyword) {
            return Err(Error::UnsupportedWriteQuery(keyword.to_string()));
        }
    }

    let mut pairs = CypherParser::parse(Rule::query, input).map_err(|error| Error::Parse(error.to_string()))?;
    let query = pairs.next().ok_or_else(|| Error::Parse("empty query".to_string()))?;
    let mut pattern = None;
    let mut returns = None;

    for pair in query.into_inner() {
        match pair.as_rule() {
            Rule::match_clause => {
                let pattern_pair = pair
                    .into_inner()
                    .find(|inner| inner.as_rule() == Rule::pattern)
                    .ok_or_else(|| Error::Parse("missing MATCH pattern".to_string()))?;
                pattern = Some(parse_pattern(pattern_pair)?);
            }
            Rule::return_clause => {
                let items = pair
                    .into_inner()
                    .filter(|inner| inner.as_rule() == Rule::return_item)
                    .map(parse_return_item)
                    .collect::<Result<Vec<_>>>()?;
                returns = Some(items);
            }
            _ => {}
        }
    }

    Ok(Query {
        pattern: pattern.ok_or_else(|| Error::Parse("missing MATCH clause".to_string()))?,
        returns: returns.ok_or_else(|| Error::Parse("missing RETURN clause".to_string()))?,
    })
}

fn parse_pattern(pair: Pair<Rule>) -> Result<Pattern> {
    let mut inner = pair.into_inner();
    let start = parse_node_pattern(
        inner
            .next()
            .ok_or_else(|| Error::Parse("missing start node".to_string()))?,
    )?;
    let chains = inner.map(parse_pattern_chain).collect::<Result<Vec<_>>>()?;
    Ok(Pattern { start, chains })
}

fn parse_pattern_chain(pair: Pair<Rule>) -> Result<PatternChain> {
    let child = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("missing relationship chain".to_string()))?;
    let direction = match child.as_rule() {
        Rule::relationship_out => Direction::Outgoing,
        Rule::relationship_in => Direction::Incoming,
        Rule::relationship_undirected => Direction::Undirected,
        _ => return Err(Error::Parse("invalid relationship direction".to_string())),
    };
    let mut inner = child.into_inner();
    let relationship = parse_relationship_pattern(
        inner
            .next()
            .ok_or_else(|| Error::Parse("missing relationship".to_string()))?,
        direction,
    )?;
    let node = parse_node_pattern(
        inner
            .next()
            .ok_or_else(|| Error::Parse("missing end node".to_string()))?,
    )?;
    Ok(PatternChain { relationship, node })
}

fn parse_node_pattern(pair: Pair<Rule>) -> Result<NodePattern> {
    let mut variable = None;
    let mut label = None;
    let mut properties = Vec::new();
    for child in pair.into_inner() {
        match child.as_rule() {
            Rule::ident => variable = Some(child.as_str().to_string()),
            Rule::label => label = child.into_inner().next().map(|ident| ident.as_str().to_string()),
            Rule::property_map => properties = parse_property_map(child)?,
            _ => {}
        }
    }
    Ok(NodePattern {
        variable: variable.ok_or_else(|| Error::Parse("missing node variable".to_string()))?,
        label,
        properties,
    })
}

fn parse_relationship_pattern(pair: Pair<Rule>, direction: Direction) -> Result<RelationshipPattern> {
    let mut variable = None;
    let mut relationship_type = None;
    let mut properties = Vec::new();
    for child in pair.into_inner() {
        match child.as_rule() {
            Rule::ident => variable = Some(child.as_str().to_string()),
            Rule::rel_type => relationship_type = child.into_inner().next().map(|ident| ident.as_str().to_string()),
            Rule::property_map => properties = parse_property_map(child)?,
            _ => {}
        }
    }
    Ok(RelationshipPattern {
        variable: variable.ok_or_else(|| Error::Parse("missing relationship variable".to_string()))?,
        r#type: relationship_type,
        direction,
        properties,
    })
}

fn parse_property_map(pair: Pair<Rule>) -> Result<Vec<PropertyPredicate>> {
    pair.into_inner()
        .filter(|child| child.as_rule() == Rule::property_pair)
        .map(|pair| {
            let mut inner = pair.into_inner();
            let key = inner
                .next()
                .ok_or_else(|| Error::Parse("missing property key".to_string()))?
                .as_str()
                .to_string();
            let value = parse_expression(
                inner
                    .next()
                    .ok_or_else(|| Error::Parse("missing property value".to_string()))?,
            )?;
            Ok(PropertyPredicate { key, value })
        })
        .collect()
}

fn parse_expression(pair: Pair<Rule>) -> Result<Expression> {
    let child = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("missing expression".to_string()))?;
    match child.as_rule() {
        Rule::parameter => Ok(Expression::Parameter(child.as_str()[1..].to_string())),
        Rule::integer => child
            .as_str()
            .parse::<i64>()
            .map(|value| Expression::Literal(Value::Integer(value)))
            .map_err(|error| Error::Parse(error.to_string())),
        Rule::float => child
            .as_str()
            .parse::<f64>()
            .map(|value| Expression::Literal(Value::Float(value)))
            .map_err(|error| Error::Parse(error.to_string())),
        Rule::string => {
            let decoded: String = serde_json::from_str(child.as_str()).map_err(Error::from)?;
            Ok(Expression::Literal(Value::String(decoded)))
        }
        Rule::boolean => Ok(Expression::Literal(Value::Boolean(child.as_str().eq_ignore_ascii_case("true")))),
        Rule::null => Ok(Expression::Literal(Value::Null)),
        _ => Err(Error::Parse("invalid expression".to_string())),
    }
}

fn parse_return_item(pair: Pair<Rule>) -> Result<ReturnItem> {
    let child = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("missing return item".to_string()))?;
    let idents = child.into_inner().map(|pair| pair.as_str().to_string()).collect::<Vec<_>>();
    match idents.as_slice() {
        [variable] => Ok(ReturnItem::Variable(variable.clone())),
        [variable, key] => Ok(ReturnItem::Property {
            variable: variable.clone(),
            key: key.clone(),
        }),
        _ => Err(Error::Parse("invalid return item".to_string())),
    }
}

#[cfg(test)]
mod tests {
    use crate::cypher::ast::{Direction, Expression, ReturnItem};
    use crate::cypher::parser::parse_query;
    use crate::error::Error;
    use crate::value::Value;

    #[test]
    fn parses_directed_match_with_labels_types_properties_and_params() {
        let query = parse_query(
            r#"MATCH (a:Person {name: $name})-[r:KNOWS {since: 2020}]->(b) RETURN a, r.since, b"#,
        )
        .expect("parse");

        assert_eq!(query.pattern.start.variable, "a");
        assert_eq!(query.pattern.start.label.as_deref(), Some("Person"));
        assert_eq!(query.pattern.start.properties[0].key, "name");
        assert_eq!(
            query.pattern.start.properties[0].value,
            Expression::Parameter("name".to_string())
        );
        assert_eq!(query.pattern.chains[0].relationship.variable, "r");
        assert_eq!(query.pattern.chains[0].relationship.r#type.as_deref(), Some("KNOWS"));
        assert_eq!(query.pattern.chains[0].relationship.direction, Direction::Outgoing);
        assert_eq!(
            query.pattern.chains[0].relationship.properties[0].value,
            Expression::Literal(Value::Integer(2020))
        );
        assert_eq!(
            query.returns,
            vec![
                ReturnItem::Variable("a".to_string()),
                ReturnItem::Property {
                    variable: "r".to_string(),
                    key: "since".to_string()
                },
                ReturnItem::Variable("b".to_string())
            ]
        );
    }

    #[test]
    fn parses_reverse_and_undirected_relationships() {
        let reverse = parse_query("MATCH (a)<-[r:KNOWS]-(b) RETURN r").expect("parse reverse");
        assert_eq!(reverse.pattern.chains[0].relationship.direction, Direction::Incoming);

        let undirected = parse_query("MATCH (a)-[r:KNOWS]-(b) RETURN r").expect("parse undirected");
        assert_eq!(undirected.pattern.chains[0].relationship.direction, Direction::Undirected);
    }

    #[test]
    fn rejects_write_queries() {
        let error = parse_query("CREATE (n) RETURN n").expect_err("write rejected");
        assert!(matches!(error, Error::UnsupportedWriteQuery(message) if message.contains("CREATE")));
    }
}
```

- [ ] **Step 5: Run parser tests**

Run: `cargo test cypher::parser`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/cypher/ast.rs src/cypher/parser.rs src/cypher/cypher.pest
git commit -m "feat: parse minimal Cypher queries"
```

## Task 5: Planner Validation

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Replace `src/cypher/planner.rs` with:

```rust
use crate::cypher::ast::Query;
use crate::error::Result;

#[derive(Clone, Debug, PartialEq)]
pub struct Plan;

pub fn plan(_query: Query) -> Result<Plan> {
    Ok(Plan)
}

#[cfg(test)]
mod tests {
    use crate::cypher::parser::parse_query;
    use crate::cypher::planner::plan;
    use crate::error::Error;

    #[test]
    fn rejects_unbound_return_variable() {
        let query = parse_query("MATCH (n) RETURN m").expect("parse");
        let error = plan(query).expect_err("unbound variable");
        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn accepts_bound_variables_and_property_projection() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN a, r.since, b").expect("parse");
        let plan = plan(query).expect("plan");
        assert_eq!(plan.returns.len(), 3);
        assert_eq!(plan.bound_variables, vec!["a".to_string(), "r".to_string(), "b".to_string()]);
    }
}
```

- [ ] **Step 2: Run planner tests to verify failure**

Run: `cargo test cypher::planner`

Expected: FAIL because `Plan` has no `returns` or `bound_variables`, and validation accepts unbound variables.

- [ ] **Step 3: Implement plan structure and validation**

Replace `src/cypher/planner.rs` with:

```rust
use std::collections::HashSet;

use crate::cypher::ast::{Pattern, ReturnItem};
use crate::cypher::ast::Query;
use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub pattern: Pattern,
    pub returns: Vec<ReturnItem>,
    pub bound_variables: Vec<String>,
}

pub fn plan(query: Query) -> Result<Plan> {
    let mut bound_variables = Vec::new();
    let mut seen = HashSet::new();
    push_binding(&mut bound_variables, &mut seen, &query.pattern.start.variable);
    for chain in &query.pattern.chains {
        push_binding(&mut bound_variables, &mut seen, &chain.relationship.variable);
        push_binding(&mut bound_variables, &mut seen, &chain.node.variable);
    }

    for item in &query.returns {
        let variable = match item {
            ReturnItem::Variable(variable) => variable,
            ReturnItem::Property { variable, .. } => variable,
        };
        if !seen.contains(variable) {
            return Err(Error::Validation(format!("unbound return variable {variable}")));
        }
    }

    Ok(Plan {
        pattern: query.pattern,
        returns: query.returns,
        bound_variables,
    })
}

fn push_binding(bindings: &mut Vec<String>, seen: &mut HashSet<String>, variable: &str) {
    if seen.insert(variable.to_string()) {
        bindings.push(variable.to_string());
    }
}

#[cfg(test)]
mod tests {
    use crate::cypher::parser::parse_query;
    use crate::cypher::planner::plan;
    use crate::error::Error;

    #[test]
    fn rejects_unbound_return_variable() {
        let query = parse_query("MATCH (n) RETURN m").expect("parse");
        let error = plan(query).expect_err("unbound variable");
        assert!(matches!(error, Error::Validation(message) if message.contains("m")));
    }

    #[test]
    fn accepts_bound_variables_and_property_projection() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN a, r.since, b").expect("parse");
        let plan = plan(query).expect("plan");
        assert_eq!(plan.returns.len(), 3);
        assert_eq!(plan.bound_variables, vec!["a".to_string(), "r".to_string(), "b".to_string()]);
    }
}
```

- [ ] **Step 4: Run planner tests**

Run: `cargo test cypher::planner`

Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/cypher/planner.rs
git commit -m "feat: validate query bindings"
```

## Task 6: Query Executor

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `src/value.rs`

- [ ] **Step 1: Write failing executor tests**

Replace `src/cypher/executor.rs` with:

```rust
use crate::api::{Params, QueryResult};
use crate::cypher::planner::Plan;
use crate::error::Result;
use crate::storage::Storage;

pub fn execute(_storage: &Storage, _plan: Plan, _params: &Params) -> Result<QueryResult> {
    unimplemented!("executor is implemented in this task")
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use crate::api::Params;
    use crate::cypher::parser::parse_query;
    use crate::cypher::planner::plan;
    use crate::cypher::executor::execute;
    use crate::storage::Storage;
    use crate::value::Value;

    fn storage() -> Storage {
        let dir = tempdir().expect("tempdir");
        let nodes = dir.path().join("nodes.jsonl");
        let relationships = dir.path().join("relationships.jsonl");
        fs::write(
            &nodes,
            r#"{"id":"1","labels":["Person"],"properties":{"name":"Alice"}}
{"id":"2","labels":["Person"],"properties":{"name":"Bob"}}
{"id":"3","labels":["Company"],"properties":{"name":"Acme"}}"#,
        )
        .expect("nodes");
        fs::write(
            &relationships,
            r#"{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{"since":2020}}
{"id":"11","start":"2","end":"3","type":"WORKS_AT","properties":{}}"#,
        )
        .expect("relationships");
        Storage::load(&nodes, &relationships).expect("load")
    }

    #[test]
    fn matches_directed_relationship_and_projects_properties() {
        let query = parse_query(
            "MATCH (a:Person {name: $name})-[r:KNOWS]->(b) RETURN a.name, r.since, b.name",
        )
        .expect("parse");
        let plan = plan(query).expect("plan");
        let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

        let result = execute(&storage(), plan, &params).expect("execute");

        assert_eq!(result.columns, vec!["a.name", "r.since", "b.name"]);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::String("Alice".to_string()),
                Value::Integer(2020),
                Value::String("Bob".to_string())
            ]
        );
    }

    #[test]
    fn matches_reverse_and_undirected_relationships() {
        let reverse = plan(parse_query("MATCH (b)<-[r:KNOWS]-(a) RETURN a.name, b.name").expect("parse"))
            .expect("plan");
        let reverse_result = execute(&storage(), reverse, &Params::new()).expect("execute");
        assert_eq!(reverse_result.rows.len(), 1);
        assert_eq!(
            reverse_result.rows[0].values,
            vec![Value::String("Alice".to_string()), Value::String("Bob".to_string())]
        );

        let undirected = plan(parse_query("MATCH (b)-[r:KNOWS]-(a) RETURN a.name, b.name").expect("parse"))
            .expect("plan");
        let undirected_result = execute(&storage(), undirected, &Params::new()).expect("execute");
        assert_eq!(undirected_result.rows.len(), 2);
    }
}
```

- [ ] **Step 2: Run executor tests to verify failure**

Run: `cargo test cypher::executor`

Expected: FAIL because executor is unimplemented and `Value::Node` / `Value::Relationship` entity conversion is incomplete.

- [ ] **Step 3: Add entity conversion helpers**

Append to `src/value.rs`:

```rust
impl NodeValue {
    pub fn new(id: String, labels: Vec<String>, properties: Properties) -> Self {
        Self { id, labels, properties }
    }
}

impl RelationshipValue {
    pub fn new(
        id: String,
        start: String,
        end: String,
        relationship_type: String,
        properties: Properties,
    ) -> Self {
        Self {
            id,
            start,
            end,
            r#type: relationship_type,
            properties,
        }
    }
}
```

- [ ] **Step 4: Implement executor**

Replace `src/cypher/executor.rs` with:

```rust
use std::collections::{BTreeMap, HashSet};

use crate::api::{Params, QueryResult, Record};
use crate::cypher::ast::{Direction, Expression, NodePattern, RelationshipPattern, ReturnItem};
use crate::cypher::planner::Plan;
use crate::error::{Error, Result};
use crate::storage::{NodeId, RelationshipId, Storage};
use crate::value::{NodeValue, RelationshipValue, Value};

#[derive(Clone, Debug, PartialEq)]
enum Binding {
    Node(NodeId),
    Relationship(RelationshipId),
}

type Row = BTreeMap<String, Binding>;

pub fn execute(storage: &Storage, plan: Plan, params: &Params) -> Result<QueryResult> {
    let mut rows = initial_rows(storage, &plan.pattern.start, params)?;

    for chain in &plan.pattern.chains {
        let mut expanded = Vec::new();
        for row in &rows {
            let current_node = match row.get(&chain.relationship_source_variable()) {
                Some(Binding::Node(node)) => *node,
                _ => return Err(Error::Execution("missing source node binding".to_string())),
            };
            expand_from_node(
                storage,
                row,
                current_node,
                &chain.relationship,
                &chain.node,
                params,
                &mut expanded,
            )?;
        }
        rows = expanded;
    }

    let columns = plan.returns.iter().map(return_column_name).collect::<Vec<_>>();
    let projected_rows = rows
        .iter()
        .map(|row| project_row(storage, row, &plan.returns))
        .collect::<Result<Vec<_>>>()?;

    Ok(QueryResult {
        columns,
        rows: projected_rows,
    })
}

trait ChainSource {
    fn relationship_source_variable(&self) -> String;
}

impl ChainSource for crate::cypher::ast::PatternChain {
    fn relationship_source_variable(&self) -> String {
        String::new()
    }
}
```

The code above intentionally does not compile because the chain source cannot be inferred from `PatternChain` alone.

- [ ] **Step 5: Fix AST shape for executable chains**

Modify `src/cypher/ast.rs` so `PatternChain` includes the left variable:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct PatternChain {
    pub left_variable: String,
    pub relationship: RelationshipPattern,
    pub node: NodePattern,
}
```

Modify `parse_pattern` in `src/cypher/parser.rs` to set `left_variable` while parsing:

```rust
fn parse_pattern(pair: Pair<Rule>) -> Result<Pattern> {
    let mut inner = pair.into_inner();
    let start = parse_node_pattern(
        inner
            .next()
            .ok_or_else(|| Error::Parse("missing start node".to_string()))?,
    )?;
    let mut left_variable = start.variable.clone();
    let mut chains = Vec::new();
    for chain_pair in inner {
        let mut chain = parse_pattern_chain(chain_pair)?;
        chain.left_variable = left_variable;
        left_variable = chain.node.variable.clone();
        chains.push(chain);
    }
    Ok(Pattern { start, chains })
}
```

Modify `parse_pattern_chain` in `src/cypher/parser.rs` so the constructed chain has an empty string immediately overwritten by `parse_pattern`:

```rust
Ok(PatternChain {
    left_variable: String::new(),
    relationship,
    node,
})
```

- [ ] **Step 6: Replace executor with compiling implementation**

Replace `src/cypher/executor.rs` with:

```rust
use std::collections::{BTreeMap, HashSet};

use crate::api::{Params, QueryResult, Record};
use crate::cypher::ast::{Direction, Expression, NodePattern, RelationshipPattern, ReturnItem};
use crate::cypher::planner::Plan;
use crate::error::{Error, Result};
use crate::storage::{NodeId, RelationshipId, Storage};
use crate::value::{NodeValue, RelationshipValue, Value};

#[derive(Clone, Debug, PartialEq)]
enum Binding {
    Node(NodeId),
    Relationship(RelationshipId),
}

type Row = BTreeMap<String, Binding>;

pub fn execute(storage: &Storage, plan: Plan, params: &Params) -> Result<QueryResult> {
    let mut rows = initial_rows(storage, &plan.pattern.start, params)?;

    for chain in &plan.pattern.chains {
        let mut expanded = Vec::new();
        for row in &rows {
            let current_node = match row.get(&chain.left_variable) {
                Some(Binding::Node(node)) => *node,
                _ => return Err(Error::Execution(format!("missing node binding {}", chain.left_variable))),
            };
            expand_from_node(
                storage,
                row,
                current_node,
                &chain.relationship,
                &chain.node,
                params,
                &mut expanded,
            )?;
        }
        rows = expanded;
    }

    let columns = plan.returns.iter().map(return_column_name).collect::<Vec<_>>();
    let projected_rows = rows
        .iter()
        .map(|row| project_row(storage, row, &plan.returns))
        .collect::<Result<Vec<_>>>()?;

    Ok(QueryResult {
        columns,
        rows: projected_rows,
    })
}

fn initial_rows(storage: &Storage, pattern: &NodePattern, params: &Params) -> Result<Vec<Row>> {
    let candidate_ids = if let Some(label) = &pattern.label {
        storage
            .nodes_with_label(label)
            .map(|ids| ids.to_vec())
            .unwrap_or_default()
    } else {
        storage.nodes().iter().map(|node| node.internal_id).collect()
    };

    let mut rows = Vec::new();
    for node_id in candidate_ids {
        let node = storage.node(node_id);
        if node_matches(node, pattern, params)? {
            let mut row = Row::new();
            row.insert(pattern.variable.clone(), Binding::Node(node_id));
            rows.push(row);
        }
    }
    Ok(rows)
}

fn expand_from_node(
    storage: &Storage,
    row: &Row,
    current_node: NodeId,
    relationship_pattern: &RelationshipPattern,
    node_pattern: &NodePattern,
    params: &Params,
    expanded: &mut Vec<Row>,
) -> Result<()> {
    let mut seen = HashSet::new();
    let candidates = match relationship_pattern.direction {
        Direction::Outgoing => storage.outgoing_relationships(current_node).to_vec(),
        Direction::Incoming => storage.incoming_relationships(current_node).to_vec(),
        Direction::Undirected => storage
            .outgoing_relationships(current_node)
            .iter()
            .chain(storage.incoming_relationships(current_node).iter())
            .copied()
            .collect(),
    };

    for relationship_id in candidates {
        if !seen.insert(relationship_id) {
            continue;
        }
        let relationship = storage.relationship(relationship_id);
        if !relationship_matches(relationship, relationship_pattern, params)? {
            continue;
        }
        let next_node = match relationship_pattern.direction {
            Direction::Outgoing => relationship.end,
            Direction::Incoming => relationship.start,
            Direction::Undirected if relationship.start == current_node => relationship.end,
            Direction::Undirected => relationship.start,
        };
        let node = storage.node(next_node);
        if !node_matches(node, node_pattern, params)? {
            continue;
        }
        let mut next_row = row.clone();
        next_row.insert(relationship_pattern.variable.clone(), Binding::Relationship(relationship_id));
        next_row.insert(node_pattern.variable.clone(), Binding::Node(next_node));
        expanded.push(next_row);
    }
    Ok(())
}

fn node_matches(node: &crate::storage::Node, pattern: &NodePattern, params: &Params) -> Result<bool> {
    if let Some(label) = &pattern.label {
        if !node.labels.iter().any(|existing| existing == label) {
            return Ok(false);
        }
    }
    properties_match(&node.properties, &pattern.properties, params)
}

fn relationship_matches(
    relationship: &crate::storage::Relationship,
    pattern: &RelationshipPattern,
    params: &Params,
) -> Result<bool> {
    if let Some(relationship_type) = &pattern.r#type {
        if &relationship.r#type != relationship_type {
            return Ok(false);
        }
    }
    properties_match(&relationship.properties, &pattern.properties, params)
}

fn properties_match(
    properties: &crate::value::Properties,
    predicates: &[crate::cypher::ast::PropertyPredicate],
    params: &Params,
) -> Result<bool> {
    for predicate in predicates {
        let expected = evaluate_expression(&predicate.value, params)?;
        if properties.get(&predicate.key) != Some(&expected) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn evaluate_expression(expression: &Expression, params: &Params) -> Result<Value> {
    match expression {
        Expression::Literal(value) => Ok(value.clone()),
        Expression::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing parameter ${name}"))),
    }
}

fn project_row(storage: &Storage, row: &Row, returns: &[ReturnItem]) -> Result<Record> {
    let values = returns
        .iter()
        .map(|item| project_item(storage, row, item))
        .collect::<Result<Vec<_>>>()?;
    Ok(Record { values })
}

fn project_item(storage: &Storage, row: &Row, item: &ReturnItem) -> Result<Value> {
    match item {
        ReturnItem::Variable(variable) => match row.get(variable) {
            Some(Binding::Node(node_id)) => {
                let node = storage.node(*node_id);
                Ok(Value::Node(NodeValue::new(
                    node.external_id.clone(),
                    node.labels.clone(),
                    node.properties.clone(),
                )))
            }
            Some(Binding::Relationship(relationship_id)) => {
                let relationship = storage.relationship(*relationship_id);
                let start = storage.node(relationship.start).external_id.clone();
                let end = storage.node(relationship.end).external_id.clone();
                Ok(Value::Relationship(RelationshipValue::new(
                    relationship.external_id.clone(),
                    start,
                    end,
                    relationship.r#type.clone(),
                    relationship.properties.clone(),
                )))
            }
            None => Err(Error::Validation(format!("unbound return variable {variable}"))),
        },
        ReturnItem::Property { variable, key } => match row.get(variable) {
            Some(Binding::Node(node_id)) => Ok(storage
                .node(*node_id)
                .properties
                .get(key)
                .cloned()
                .unwrap_or(Value::Null)),
            Some(Binding::Relationship(relationship_id)) => Ok(storage
                .relationship(*relationship_id)
                .properties
                .get(key)
                .cloned()
                .unwrap_or(Value::Null)),
            None => Err(Error::Validation(format!("unbound return variable {variable}"))),
        },
    }
}

fn return_column_name(item: &ReturnItem) -> String {
    match item {
        ReturnItem::Variable(variable) => variable.clone(),
        ReturnItem::Property { variable, key } => format!("{variable}.{key}"),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use tempfile::tempdir;

    use crate::api::Params;
    use crate::cypher::executor::execute;
    use crate::cypher::parser::parse_query;
    use crate::cypher::planner::plan;
    use crate::storage::Storage;
    use crate::value::Value;

    fn storage() -> Storage {
        let dir = tempdir().expect("tempdir");
        let nodes = dir.path().join("nodes.jsonl");
        let relationships = dir.path().join("relationships.jsonl");
        fs::write(
            &nodes,
            r#"{"id":"1","labels":["Person"],"properties":{"name":"Alice"}}
{"id":"2","labels":["Person"],"properties":{"name":"Bob"}}
{"id":"3","labels":["Company"],"properties":{"name":"Acme"}}"#,
        )
        .expect("nodes");
        fs::write(
            &relationships,
            r#"{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{"since":2020}}
{"id":"11","start":"2","end":"3","type":"WORKS_AT","properties":{}}"#,
        )
        .expect("relationships");
        Storage::load(&nodes, &relationships).expect("load")
    }

    #[test]
    fn matches_directed_relationship_and_projects_properties() {
        let query = parse_query(
            "MATCH (a:Person {name: $name})-[r:KNOWS]->(b) RETURN a.name, r.since, b.name",
        )
        .expect("parse");
        let plan = plan(query).expect("plan");
        let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

        let result = execute(&storage(), plan, &params).expect("execute");

        assert_eq!(result.columns, vec!["a.name", "r.since", "b.name"]);
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            vec![
                Value::String("Alice".to_string()),
                Value::Integer(2020),
                Value::String("Bob".to_string())
            ]
        );
    }

    #[test]
    fn matches_reverse_and_undirected_relationships() {
        let reverse = plan(parse_query("MATCH (b)<-[r:KNOWS]-(a) RETURN a.name, b.name").expect("parse"))
            .expect("plan");
        let reverse_result = execute(&storage(), reverse, &Params::new()).expect("execute");
        assert_eq!(reverse_result.rows.len(), 1);
        assert_eq!(
            reverse_result.rows[0].values,
            vec![Value::String("Alice".to_string()), Value::String("Bob".to_string())]
        );

        let undirected = plan(parse_query("MATCH (b)-[r:KNOWS]-(a) RETURN a.name, b.name").expect("parse"))
            .expect("plan");
        let undirected_result = execute(&storage(), undirected, &Params::new()).expect("execute");
        assert_eq!(undirected_result.rows.len(), 2);
    }
}
```

- [ ] **Step 7: Run executor tests**

Run: `cargo test cypher::executor`

Expected: PASS.

- [ ] **Step 8: Run parser and planner tests after AST change**

Run: `cargo test cypher`

Expected: PASS.

- [ ] **Step 9: Commit**

```bash
git add src/cypher/ast.rs src/cypher/parser.rs src/cypher/executor.rs src/value.rs
git commit -m "feat: execute minimal Cypher patterns"
```

## Task 7: Public Query API

**Files:**
- Modify: `src/api.rs`
- Test: `tests/query_api.rs`

- [ ] **Step 1: Write failing public API tests**

Create `tests/query_api.rs`:

```rust
use std::fs;

use littlegraph::{Error, Graph, Params, Value};
use tempfile::tempdir;

fn graph() -> Graph {
    let dir = tempdir().expect("tempdir");
    let nodes = dir.path().join("nodes.jsonl");
    let relationships = dir.path().join("relationships.jsonl");
    fs::write(
        &nodes,
        r#"{"id":"1","labels":["Person"],"properties":{"name":"Alice"}}
{"id":"2","labels":["Person"],"properties":{"name":"Bob"}}"#,
    )
    .expect("nodes");
    fs::write(
        &relationships,
        r#"{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{"since":2020}}"#,
    )
    .expect("relationships");
    Graph::load(&nodes, &relationships).expect("load")
}

#[test]
fn query_executes_match_return_through_public_api() {
    let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

    let result = graph()
        .query("MATCH (a:Person {name: $name})-[r:KNOWS]->(b) RETURN a.name, r.since, b.name", params)
        .expect("query");

    assert_eq!(result.columns, vec!["a.name", "r.since", "b.name"]);
    assert_eq!(
        result.rows[0].values,
        vec![
            Value::String("Alice".to_string()),
            Value::Integer(2020),
            Value::String("Bob".to_string())
        ]
    );
}

#[test]
fn query_rejects_write_statements_without_mutating_state() {
    let graph = graph();
    let error = graph.query("CREATE (n) RETURN n", Params::new()).expect_err("write rejected");
    assert!(matches!(error, Error::UnsupportedWriteQuery(message) if message.contains("CREATE")));

    let result = graph
        .query("MATCH (n:Person) RETURN n.name", Params::new())
        .expect("read still works");
    assert_eq!(result.rows.len(), 2);
}

#[test]
fn query_reports_unbound_return_variables() {
    let error = graph().query("MATCH (n) RETURN missing", Params::new()).expect_err("unbound");
    assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
}
```

- [ ] **Step 2: Run public API tests to verify failure**

Run: `cargo test --test query_api`

Expected: FAIL because `Graph::query` still returns an empty result.

- [ ] **Step 3: Wire parser, planner, executor through Graph::query**

Replace `src/api.rs` with:

```rust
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

#[derive(Clone, Debug)]
pub struct Graph {
    storage: Storage,
}

impl Graph {
    pub fn load(nodes_path: impl AsRef<Path>, relationships_path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            storage: Storage::load(nodes_path, relationships_path)?,
        })
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    pub fn query(&self, query: &str, params: Params) -> Result<QueryResult> {
        let ast = parse_query(query)?;
        let plan = plan(ast)?;
        execute(&self.storage, plan, &params)
    }
}
```

- [ ] **Step 4: Run public API tests**

Run: `cargo test --test query_api`

Expected: PASS.

- [ ] **Step 5: Run full test suite**

Run: `cargo test`

Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/api.rs tests/query_api.rs
git commit -m "feat: expose read query API"
```

## Task 8: Unsupported Feature Coverage And Final Verification

**Files:**
- Modify: `tests/query_api.rs`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Add unsupported read-feature tests**

Append to `tests/query_api.rs`:

```rust
#[test]
fn query_rejects_unsupported_read_features() {
    let graph = graph();
    for query in [
        "MATCH (n) WHERE n.name = 'Alice' RETURN n",
        "MATCH (n) RETURN n ORDER BY n.name",
        "MATCH (n) RETURN n LIMIT 1",
        "OPTIONAL MATCH (n) RETURN n",
        "MATCH (a)-[r*]->(b) RETURN r",
    ] {
        let error = graph.query(query, Params::new()).expect_err(query);
        assert!(matches!(error, Error::Parse(_) | Error::UnsupportedQueryFeature(_)));
    }
}
```

- [ ] **Step 2: Run unsupported feature tests**

Run: `cargo test --test query_api query_rejects_unsupported_read_features`

Expected: PASS if unsupported syntax produces parse errors. If `OPTIONAL MATCH` is parsed partially, update `parse_query` to reject `OPTIONAL`, `WHERE`, `ORDER`, `LIMIT`, and `*` with `UnsupportedQueryFeature`.

- [ ] **Step 3: Add explicit unsupported feature precheck if needed**

If Step 2 fails because unsupported syntax is not clearly rejected, add this precheck after the write precheck in `parse_query`:

```rust
let upper_query = input.to_uppercase();
for keyword in ["OPTIONAL MATCH", " WHERE ", " ORDER BY ", " LIMIT "] {
    if upper_query.contains(keyword) {
        return Err(Error::UnsupportedQueryFeature(keyword.trim().to_string()));
    }
}
if upper_query.contains("[R*") || upper_query.contains("[*") {
    return Err(Error::UnsupportedQueryFeature("variable-length path".to_string()));
}
```

- [ ] **Step 4: Run formatting**

Run: `cargo fmt`

Expected: command exits successfully with no output.

- [ ] **Step 5: Run final tests**

Run: `cargo test`

Expected: PASS for all unit and integration tests.

- [ ] **Step 6: Commit final coverage**

```bash
git add src/cypher/parser.rs tests/query_api.rs
git commit -m "test: cover unsupported Cypher features"
```

## Self-Review

Spec coverage:

- Rust library crate: Task 1.
- JSONL node and relationship loading: Task 3.
- Value model for supported property values: Task 2.
- Parser generator for one `MATCH` and one `RETURN`: Task 4.
- AST independent from parser generator: Task 4.
- Planner validation and simple linear plan: Task 5.
- Directed, reverse, and undirected execution: Task 6.
- Public `Graph::load` and `Graph::query`: Task 7.
- Unsupported writes and unsupported read features: Tasks 4, 7, and 8.
- Unit and integration tests: Tasks 2 through 8.
- `cargo fmt` and `cargo test`: Task 8.

Red-flag scan:

- No red-flag markers or unspecified implementation steps are present.
- Every task has exact files, commands, expected outcomes, and commit commands.

Type consistency:

- Public API uses `Graph`, `Params`, `QueryResult`, and `Record` consistently.
- Storage internal IDs are `NodeId` and `RelationshipId`.
- Entity result values use `Value::Node(NodeValue)` and `Value::Relationship(RelationshipValue)`.
- Parser output flows as `parse_query -> plan -> execute`.
