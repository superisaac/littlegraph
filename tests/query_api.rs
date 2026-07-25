use std::fs;
use std::path::Path;

use littlegraph::{Error, Graph, Params, Record, Value};
use tempfile::TempDir;

#[test]
fn returns_static_expressions_and_parameters() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "RETURN 1 + 2 * 3 AS total, [1, $value] AS values, {ok: true} AS meta",
            Params::from([("value".to_string(), Value::Integer(4))]),
        )
        .expect("query");

    assert_eq!(result.columns, ["total", "values", "meta"]);
    assert_eq!(
        result.rows,
        [Record {
            values: vec![
                Value::Integer(7),
                Value::List(vec![Value::Integer(1), Value::Integer(4)]),
                Value::Map(std::collections::BTreeMap::from([(
                    "ok".to_string(),
                    Value::Boolean(true),
                )])),
            ],
        }]
    );
}

#[test]
fn matches_pattern_properties_and_outgoing_relationships() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: $name})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN b.name, r.since, b.missing",
            Params::from([("name".to_string(), Value::String("Alice".to_string()))]),
        )
        .expect("query");

    assert_eq!(result.columns, ["b.name", "r.since", "b.missing"]);
    assert_eq!(
        result.rows,
        [Record {
            values: vec![
                Value::String("Bob".to_string()),
                Value::Integer(2020),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn supports_incoming_and_undirected_relationships() {
    let fixture = Fixture::new();
    let incoming = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})<-[r:LIKES]-(b) RETURN b.name",
            Params::new(),
        )
        .expect("incoming query");
    let undirected = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Bob'})-[:KNOWS]-(b) RETURN b.name",
            Params::new(),
        )
        .expect("undirected query");

    assert_eq!(
        incoming.rows[0].values,
        [Value::String("Carol".to_string())]
    );
    assert_eq!(
        undirected.rows[0].values,
        [Value::String("Alice".to_string())]
    );
}

#[test]
fn filters_with_boolean_null_in_and_string_predicates() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             WHERE n.age IN [17, 30] AND n.name STARTS WITH $prefix AND n.deleted IS NULL \
             RETURN n.name ORDER BY n.name",
            Params::from([("prefix".to_string(), Value::String("A".to_string()))]),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        [Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn applies_distinct_order_skip_and_limit() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active SKIP 1 LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        [Record {
            values: vec![Value::Boolean(true)]
        }]
    );
}

#[test]
fn carries_values_through_with() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH n.name AS name WHERE name = 'Bob' RETURN name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, ["name"]);
    assert_eq!(
        result.rows,
        [Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn matches_multiple_patterns() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        [Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn rejects_unbound_variables() {
    let fixture = Fixture::new();
    let error = fixture
        .graph()
        .query("MATCH (n:Person) RETURN missing", Params::new())
        .expect_err("unbound variable");

    assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
}

#[test]
fn reports_cypher_rs_parse_errors() {
    let fixture = Fixture::new();
    let error = fixture
        .graph()
        .query("CREATE (n:Person)", Params::new())
        .expect_err("unsupported syntax");

    assert!(matches!(error, Error::Parse(message) if message.contains("parse error")));
}

struct Fixture {
    _dir: TempDir,
    nodes_path: std::path::PathBuf,
    relationships_path: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("create temp dir");
        let nodes_path = dir.path().join("nodes.jsonl");
        let relationships_path = dir.path().join("relationships.jsonl");
        write(
            &nodes_path,
            [
                r#"{"id":"alice","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}"#,
                r#"{"id":"bob","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}"#,
                r#"{"id":"carol","labels":["Person"],"properties":{"name":"Carol","age":41}}"#,
            ],
        );
        write(
            &relationships_path,
            [
                r#"{"id":"knows-1","start":"alice","end":"bob","type":"KNOWS","properties":{"since":2020}}"#,
                r#"{"id":"likes-1","start":"carol","end":"alice","type":"LIKES","properties":{"reason":"mentor"}}"#,
            ],
        );
        Self {
            _dir: dir,
            nodes_path,
            relationships_path,
        }
    }

    fn graph(&self) -> Graph {
        Graph::load(&self.nodes_path, &self.relationships_path).expect("load graph")
    }
}

fn write(path: &Path, lines: impl IntoIterator<Item = &'static str>) {
    fs::write(path, lines.into_iter().collect::<Vec<_>>().join("\n")).expect("write fixture");
}
