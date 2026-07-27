use std::fs;

use littlegraph::{Error, Graph, Neo4jStoreError, Params, Record, Value};
use tempfile::TempDir;

#[test]
fn loads_cypher_files_with_multiple_statements() {
    let dir = tempfile::tempdir().expect("temp dir");
    let graph_path = dir.path().join("graph.cyp");
    fs::write(
        &graph_path,
        "CREATE (:Note {text: 'first; note'}); CREATE (:Note {text: 'second'})",
    )
    .expect("write graph");

    let mut graph = Graph::load(&graph_path).expect("load graph");
    let result = graph
        .query(
            "MATCH (n:Note) RETURN n.text ORDER BY n.text",
            Params::new(),
        )
        .expect("query notes");

    assert_eq!(
        result.rows,
        [
            Record {
                values: vec![Value::String("first; note".to_string())]
            },
            Record {
                values: vec![Value::String("second".to_string())]
            }
        ]
    );
}

#[test]
fn reports_the_failing_cypher_file_statement() {
    let dir = tempfile::tempdir().expect("temp dir");
    let graph_path = dir.path().join("graph.cyp");
    fs::write(&graph_path, "CREATE (:Note); INVALID QUERY;").expect("write graph");

    let error = Graph::load(&graph_path).expect_err("invalid graph file");
    assert!(matches!(
        error,
        Error::Parse(message)
            if message.contains(&graph_path.display().to_string())
                && message.contains("statement 2")
    ));
}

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
fn unwinds_lists_and_matches_after_unwind() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let values = graph
        .query(
            "UNWIND [3, 1, 2] AS value RETURN value ORDER BY value",
            Params::new(),
        )
        .expect("unwind values");
    let names = graph
        .query(
            "UNWIND ['Alice', 'Carol'] AS name \
             MATCH (n:Person {name: name}) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("match after unwind");

    assert_eq!(
        values.rows,
        [
            Record {
                values: vec![Value::Integer(1)]
            },
            Record {
                values: vec![Value::Integer(2)]
            },
            Record {
                values: vec![Value::Integer(3)]
            },
        ]
    );
    assert_eq!(
        names.rows,
        [
            Record {
                values: vec![Value::String("Alice".to_string())]
            },
            Record {
                values: vec![Value::String("Carol".to_string())]
            },
        ]
    );
}

#[test]
fn creates_and_merges_nodes() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let created = graph
        .query(
            "CREATE (n:Person {name: 'Dave', age: 22}) RETURN n.name, n.age",
            Params::new(),
        )
        .expect("create node");
    let first_merge = graph
        .query(
            "MERGE (n:Person {name: 'Eve'}) \
             ON CREATE SET n.created = true ON MATCH SET n.seen = true \
             RETURN n.created, n.seen",
            Params::new(),
        )
        .expect("merge new node");
    let second_merge = graph
        .query(
            "MERGE (n:Person {name: 'Eve'}) \
             ON CREATE SET n.created = true ON MATCH SET n.seen = true \
             RETURN n.created, n.seen",
            Params::new(),
        )
        .expect("merge existing node");

    assert_eq!(
        created.rows[0].values,
        [Value::String("Dave".to_string()), Value::Integer(22)]
    );
    assert_eq!(
        first_merge.rows[0].values,
        [Value::Boolean(true), Value::Null]
    );
    assert_eq!(
        second_merge.rows[0].values,
        [Value::Boolean(true), Value::Boolean(true)]
    );
}

#[test]
fn creates_and_merges_relationships() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let created = graph
        .query(
            "MATCH (a:Person {name: 'Bob'}) MATCH (b:Person {name: 'Carol'}) \
             CREATE (a)-[r:KNOWS {since: 2025}]->(b) RETURN r.since",
            Params::new(),
        )
        .expect("create relationship");
    let merged = graph
        .query(
            "MATCH (a:Person {name: 'Bob'}) MATCH (b:Person {name: 'Carol'}) \
             MERGE (a)-[r:KNOWS {since: 2025}]->(b) RETURN r.since",
            Params::new(),
        )
        .expect("merge relationship");

    assert_eq!(created.rows[0].values, [Value::Integer(2025)]);
    assert_eq!(merged.rows[0].values, [Value::Integer(2025)]);
}

#[test]
fn sets_and_removes_properties_and_labels() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let updated = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.age = 31, n:Employee RETURN n.age",
            Params::new(),
        )
        .expect("set property and label");
    graph
        .query(
            "MATCH (n:Employee {name: 'Alice'}) REMOVE n.age, n:Employee",
            Params::new(),
        )
        .expect("remove property and label");
    let after_remove = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age",
            Params::new(),
        )
        .expect("query removed property");
    let employee = graph
        .query(
            "MATCH (n:Employee {name: 'Alice'}) RETURN n.name",
            Params::new(),
        )
        .expect("query removed label");

    assert_eq!(updated.rows[0].values, [Value::Integer(31)]);
    assert_eq!(after_remove.rows[0].values, [Value::Null]);
    assert!(employee.rows.is_empty());
}

#[test]
fn rolls_back_a_write_statement_when_a_later_item_fails() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let error = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n.age = 99, n = 1",
            Params::new(),
        )
        .expect_err("invalid property replacement");
    assert!(matches!(error, Error::Validation(_)));

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age",
            Params::new(),
        )
        .expect("query rolled back node");
    assert_eq!(result.rows[0].values, [Value::Integer(30)]);
}

#[test]
fn writable_neo4j_open_validates_the_database_path() {
    let error = Graph::open_neo4j_writable("unused")
        .expect_err("missing Neo4j database should be rejected");

    assert!(matches!(
        error,
        Error::Neo4jStore(Neo4jStoreError::DatabaseLock { .. })
    ));
}

#[test]
fn merges_and_replaces_property_maps() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let merged = graph
        .query(
            "MATCH (n:Person {name: 'Bob'}) \
             SET n += {score: 7, active: null} RETURN n.score, n.active",
            Params::new(),
        )
        .expect("merge properties");
    let replaced = graph
        .query(
            "MATCH (n:Person {name: 'Bob'}) \
             SET n = {name: 'Bob', score: 8} RETURN n.score, n.age",
            Params::new(),
        )
        .expect("replace properties");

    assert_eq!(merged.rows[0].values, [Value::Integer(7), Value::Null]);
    assert_eq!(replaced.rows[0].values, [Value::Integer(8), Value::Null]);
}

#[test]
fn deletes_matched_entities() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    graph
        .query(
            "CREATE (n:Person {name: 'Dave'}) RETURN n.name",
            Params::new(),
        )
        .expect("create node");
    graph
        .query("MATCH (n:Person {name: 'Dave'}) DELETE n", Params::new())
        .expect("delete node");
    let result = graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) RETURN n.name",
            Params::new(),
        )
        .expect("query deleted node");
    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) DETACH DELETE n",
            Params::new(),
        )
        .expect("detach delete node");
    let detached = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.name",
            Params::new(),
        )
        .expect("query detach deleted node");

    assert!(result.rows.is_empty());
    assert!(detached.rows.is_empty());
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
        .query("MATCH (", Params::new())
        .expect_err("unsupported syntax");

    assert!(matches!(error, Error::Parse(message) if message.contains("parse error")));
}

struct Fixture {
    _dir: TempDir,
    graph_path: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("create temp dir");
        let graph_path = dir.path().join("graph.cyp");
        fs::write(
            &graph_path,
            r#"
CREATE (:Person {id: 'alice', name: 'Alice', age: 30, active: true});
CREATE (:Person {id: 'bob', name: 'Bob', age: 17, active: true});
CREATE (:Person {id: 'carol', name: 'Carol', age: 41});
MATCH (a:Person {id: 'alice'}), (b:Person {id: 'bob'}) CREATE (a)-[:KNOWS {since: 2020}]->(b);
MATCH (c:Person {id: 'carol'}), (a:Person {id: 'alice'}) CREATE (c)-[:LIKES {reason: 'mentor'}]->(a);
"#,
        )
        .expect("write fixture");
        Self {
            _dir: dir,
            graph_path,
        }
    }

    fn graph(&self) -> Graph {
        Graph::load(&self.graph_path).expect("load graph")
    }
}
