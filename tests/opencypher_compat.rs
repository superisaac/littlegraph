use std::fs;

use littlegraph::{Graph, Params, Record, Value};

#[test]
fn supported_opencypher_scenarios_pass() {
    let dir = tempfile::tempdir().expect("temp dir");
    let nodes = dir.path().join("nodes.jsonl");
    let relationships = dir.path().join("relationships.jsonl");
    fs::write(
        &nodes,
        [
            r#"{"id":"alice","labels":["User"],"properties":{"name":"Alice","active":true}}"#,
            r#"{"id":"bob","labels":["User"],"properties":{"name":"Bob","active":false}}"#,
            r#"{"id":"carol","labels":["User"],"properties":{"name":"Carol"}}"#,
        ]
        .join("\n"),
    )
    .expect("nodes");
    fs::write(
        &relationships,
        [
            r#"{"id":"friend-1","start":"alice","end":"bob","type":"FRIEND","properties":{"since":2020}}"#,
            r#"{"id":"friend-2","start":"bob","end":"carol","type":"FRIEND","properties":{"since":2021}}"#,
        ]
        .join("\n"),
    )
    .expect("relationships");

    let scenarios = [
        (
            "MATCH (n:User {name: 'Alice'}) RETURN n.name",
            vec![Record {
                values: vec![Value::String("Alice".to_string())],
            }],
        ),
        (
            "MATCH (a:User {name: 'Alice'})-[:FRIEND]->(b:User) RETURN b.name",
            vec![Record {
                values: vec![Value::String("Bob".to_string())],
            }],
        ),
        (
            "MATCH (n:User) WHERE n.active = false RETURN n.name",
            vec![Record {
                values: vec![Value::String("Bob".to_string())],
            }],
        ),
    ];

    for (query, expected) in scenarios {
        let mut graph = Graph::load(&nodes, &relationships).expect("graph");
        let result = graph.query(query, Params::new()).expect(query);
        assert_eq!(result.rows, expected, "{query}");
    }
}
