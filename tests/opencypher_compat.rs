use std::fs;

use littlegraph::{Graph, Params, Record, Value};

#[test]
fn supported_opencypher_scenarios_pass() {
    let dir = tempfile::tempdir().expect("temp dir");
    let graph_path = dir.path().join("graph.cyp");
    fs::write(
        &graph_path,
        r#"
CREATE (:User {id: 'alice', name: 'Alice', active: true});
CREATE (:User {id: 'bob', name: 'Bob', active: false});
CREATE (:User {id: 'carol', name: 'Carol'});
MATCH (a:User {id: 'alice'}), (b:User {id: 'bob'}) CREATE (a)-[:FRIEND {since: 2020}]->(b);
MATCH (b:User {id: 'bob'}), (c:User {id: 'carol'}) CREATE (b)-[:FRIEND {since: 2021}]->(c);
"#,
    )
    .expect("graph");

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
        let mut graph = Graph::load(&graph_path).expect("graph");
        let result = graph.query(query, Params::new()).expect(query);
        assert_eq!(result.rows, expected, "{query}");
    }
}
