use std::io::Write;
use std::process::{Command, Output, Stdio};

use littlegraph_core::{Graph, Params, Value};

fn run_script(database: &std::path::Path, script: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
        .arg("load")
        .arg(database)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start littlegraph");
    child
        .stdin
        .take()
        .expect("child stdin")
        .write_all(script.as_bytes())
        .expect("write script");
    child.wait_with_output().expect("wait for littlegraph")
}

#[test]
fn piped_script_commits_as_one_transaction_without_directives() {
    let home = tempfile::tempdir().unwrap();
    let database = home.path().join("data/databases/neo4j");
    let output = run_script(
        &database,
        concat!(
            "CREATE (:PipedScript {name: 'first'});\n",
            "CREATE (:PipedScript {name: 'second'});\n",
        ),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let mut graph = Graph::open_neo4j(&database).unwrap();
    let result = graph
        .query(
            "MATCH (n:PipedScript) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .unwrap();
    assert_eq!(
        result
            .rows
            .into_iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        [
            Value::String("first".to_owned()),
            Value::String("second".to_owned())
        ]
    );
}

#[test]
fn piped_script_query_error_rolls_back_entire_script() {
    let home = tempfile::tempdir().unwrap();
    let database = home.path().join("data/databases/neo4j");
    let output = run_script(
        &database,
        "CREATE (:FailedPipedScript);\ndefinitely not Cypher;\n",
    );
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("stdin statement 2 (line 2)"));

    let mut graph = Graph::open_neo4j(&database).unwrap();
    assert!(graph
        .query("MATCH (n:FailedPipedScript) RETURN n", Params::new())
        .unwrap()
        .rows
        .is_empty());
}
