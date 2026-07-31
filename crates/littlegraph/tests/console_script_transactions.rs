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
fn piped_scripts_honor_transaction_boundaries() {
    let home = tempfile::tempdir().unwrap();
    let database = home.path().join("data/databases/neo4j");
    let output = run_script(
        &database,
        concat!(
            ":begin\n",
            "CREATE (:PipedScript {name: 'kept'});\n",
            ":commit\n",
            ":begin\n",
            "CREATE (:PipedScript {name: 'discarded'});\n",
            ":rollback\n",
        ),
    );
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let mut graph = Graph::open_neo4j(&database).unwrap();
    let result = graph
        .query("MATCH (n:PipedScript) RETURN n.name", Params::new())
        .unwrap();
    assert_eq!(result.rows[0].values, [Value::String("kept".to_owned())]);
}

#[test]
fn piped_script_eof_rolls_back_and_returns_failure() {
    let home = tempfile::tempdir().unwrap();
    let database = home.path().join("data/databases/neo4j");
    let output = run_script(&database, ":begin\nCREATE (:IncompletePipedScript);\n");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr)
        .contains("transaction reaches end of script without :commit or :rollback"));

    let mut graph = Graph::open_neo4j(&database).unwrap();
    assert!(graph
        .query("MATCH (n:IncompletePipedScript) RETURN n", Params::new())
        .unwrap()
        .rows
        .is_empty());
}
