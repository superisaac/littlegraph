#![cfg(unix)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn spawn_server(database: &Path) -> ChildGuard {
    let auth_file = database.parent().unwrap().join("mcp-auth.txt");
    std::fs::write(
        &auth_file,
        "rw::process-test-token\nrw:writer:write-secret\nro:reader:read-secret\n",
    )
    .unwrap();
    ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_littlegraph"))
            .args([
                "serve",
                database.to_str().unwrap(),
                "--mcp",
                "127.0.0.1:0",
                "--mcp-auth-file",
                auth_file.to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    )
}

fn wait_for_address(child: &mut ChildGuard) -> SocketAddr {
    let stderr = child.0.stderr.take().unwrap();
    let mut reader = BufReader::new(stderr);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut output = String::new();
    while Instant::now() < deadline {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        output.push_str(&line);
        if let Some(address) = line.strip_prefix("MCP server listening on ") {
            child.0.stderr = Some(reader.into_inner());
            return address.trim().parse().unwrap();
        }
    }
    panic!("server did not report MCP readiness: {output}");
}

fn request(
    address: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(address).unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMCP-Protocol-Version: 2025-03-26\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    )
    .unwrap();
    if let Some(token) = token {
        write!(stream, "Authorization: Bearer {token}\r\n").unwrap();
    }
    write!(stream, "\r\n{body}").unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let head = std::str::from_utf8(&response[..separator]).unwrap();
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, response[separator + 4..].to_vec())
}

fn basic_request(
    address: SocketAddr,
    method: &str,
    path: &str,
    credentials: &str,
    body: &str,
) -> (u16, Vec<u8>) {
    let mut stream = TcpStream::connect(address).unwrap();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Basic {credentials}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nMCP-Protocol-Version: 2025-03-26\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).unwrap();
    let separator = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let head = std::str::from_utf8(&response[..separator]).unwrap();
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    (status, response[separator + 4..].to_vec())
}

fn terminate_and_wait(child: &mut ChildGuard) {
    let result = unsafe { libc::kill(child.0.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(result, 0);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "server exited with {status}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not stop after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn serves_authenticated_mcp_and_releases_the_database() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("neo4j");
    let mut child = spawn_server(&database);
    let address = wait_for_address(&mut child);
    assert_ne!(address.port(), 0);

    let (status, body) = request(address, "GET", "/healthz", None, "");
    assert_eq!(status, 200);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        serde_json::json!({"status": "ok"})
    );

    let initialize = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"littlegraph-test","version":"1"}}}"#;
    assert_eq!(request(address, "POST", "/mcp", None, initialize).0, 401);
    assert_eq!(
        request(address, "POST", "/mcp", Some("wrong-token"), initialize).0,
        401
    );
    let (status, body) = request(
        address,
        "POST",
        "/mcp",
        Some("process-test-token"),
        initialize,
    );
    assert_eq!(
        status,
        200,
        "unexpected response: {}",
        String::from_utf8_lossy(&body)
    );
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["result"]["serverInfo"]["name"], "neo4j-mcp");

    let (status, _) = basic_request(
        address,
        "POST",
        "/mcp",
        "d3JpdGVyOndyaXRlLXNlY3JldA==",
        initialize,
    );
    assert_eq!(status, 200);

    let list = r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#;
    let (status, body) = request(address, "POST", "/mcp", Some("process-test-token"), list);
    assert_eq!(status, 200);
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let names = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["get-schema", "read-cypher", "write-cypher"]);

    let write_call = r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"write-cypher","arguments":{"query":"CREATE (n:Person {name: $name}) RETURN n.name AS name","params":{"name":"Alice"}}}}"#;
    let (_, body) = request(
        address,
        "POST",
        "/mcp",
        Some("process-test-token"),
        write_call,
    );
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["result"]["isError"], false);
    let rows: serde_json::Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(rows, serde_json::json!([{"name": "Alice"}]));

    let read_call = r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"read-cypher","arguments":{"query":"MATCH (n:Person) RETURN n.name AS name","params":{}}}}"#;
    let (_, body) = request(
        address,
        "POST",
        "/mcp",
        Some("process-test-token"),
        read_call,
    );
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["result"]["isError"], false);
    let rows: serde_json::Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(rows, serde_json::json!([{"name": "Alice"}]));

    let rejected_write = r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"read-cypher","arguments":{"query":"CREATE (:Rejected)","params":{}}}}"#;
    let (_, body) = request(
        address,
        "POST",
        "/mcp",
        Some("process-test-token"),
        rejected_write,
    );
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["result"]["isError"], true);
    assert!(body["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("read-cypher can only run read-only Cypher statements"));

    let (_, body) = basic_request(
        address,
        "POST",
        "/mcp",
        "cmVhZGVyOnJlYWQtc2VjcmV0",
        write_call,
    );
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["result"]["isError"], true);
    assert!(body["result"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .contains("read-only"));

    let schema_call = r#"{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get-schema","arguments":{}}}"#;
    let (_, body) = request(
        address,
        "POST",
        "/mcp",
        Some("process-test-token"),
        schema_call,
    );
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["result"]["isError"], false, "schema response: {body}");
    let schema: serde_json::Value =
        serde_json::from_str(body["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    let person = schema
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["key"] == "Person")
        .expect("Person schema entry");
    assert_eq!(person["value"]["properties"]["name"], "STRING");

    terminate_and_wait(&mut child);
    littlegraph_core::Graph::open_neo4j_writable(&database).unwrap();
}

#[test]
fn rejects_mcp_auth_file_without_listener_and_old_bearer_option() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("neo4j");
    let without_listener = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
        .args([
            "serve",
            database.to_str().unwrap(),
            "--bolt",
            "127.0.0.1:0",
            "--mcp-auth-file",
            "auth.txt",
        ])
        .output()
        .unwrap();
    assert!(!without_listener.status.success());

    let old_option = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
        .args([
            "serve",
            database.to_str().unwrap(),
            "--mcp",
            "127.0.0.1:0",
            "--mcp-bearer-token",
            "secret-token",
        ])
        .output()
        .unwrap();
    assert!(!old_option.status.success());
    assert!(String::from_utf8_lossy(&old_option.stderr).contains("unexpected argument"));

    let invalid_auth = directory.path().join("invalid-mcp-auth.txt");
    let secret = "secret-that-must-not-be-logged";
    std::fs::write(&invalid_auth, format!("invalid:alice:{secret}\n")).unwrap();
    let invalid = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
        .args([
            "serve",
            database.to_str().unwrap(),
            "--mcp",
            "127.0.0.1:0",
            "--mcp-auth-file",
            invalid_auth.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!invalid.status.success());
    let diagnostics = String::from_utf8_lossy(&invalid.stderr);
    assert!(diagnostics.contains("access must be `rw` or `ro`"));
    assert!(!diagnostics.contains(secret));
}
