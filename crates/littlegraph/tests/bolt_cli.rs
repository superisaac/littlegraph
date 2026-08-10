#![cfg(unix)]

use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use littlegraph_core::{Graph, Neo4jStorage};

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
    ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_littlegraph"))
            .args(["serve", database.to_str().unwrap(), "--bolt", "127.0.0.1:0"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    )
}

fn wait_until_listening(child: &mut ChildGuard) -> String {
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
        if line.contains("Bolt server listening on 127.0.0.1:") {
            child.0.stderr = Some(reader.into_inner());
            return output;
        }
    }
    panic!("server did not report readiness: {output}");
}

fn signal_and_wait(child: &mut ChildGuard, signal: libc::c_int) {
    let result = unsafe { libc::kill(child.0.id() as libc::pid_t, signal) };
    assert_eq!(result, 0);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "server exited with {status}");
            return;
        }
        assert!(
            Instant::now() < deadline,
            "server did not stop after signal"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn port_zero_signal_shutdown_and_lock_release() {
    for signal in [libc::SIGINT, libc::SIGTERM] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        let mut child = spawn_server(&database);
        let startup = wait_until_listening(&mut child);
        let address = startup
            .lines()
            .find_map(|line| line.strip_prefix("Bolt server listening on "))
            .unwrap();
        assert_ne!(address.parse::<std::net::SocketAddr>().unwrap().port(), 0);

        signal_and_wait(&mut child, signal);
        Graph::open_neo4j_writable(&database).unwrap();
    }
}

#[test]
fn bind_failure_has_nonzero_exit_code() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("neo4j");
    Neo4jStorage::initialize_if_empty(&database).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
        .args([
            "serve",
            database.to_str().unwrap(),
            "--bolt",
            &address.to_string(),
        ])
        .output()
        .unwrap();

    assert!(!output.status.success());
    let mut diagnostics = String::from_utf8_lossy(&output.stderr).into_owned();
    if diagnostics.is_empty() {
        diagnostics = String::from_utf8_lossy(&output.stdout).into_owned();
    }
    assert!(
        diagnostics.contains("Address already in use"),
        "unexpected diagnostics: {diagnostics}"
    );
}

#[test]
fn invalid_arguments_have_nonzero_exit_code() {
    let output = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
        .args(["serve", "database", "--bolt", "not-an-address"])
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
        .wait_with_output()
        .unwrap();
    assert!(!output.status.success());
    let diagnostics = String::from_utf8_lossy(&output.stderr);
    assert!(diagnostics.contains("invalid value 'not-an-address'"));
    assert!(diagnostics.contains("--bolt <HOST:PORT>"));
}

#[test]
fn invalid_bolt_auth_file_has_nonzero_exit_code_without_echoing_contents() {
    for (contents, expected) in [
        ("", "at least one credential"),
        ("missing-separator\n", "line 1 must use the format"),
        ("alice:password\n", "line 1 must use the format"),
        ("write:alice:password\n", "line 1 access must be"),
        ("rw:alice:\n", "line 1 password must not be empty"),
        (
            "rw:alice:one\nro:alice:two\n",
            "line 2 username is duplicated",
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        let auth_file = directory.path().join("auth.txt");
        std::fs::write(&auth_file, contents).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_littlegraph"))
            .args([
                "serve",
                database.to_str().unwrap(),
                "--bolt",
                "127.0.0.1:0",
                "--bolt-auth-file",
                auth_file.to_str().unwrap(),
            ])
            .output()
            .unwrap();

        assert!(!output.status.success());
        let diagnostics = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostics.contains(expected), "{diagnostics}");
        if !contents.trim().is_empty() {
            assert!(!diagnostics.contains(contents.trim()), "{diagnostics}");
        }
    }
}
