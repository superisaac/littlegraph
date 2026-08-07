# Bolt Protocol Implementation Plan

## 1. Purpose

Add a new `crates/bolt` workspace member that implements the Neo4j Bolt wire
protocol and expose it through the CLI as:

```text
littlegraph serve <neo4j-database-dir> --bolt <host:port>
```

For example:

```text
littlegraph serve ./data/neo4j --bolt 127.0.0.1:7687
```

The first release targets ordinary Neo4j drivers using a direct `bolt://`
connection. The protocol crate must remain independent of CLI parsing so it
can also be embedded by another Rust application.

TLS was added after the initial release. It is enabled with
`--tls-cert <certfile>` and optionally `--tls-ca <cafile>`. The certificate file
is a PEM bundle containing the server certificate chain and private key. When
configured, the listener requires TLS before the Bolt handshake.

This document records both the original implementation plan and the completed
initial-release contract. The `littlegraph-bolt` crate, CLI command, hardening
tests, fuzz targets, and official-driver smoke suites are implemented.

The server must be implemented in Rust using Tokio. Tokio provides the async
TCP listener and streams, connection tasks, bounded channels, timeouts, signal
handling, and coordinated shutdown. The blocking littlegraph database API is
isolated from Tokio's async I/O workers as described below.

### 1.1 Implementation status

The initial Bolt 5.4 release described by this plan is complete. The
implementation includes:

- bounded handshake, chunk framing, PackStream decoding, and response writes;
- optional TLS with startup-time PEM validation, private-CA chains, handshake
  timeouts, and TLS-required listeners;
- the explicit Bolt 5.4 state machine, including all request/state pairs,
  failure recovery, RESET, LOGOFF, GOODBYE, and result multiplexing by query ID;
- optional auth-file username/password authentication using Bolt Basic Auth,
  with constant-time credential comparison and terminal authentication
  failures;
- retained auto-commit and explicit database transactions with rollback on
  reset, disconnect, half-close, shutdown, timeout, and cancellation;
- configurable connection, authentication, transaction, query memory,
  workspace, journal, record, cursor, and retained-result limits;
- real TCP coverage for fragmentation, coalescing, multiple chunks, NOOPs,
  slow reads and writes, half-close, admission control, and graceful shutdown;
- process-level CLI coverage for port zero, bind failure, SIGINT, SIGTERM,
  exit status, and database lock release;
- four cargo-fuzz targets for handshake, chunks, PackStream, and request
  message decoding; and
- pinned smoke suites for Neo4j JavaScript driver 6.2.0, Java driver 6.0.1,
  and Python driver 6.2.0 over direct `bolt://` connections, including native
  node and relationship decoding with element identities. Single-server
  routing through `neo4j://` from an operating-system-assigned listener port
  is also verified.

The verification snapshot on 2026-08-07 passed `cargo fmt`, workspace Clippy
with all targets and features and warnings denied, and all workspace tests.
The workspace reported 433 passing tests and 23 intentionally ignored fixture
or long-running tests. Four bounded fuzz runs processed 12,120,843 inputs
without a crash. Reproducible driver instructions and version manifests live
under `interop/`.

The items in section 3.2 and the follow-up roadmap remain deliberately
deferred; completing this plan does not imply support for them.

## 2. Neo4j Reference Sources

Use the vendored Neo4j implementation as the behavioral reference. In
particular:

- `vendors/neo4j/community/bolt/src/main/java/org/neo4j/bolt/negotiation` for
  the handshake and version selection;
- `vendors/neo4j/community/bolt/src/main/java/org/neo4j/packstream` for chunk
  framing and PackStream encoding;
- `vendors/neo4j/community/bolt/src/main/java/org/neo4j/bolt/protocol/v54` for
  the initial protocol version;
- `vendors/neo4j/community/bolt/src/main/java/org/neo4j/bolt/protocol/common/message`
  and `vendors/neo4j/community/bolt-messages` for message signatures and
  fields;
- `vendors/neo4j/community/bolt/src/main/java/org/neo4j/bolt/fsm` and
  `protocol/common/fsm` for state transitions, failure, `RESET`, and result
  streaming;
- `vendors/neo4j/community/community-it/bolt-it` for interoperability and
  malformed-input test cases.

Do not copy GPL-licensed source into the Rust crate. Reimplement the documented
wire behavior and use the vendored source and tests as a compatibility oracle.

## 3. Initial Compatibility Contract

### 3.1 Included in the first release

- Bolt 5.4 over plaintext TCP, or TLS-over-TCP when TLS is configured.
- The legacy 20-byte handshake, including version ranges, selecting exactly
  Bolt 5.4 or returning version `0.0` when no proposal matches.
- PackStream primitives needed by littlegraph: null, booleans, signed
  integers, floats, UTF-8 strings, lists, maps, and structures.
- Bolt chunk framing, multi-chunk messages, zero-length message terminators,
  and idle NOOP chunks.
- `HELLO`, `LOGON`, `LOGOFF`, `GOODBYE`, `RESET`, `RUN`, `PULL`, `DISCARD`,
  `BEGIN`, `COMMIT`, `ROLLBACK`, and `ROUTE`.
- `SUCCESS`, `RECORD`, `IGNORED`, and `FAILURE` responses.
- Auto-commit queries and one explicit transaction per connection.
- `PULL {n, qid}` and `DISCARD {n, qid}` over materialized results, including
  `has_more` metadata.
- Node, relationship, unbound-relationship, and path result structures in the
  Bolt 5.4 layout.
- Direct connections from at least the official Neo4j Java, Python, and
  JavaScript drivers with encryption disabled, using either an explicit
  no-auth token or configured Basic Auth credentials.
- `ROUTE` returns a single-server routing table using the configured advertised
  Bolt address, so `neo4j://` can be tested without claiming cluster support.

### 3.2 Explicitly deferred

- WebSocket, Unix-domain sockets, HTTP discovery, and the PROXY protocol.
- Optional plaintext and TLS on the same listener, mutual TLS, encrypted
  private keys, certificate reload, and revocation checking.
- Persistent users, roles, authorization, impersonation, credential rotation,
  and bearer authentication. Fixed Basic Auth is only enabled when the server
  is configured with `--bolt-auth-file`.
- Bolt 4.x, other Bolt 5.x revisions, Bolt 6.x, the modern v2 handshake, and
  negotiated capabilities. Version-specific codecs must make adding them
  possible without branching throughout the session logic.
- Server-side routing, clustering, bookmarks with causal guarantees, database
  selection, and multiple databases. An absent database or the configured
  default database is accepted; any other `db` value fails clearly.
- Telemetry collection. A telemetry request may receive a successful no-op
  response if required by the 5.4 state machine, but no data is retained.
- Notifications, GQL status objects, query plans/profiles, transaction
  metadata, and detailed query statistics until the core query API exposes
  them.
- PackStream bytes, temporal, spatial, vector, and other value types that are
  not represented by `littlegraph_core::Value`. Unsupported parameter
  structures return a client error; the decoder must never reinterpret them.
- True incremental query execution. `QueryResult` currently materializes all
  rows, so Bolt flow control limits network emission and retained cursors but
  does not reduce query execution memory.

## 4. Crate and Public API Shape

Add `crates/bolt` with package name `littlegraph-bolt`, and add it to the root
workspace. Keep its modules small and protocol-oriented:

```text
crates/bolt/
  src/
    lib.rs          public server configuration and entry point
    server.rs       listener, admission limits, shutdown, connection tasks
    connection.rs   per-connection lifecycle
    handshake.rs    preamble and version negotiation
    chunk.rs        Bolt message framing
    packstream.rs   bounded PackStream reader/writer
    message.rs      typed request and response messages
    state.rs        Bolt 5.4 session state machine
    value.rs        littlegraph value/PackStream structure conversion
    error.rs        protocol, client, database, and I/O errors
```

The public API should be narrow and asynchronous at the network boundary. A
representative shape is:

```rust,ignore
pub struct BoltServerConfig {
    pub listen_addr: SocketAddr,
    pub advertised_addr: SocketAddr,
    pub database_path: PathBuf,
    pub tls: Option<BoltTlsConfig>,
    pub limits: BoltLimits,
}

pub struct BoltServer { /* private */ }

impl BoltServer {
    pub async fn bind(config: BoltServerConfig) -> Result<Self>;
    pub fn local_addr(&self) -> Result<SocketAddr>;
    pub async fn serve(self, shutdown: CancellationToken) -> Result<()>;
}
```

Binding must happen before `serve` reports startup success. `local_addr` is
required for tests using port zero. Shutdown stops accepting clients, asks
active sessions to stop, rolls back explicit transactions, and waits for them
within a documented grace period. Use Tokio's `TcpListener`, `TcpStream`, task,
time, signal, synchronization, and I/O facilities; use `tokio-util`'s
`CancellationToken` if it avoids a project-local equivalent.

## 5. Execution and Concurrency Model

`Graph` and its borrowed `Transaction` are intentionally thread-confined.
`Neo4jWritableStorage` already coordinates multiple writable graph instances
inside one process and uses MVCC conflict validation. Preserve those rules:

1. A Tokio accept loop admits connections through a `Semaphore`-backed
   connection limit and spawns one async protocol task per admitted socket.
2. The async task owns the handshake, framing, PackStream, Bolt state, result
   cursor, socket backpressure, and connection timeouts.
3. Each connection also gets one bounded blocking database worker. It opens
   its own `Graph::open_neo4j_writable` and receives typed database commands
   through a bounded channel. Use a deliberately bounded `spawn_blocking`
   design or a managed database thread pool; never execute parsing, planning,
   storage reads, or commits on a Tokio async I/O worker.
4. Never place `Transaction<'_>` behind `unsafe`, extend its lifetime, or send
   it through a channel. The database worker uses a nested transaction loop so
   the borrowed transaction never becomes a field in a self-referential
   graph/session struct and never leaves its worker thread.
5. Both auto-commit and explicit Bolt queries use `Graph::transaction_with_options`
   and call `Transaction::query`, `commit`, or `rollback` inside the worker.
   The async protocol task tells the worker when a result has been fully
   consumed or discarded. Do not use `Graph::query` for Bolt auto-commit
   because it commits before the client consumes the result.
6. A disconnect, `GOODBYE`, server shutdown, or unrecoverable protocol error
   closes the command channel or sends an explicit rollback command; worker
   teardown drops any remaining transaction and therefore rolls it back.

Opening a full graph and reserving blocking execution capacity per connection
has a memory and thread cost. The initial server must therefore have
conservative defaults for maximum connections, database workers,
per-connection message bytes, pending result bytes/rows, transaction duration,
and query memory. The database command and response channels must be bounded.
Measure this model before considering a shared execution actor or an owned
transaction API in `littlegraph-core`.

Do not hold an explicit transaction while waiting indefinitely for the next
network message. Apply an idle transaction timeout using
`TransactionOptions`, and close or reset expired sessions after rollback.

## 6. Wire Layers

### 6.0 TLS transport

- TLS is negotiated before any Bolt bytes are read or written.
- `--tls-cert` points to a PEM bundle containing the leaf certificate,
  intermediate certificates, and one unencrypted PKCS#1, PKCS#8, or SEC1
  private key. Its presence makes TLS required for every connection.
- `--tls-ca` optionally appends one or more private-CA certificates to the
  server chain. It is intended for privately issued or self-managed
  certificates; it is not a client trust store and does not enable mTLS.
- Certificate and key files are parsed and validated before the listener
  reports readiness. TLS handshakes use the configured handshake timeout.
- Plaintext Bolt traffic sent to a TLS listener receives no Bolt response and
  is closed after the TLS implementation emits any applicable alert.

### 6.1 Handshake

- Read exactly the magic preamble `0x6060_B017` and four 32-bit version
  proposals in network byte order.
- Decode proposals as major, minor, and range bytes using Neo4j's
  `ProtocolVersion` rules.
- Respect proposal order and select 5.4 when a single proposal or range covers
  it.
- Reject an invalid preamble by closing without a Bolt response.
- Write the selected four-byte version, or four zero bytes and close when no
  version is supported.
- Bound handshake time and reject HTTP/WebSocket input rather than trying to
  interpret it as Bolt.

### 6.2 Chunk framing

- Parse two-byte big-endian chunk lengths and concatenate chunks until a zero
  chunk terminates the message.
- Treat a zero chunk without accumulated payload as a NOOP.
- Support partial socket reads and multiple framed messages in one read.
- Split outbound messages into configurable chunks no larger than `u16::MAX`.
- Enforce maximum message and chunk-count limits before allocation. Truncated
  frames, overflow, or limit violations close the connection after any
  protocol response that can still be encoded safely.

### 6.3 PackStream

Implement a cursor-based decoder and writer with checked lengths and nesting
depth. Use typed parsing, not byte slicing in message handlers. Unit tests must
cover every marker boundary, including tiny/8/16/32-bit strings, lists and
maps, all integer widths, malformed UTF-8, duplicate map keys, truncated
values, excessive nesting, and oversized declared lengths.

Keep raw `PackValue` separate from `littlegraph_core::Value`. Conversion to
query parameters accepts only the core-supported subset and produces a
structured client error that includes the field path.

## 7. Messages and State Machine

Model the Neo4j states explicitly rather than allowing each handler to mutate
ad hoc flags:

```text
Handshake -> Negotiation -> Authentication -> Ready
                                           -> AutoCommitStreaming -> Ready
                                           -> InTransaction       -> Ready
Any recoverable request failure -> Failed -> RESET -> Ready
GOODBYE or fatal error -> Closed
```

The exact transition table, legal message signatures, struct arities, and
metadata fields must be derived from the Bolt 5.4 classes in `vendors/neo4j`.
Important behavior includes:

- `HELLO` validates the user agent and returns `server`, `connection_id`, and
  authentication hints appropriate to the configured authentication mode.
- `LOGON` accepts `scheme: "none"` when authentication is disabled, or the
  configured username and password with `scheme: "basic"` when enabled.
  Authentication failures return `Neo.ClientError.Security.Unauthorized` and
  close the connection. `LOGOFF` returns to authentication.
- `RUN` validates metadata (`db`, access mode, timeout, bookmarks, and
  unsupported impersonation/notification options), executes the query in a
  retained transaction, stores a cursor, and returns field names.
- A new `RUN` is illegal while the prior result is not consumed or discarded,
  except where Bolt 5.4 explicitly permits a distinct query ID.
- `PULL` emits at most `n` records followed by `SUCCESS`; `n = -1` means all
  remaining records. Other negative values fail. `DISCARD` advances by the
  same rules without sending records.
- Completing or fully discarding an auto-commit cursor commits its retained
  transaction and returns to `Ready`. Disconnect, `RESET`, timeout, or an
  encoding/write failure before the final stream summary rolls it back.
  Explicit transactions remain in `InTransaction` until commit or rollback.
- `RESET` discards cursors, rolls back an active transaction, clears the failed
  state, and returns `SUCCESS`.
- While failed, ordinary requests receive `IGNORED`; `RESET` and `GOODBYE`
  retain their protocol-defined behavior.
- `COMMIT` and `ROLLBACK` consume the transaction. Do not invent bookmarks
  until the storage layer exposes a durable, restart-stable commit identity.

Because core results are materialized, the cursor should own `QueryResult` and
an index. Add a configurable retained-result limit and fail the query before
`RUN SUCCESS` if its encoded or conservatively estimated size is too large.

## 8. Value and Entity Mapping

Scalar, list, and map conversion is direct, with recursive size and depth
checks. Entity conversion requires a small core API change before the Bolt
encoder is correct:

- `NodeValue` currently exposes an external string ID but not the numeric
  Neo4j node record ID required by the Bolt node structure.
- `RelationshipValue` likewise lacks its numeric relationship, start-node, and
  end-node record IDs.
- Extend the core result entity values with stable numeric record identities
  while retaining the existing external IDs as Bolt element IDs. Populate
  these fields at every projection site and add core regression tests.
- Convert unsigned storage IDs to Bolt `i64` with checked conversion. An ID
  outside the representable range is an execution error, never a wraparound.
- Encode paths as distinct node and unbound-relationship arrays plus the Bolt
  traversal index sequence. Validate that every relationship endpoint belongs
  to the path and preserve direction.

Do not generate legacy IDs by hashing external IDs and do not send `-1`
placeholders. Both approaches break driver identity semantics.

## 9. Errors, Limits, and Observability

Define a stable mapping from littlegraph errors to Neo4j status codes. At
minimum distinguish syntax/validation errors, unsupported features, invalid
arguments, transaction rollback-only/conflict/timeout/cancellation/resource
limits, database unavailable, and internal errors. Client-visible messages
must not expose filesystem paths, debug dumps, credentials, or Rust backtraces.

Classify failures as:

- request failures: send `FAILURE` and enter `Failed`;
- protocol violations or malformed PackStream: send a protocol failure only
  when safe, then close;
- I/O failures and `GOODBYE`: close;
- database failures: rollback the current transaction and either enter
  `Failed` or close when the graph cannot continue safely.

Server defaults must bound connections, database workers, handshake time,
unauthenticated time,
idle time, transaction time, inbound message bytes, nesting depth, collection
items, retained rows/bytes, outbound buffered bytes, and query/transaction
workspace resources. Apply TCP backpressure by awaiting Tokio socket readiness
and pausing record emission; never queue an unbounded response.

Use a lightweight logging facade rather than writing from the library to
stdout. Include connection IDs and peer addresses, but redact authentication
metadata and query parameters. The CLI owns human-readable startup and
shutdown messages.

## 10. CLI Integration

Extend the current manual argument parser with a `Serve` variant:

```text
littlegraph serve <neo4j-database-dir> --bolt <host:port>
```

Accept `--bolt` before or after the database path, reject duplicates and
unknown options, resolve the address before opening the database, and report
invalid host/port values without panicking. The serve path must:

1. initialize an empty Neo4j store using the existing rule;
2. validate that a writable graph can be opened before advertising readiness;
3. bind the listener and print the actual listening address;
4. run on the Tokio runtime until an interrupt/termination signal or a fatal
   listener error;
5. stop accepting connections, drain sessions, and ensure transactions roll
   back before process exit.

Refactor CLI parsing tests around the new variant but leave `repl` and `load`
behavior unchanged. `crates/littlegraph` depends on `littlegraph-bolt`; the
protocol crate depends on `littlegraph-core` and must not depend on the binary
crate.

## 11. Implementation Phases

### Phase 1: Protocol foundations

- Scaffold `littlegraph-bolt` and its error/configuration API.
- Implement bounded handshake, chunk codec, and PackStream primitive codec.
- Add golden byte tests taken from the corresponding Neo4j test fixtures and
  property/fuzz tests for arbitrary fragmented input.

Exit criterion: a socket test negotiates 5.4 and round-trips typed messages;
malformed input cannot panic or allocate beyond configured limits.

### Phase 2: Messages and state machine without storage

- Add typed Bolt 5.4 messages and response encoders.
- Implement the explicit transition table against a fake query engine.
- Cover success, ignored, reset, goodbye, illegal transitions, cursor paging,
  and pipelined request sequences.

Exit criterion: state-machine conformance tests match the relevant Neo4j 5.4
test sequences without opening a database.

### Phase 3: Core entity identity and database adapter

- Add numeric record identities to core result entities.
- Implement parameter/result conversion and error/status mapping.
- Connect auto-commit and explicit transaction operations to a graph owned by
  one connection task.
- Enforce database, result, query, and transaction limits.

Exit criterion: socket-level tests create, read, update, rollback, commit, and
return scalar/entity/path values against a temporary Neo4j store.

### Phase 4: Server lifecycle and CLI

- Add listener admission control, connection IDs, timeouts, shutdown, and
  advertised-address handling.
- Add the Tokio runtime, `littlegraph serve ... --bolt ...`, async signal
  handling, usage text, and CLI tests.
- Verify concurrent sessions, MVCC conflicts, disconnect rollback, and clean
  database lock release.

Exit criterion: the command starts on an ephemeral or fixed port, rejects a
  second process opening the same store as required by current storage rules,
  and shuts down without leaving an active transaction or journal.

### Phase 5: Driver interoperability and hardening

- Run Java, Python, and JavaScript official-driver matrices using direct Bolt,
  both no authentication and Basic Auth, plaintext, auto-commit, managed
  explicit transactions, parameters, paging, reset-after-failure, and
  concurrent clients.
- Add selected cases from Neo4j `bolt-it`, especially handshake ranges,
  malformed messages, state violations, and streaming.
- Add cargo-fuzz targets for handshake, chunks, PackStream, and message decode;
  run long fragmented-I/O and slow-client tests.
- Document supported protocol/version/authentication/value behavior for users.

Exit criterion: all workspace tests pass, the three driver smoke suites pass,
and fuzzing finds no panic, unbounded allocation, or state-machine escape in
the agreed run window.

## 12. Test Matrix

The implementation should include:

- unit tests for every codec boundary and message signature;
- state-table tests for every legal and illegal message in every state;
- TCP tests with one-byte fragmentation, coalesced messages, multiple chunks,
  NOOPs, half-close, abrupt disconnect, and slow reads/writes;
- transaction tests for auto-commit, explicit commit/rollback, rollback-only,
  timeout, reset, disconnect, shutdown, and MVCC conflict;
- value tests for nested parameters, numeric boundaries, entity identity,
  relationship direction, and paths;
- resource tests for every configured limit and backpressure path;
- CLI parsing, bind failure, port-zero, signal shutdown, and exit-code tests;
- TLS certificate/key validation, private-CA chains, encrypted Bolt negotiation,
  plaintext rejection on TLS listeners, and TLS handshake shutdown tests;
- compatibility tests using official drivers, with driver versions pinned in
  a test manifest for reproducibility.

Run at least `cargo fmt --check`, `cargo clippy --workspace --all-targets
-- -D warnings`, and `cargo test --workspace`. Interoperability suites may be a
separate opt-in job when their language runtimes are not available locally.

## 13. Completion Criteria

The first Bolt release is complete when:

1. `littlegraph serve <dir> --bolt <host:port>` starts and stops predictably.
2. A supported official driver negotiates Bolt 5.4 with no auth or configured
   Basic Auth and can execute parameterized read and write queries.
3. Auto-commit and explicit commit/rollback preserve littlegraph transaction
   semantics, including rollback on disconnect and reset.
4. Results page correctly through `PULL`/`DISCARD` and encode all currently
   supported littlegraph values, including correct Neo4j record and element
   identities for graph entities and paths.
5. Unsupported versions, authentication schemes, databases, metadata, value
   types, and illegal state transitions fail explicitly and consistently.
6. Malformed or adversarial traffic is bounded and cannot panic the server,
   grow memory without limit, leak a database lock, or leave a transaction
   active.
7. Existing `repl`, `load`, core storage, transaction, and Neo4j
   interoperability tests remain green.

## 14. Follow-up Roadmap

After the initial contract is stable, add features independently in this
order: persistent users and authorization; additional Bolt 5.x and 4.4
compatibility; true streaming execution in core;
durable bookmarks and richer summary metadata; then Bolt 6.x and modern
handshake capabilities. Each protocol version must have its own conformance
matrix rather than being advertised because its messages happen to decode.
