# Neo4j Query API Implementation Plan

## 1. Purpose

Add a new `crates/query-api` workspace member that implements Neo4j's HTTP
Query API v2 for littlegraph. Expose it through the existing server command:

```text
littlegraph serve <neo4j-database-dir> \
  [--bolt <host:port>] \
  [--query <host:port>] \
  [--query-auth-file <path>] \
  [--tls-cert <certfile>] \
  [--tls-ca <cafile>]
```

`--bolt` and `--query` are individually optional, but at least one must be
provided. This supports Bolt-only, Query-API-only, and combined listeners. In
the combined mode, both listeners use the same Neo4j store.

littlegraph has one database. The Query API database name is therefore fixed
to `self`, and the only exposed root is:

```text
/db/self/query/v2
```

Requests using another database name must not be silently redirected to
`self`; they receive `404 Not Found`.

All implementation and documentation must be independently written in Rust
and English. The GPL-licensed vendored Neo4j source is a behavioral oracle, not
source to copy or mechanically translate.

### 1.1 Implementation status

The initial implementation described by this plan was completed on
2026-08-07. It includes the five fixed-`self` endpoints, auto-commit and
explicit transactions, plain and typed JSON, JSON Lines, optional bearer
authentication, shared CLI TLS settings, coordinated Bolt/HTTP lifecycle,
bounded requests/results/transactions, and process-level CLI coverage.

The compatibility limitations documented below remain deliberate: the core
engine does not yet expose causal bookmarks, counters, notifications, query
plans, profiles, GQL status objects, or temporal/spatial/vector value types.
The server rejects inputs requiring unsupported semantics and does not
fabricate response metadata.

## 2. Neo4j Reference Sources

Use Neo4j `2026.06.0` in `vendors/neo4j` as the compatibility reference:

- `community/server/src/main/java/org/neo4j/server/queryapi/QueryResource.java`
  for paths, methods, request validation, status codes, and content types;
- `community/server/src/main/java/org/neo4j/server/queryapi/QueryController.java`
  for auto-commit and explicit-transaction behavior;
- `community/server/src/main/java/org/neo4j/server/queryapi/request` for request
  fields and plain/typed parameter decoding;
- `community/server/src/main/java/org/neo4j/server/queryapi/response` for JSON,
  JSON Lines, typed values, transaction metadata, and error bodies;
- `community/server/src/main/java/org/neo4j/server/queryapi/tx` for transaction
  ownership, leasing, expiration, and cleanup;
- `community/server/src/main/java/org/neo4j/server/queryapi/exception` and
  `response/error` for Neo4j error codes and HTTP mappings; and
- `community/community-it/query-api-it` for end-to-end compatibility cases,
  especially parameter, typed-value, authentication, error, timeout, and
  transaction tests.

Derive focused littlegraph tests from the observable assertions in those
sources. Do not run or port the entire Neo4j test suite.

## 3. HTTP Compatibility Contract

### 3.1 Endpoints

Implement these routes exactly:

| Method | Path | Behavior | Success status |
| --- | --- | --- | --- |
| `POST` | `/db/self/query/v2` | Execute and commit one auto-commit query | `202 Accepted` |
| `POST` | `/db/self/query/v2/tx` | Begin a transaction, optionally running a statement | `202 Accepted` |
| `POST` | `/db/self/query/v2/tx/{txId}` | Run a statement or extend an open transaction | `202 Accepted` |
| `POST` | `/db/self/query/v2/tx/{txId}/commit` | Optionally run a statement, then commit | `202 Accepted` |
| `DELETE` | `/db/self/query/v2/tx/{txId}` | Roll back and remove a transaction | `200 OK` |

An auto-commit request requires a non-empty `statement`. Beginning a
transaction, continuing one, or committing one may omit `statement`, matching
Neo4j's transaction lifecycle behavior. A statement failure closes and rolls
back its explicit transaction; the transaction ID cannot be reused afterward.

Return `404` for an unknown, expired, completed, rolled-back, or wrong-database
transaction. Concurrent use of one transaction returns a Neo4j-compatible
client error rather than queuing two HTTP operations on it.

### 3.2 Request model

Model the Neo4j request fields with strict, bounded Serde decoding:

```text
statement, parameters, includeCounters, accessMode, maxExecutionTime,
bookmarks, impersonatedUser, txType, txMetadata
```

The initial behavior is:

- `statement` and `parameters` are fully supported for all
  `littlegraph_core::Value` parameter variants;
- `maxExecutionTime` is converted from seconds into a bounded
  `TransactionOptions` deadline;
- `accessMode` accepts Neo4j's `READ` and `WRITE` spellings. It is carried into
  transaction execution, where `READ` rejects statements and procedures that
  may write, but it does not claim cluster routing;
- absent or empty `bookmarks` are accepted. Non-empty bookmarks are rejected
  with a clear client error until littlegraph exposes causal bookmark state;
- absent `impersonatedUser`, `txType`, and `txMetadata` are accepted. Values
  that require unsupported impersonation or transaction semantics are
  rejected rather than ignored;
- `includeCounters` is accepted, but `counters` is omitted until core exposes
  trustworthy query statistics; and
- unknown JSON fields are ignored to retain Neo4j client forward
  compatibility, while wrong field types and unsupported values return
  `400 Bad Request`.

Set request body, nesting, collection, string, and parameter limits before
deserializing an untrusted body. A body over the configured limit receives
`413 Payload Too Large`.

### 3.3 Content negotiation and values

Support Neo4j's current Query API media types for the value types littlegraph
can represent:

- `application/json`;
- `application/vnd.neo4j.query` and
  `application/vnd.neo4j.query.v1.0`;
- `application/vnd.neo4j.query.v1.1`;
- `application/jsonl`; and
- the v1.0 and v1.1 typed JSON Lines variants.

Select request decoding from `Content-Type` and response encoding from
`Accept`, including media type parameters and wildcards. Return `415` for an
unsupported request type and `406` when none of the requested response types
is supported. Keep JSON field/event ordering deterministic for fixtures.

Plain JSON responses use Neo4j's top-level `data`, `bookmarks`,
`notifications`, `counters`, `queryPlan`, `profiledQueryPlan`, `transaction`,
and `errors` vocabulary, emitting only fields for which information exists.
`data` contains `fields` and row-major `values`. JSON Lines uses Neo4j's
`Header`, `Record`, `Summary`, and `Error` events.

Implement independent encoders for null, booleans, signed integers, finite
floats, strings, lists, maps, nodes, relationships, and paths. Match Neo4j's
plain and typed graph-value shapes, element IDs, labels, relationship type,
endpoints, and properties. Reject non-finite floats and values outside the
supported Query API model without emitting invalid JSON. Temporal, spatial,
byte-array, vector, duration, and point support is deferred until those types
exist in `littlegraph_core::Value`.

Core currently materializes `QueryResult`. The first Query API implementation
may therefore serialize a bounded materialized result, but it must enforce row
and byte retention limits. JSON Lines must not claim incremental database
execution; it only changes the HTTP representation.

### 3.4 Errors and status codes

Centralize errors as:

```json
{"errors":[{"code":"Neo.ClientError.Request.Invalid","message":"..."}]}
```

Map littlegraph parse, planning, argument, transaction, timeout,
cancellation, conflict, resource-limit, database, and internal errors to
stable Neo4j codes and HTTP statuses. Validate syntax and request errors before
starting the response so they return `400`. Preserve Neo4j's observable `202`
status when an execution error is represented in an otherwise accepted query
response. Unexpected internal details must be logged server-side and replaced
with a stable public message.

Do not fabricate bookmarks, counters, notifications, query plans, profiles,
GQL status objects, or Neo4j features that the core engine cannot provide.
Record these omissions as compatibility limitations in crate documentation
and tests.

## 4. Authentication

`--query-auth-file` configures Query API authentication only and requires
`--query`. It does not change Bolt authentication. Each line uses
`<rw|ro>:<user>:<password>`; usernames may be empty and passwords may contain
colons.

- With no configured file, Query API authentication is disabled and requests
  may omit `Authorization`.
- With a configured file, accept HTTP Basic credentials or a Bearer credential.
  Bearer treats its token as the password for the empty username.
- Enforce the matched entry's read-only or read-write permission for
  auto-commit and explicit transactions.
- Compare credentials in constant time. Never log, format through `Debug`, or
  include configured credentials in errors.
- A missing or incorrect credential returns `401 Unauthorized`, a
  `WWW-Authenticate: Basic realm="Neo4j", Bearer realm="Neo4j"` header, and a Neo4j-shaped
  `Neo.ClientError.Security.Unauthorized` body.
- A malformed or unsupported authorization header returns `400 Bad Request`
  with `Neo.ClientError.Request.InvalidFormat`.
- Authenticate before JSON parsing and transaction lookup so unauthorized
  callers cannot probe transaction IDs or consume query parsing resources.

Wrap the credentials in a redacted type inside the query-api crate. CLI tests
must use synthetic values and diagnostics must never echo them.

## 5. Crate and Public API

Add `crates/query-api` to the root workspace with package name
`littlegraph-query-api`. Keep the crate independent of CLI parsing and Bolt
protocol internals. A proposed layout is:

```text
crates/query-api/
  Cargo.toml
  src/
    lib.rs          public configuration, limits, TLS, and server API
    server.rs       listener, router, admission control, shutdown
    auth.rs         bearer parsing and constant-time comparison
    request.rs      bounded request models and parameter conversion
    response.rs     JSON/JSONL envelopes and content negotiation
    value.rs        plain and typed Query API value encoders
    transaction.rs  transaction registry, leases, workers, expiration
    database.rs     blocking core adapter and error mapping
    error.rs        public/server errors and Neo4j HTTP errors
```

Use Tokio for the async listener and lifecycle, Axum for HTTP routing and body
handling, Serde/serde_json for structured data, and Rustls for TLS. Keep
network and protocol dependencies local to this crate. The representative
public API is:

```rust,ignore
pub struct QueryApiServerConfig {
    pub listen_addr: SocketAddr,
    pub database_path: PathBuf,
    pub auth: Option<QueryApiAuth>,
    pub tls: Option<QueryApiTlsConfig>,
    pub limits: QueryApiLimits,
}

pub struct QueryApiServer { /* private */ }

impl QueryApiServer {
    pub async fn bind(config: QueryApiServerConfig) -> Result<Self>;
    pub fn local_addr(&self) -> Result<SocketAddr>;
    pub async fn serve(self, shutdown: CancellationToken) -> Result<()>;
}
```

`bind` validates configuration, database access, bearer token, TLS material,
and listener binding before readiness is reported. Port zero must be supported
for tests. `QueryApiLimits` supplies conservative defaults for concurrent
requests, body size, value depth/items, result rows/bytes, open transactions,
transaction idle timeout, query timeout, database channel capacity, query
memory, transaction workspace/records/journal, TLS handshake timeout, and
shutdown grace period.

The CLI maps the same `--tls-cert` and `--tls-ca` paths into both
`BoltTlsConfig` and `QueryApiTlsConfig`. Query API follows the existing Bolt
semantics: the certificate file contains the certificate chain and one
unencrypted private key; the optional CA file is appended to the presented
chain and does not enable mutual TLS. When `--tls-cert` is present, both
listeners require TLS. Validate each server's TLS configuration before
printing either readiness line. Avoid making `query-api` depend on `bolt`
solely to reuse private TLS loading code; extract a shared crate only if later
maintenance demonstrates enough common server infrastructure to justify it.

## 6. Database and Transaction Model

The async HTTP runtime must never execute blocking Cypher or storage work.
Follow the safe lifetime pattern already proven by `crates/bolt`:

1. Auto-commit requests run in bounded `spawn_blocking` work. A worker opens
   its own `Graph::open_neo4j_writable`, starts a transaction with bounded
   `TransactionOptions`, executes and materializes the result, builds the
   bounded response representation, and commits only on success. Any error or
   cancelled response path rolls back by dropping or explicitly rolling back
   the transaction.
2. Each explicit HTTP transaction owns one blocking worker and a bounded
   command channel. The worker opens its own `Graph`, creates a borrowed
   `Transaction<'_>`, and holds it only inside a nested worker loop. Never use
   `unsafe`, extend the transaction lifetime, or move it to an async task.
3. The async registry stores opaque transaction IDs and worker handles, never
   `Graph` or `Transaction`. A nonblocking lease flag detects concurrent
   access. Secure random, URL-safe IDs are collision-checked before insertion.
4. Begin/run/commit/rollback commands carry typed requests and oneshot
   responses. A failed send, dropped response, worker panic, timeout, or query
   failure removes the entry and rolls back.
5. Each successful transaction response includes Neo4j-shaped `transaction`
   metadata with the opaque `id` and an RFC 3339 `expires` value. Activity
   extends the idle deadline. A cleanup task expires and rolls back idle
   transactions without scanning under a long-held registry lock.
6. Shutdown stops admission, cancels active queries, rolls back every explicit
   transaction, closes workers, and waits only for the configured grace
   period. Forced task abortion must not leave a committed half-operation.

Opening multiple `Graph` instances is intentional: the current core storage
coordinates same-process writable instances with MVCC conflict validation,
and Bolt already uses one graph per connection. Verify mixed Bolt/HTTP
conflicts and visibility in integration tests instead of introducing a global
`Graph` mutex.

## 7. CLI and Process Lifecycle

Extend `CliCommand::Serve` with:

```rust,ignore
bolt_addr: Option<SocketAddr>,
query_addr: Option<SocketAddr>,
query_auth_file: Option<Box<PathBuf>>,
```

Use the existing `resolve_address` parser for `--query`. Clap must reject an
invalid address, a duplicate option, no listener option, and
`--query-auth-file` without `--query`. Help text uses the exact names
`--bolt <HOST:PORT>`, `--query <HOST:PORT>`, and
`--query-auth-file <PATH>`.

Refactor `run_server` into coordinated multi-listener startup:

1. Validate the store and construct both configurations.
2. Bind and validate Bolt and, when configured, Query API before spawning
   either serve loop or reporting readiness.
3. Install one signal handler and one shared Tokio cancellation token.
4. Print the existing Bolt readiness line and a separate
   `Query API server listening on <address>[ with TLS]` line.
5. Run both servers concurrently. If either server returns unexpectedly,
   cancel its sibling, drain both, and return the original failure so the
   process exits nonzero.
6. On `SIGINT` or `SIGTERM`, cancel both, roll back active transactions, await
   both grace periods, and release database files and sockets before exiting
   successfully.

A partial bind failure must not leave a background listener alive or print a
misleading ready message. Keep Bolt-only output and shutdown behavior stable
for existing callers and tests.

## 8. Implementation Sequence

1. Add the workspace member, dependencies, public configuration, validation,
   limits, cancellation, TLS loading, and an empty health-tested router.
2. Implement content negotiation, bounded request parsing, bearer middleware,
   Neo4j-shaped errors, and the fixed `self` route set.
3. Implement JSON value conversion and auto-commit execution, including
   parameters, timeouts, result limits, graph values, and error mapping.
4. Implement typed JSON v1.0/v1.1 and JSON Lines encoders using shared semantic
   response types so representations cannot drift.
5. Implement the explicit transaction worker, registry, leases, expiry,
   commit/rollback paths, cancellation, and shutdown cleanup.
6. Add `--query` and `--query-auth-file`, reuse the TLS CLI settings, and
   coordinate atomic bind, readiness, failure propagation, and shutdown with
   Bolt.
7. Add Neo4j-derived compatibility fixtures, real HTTP/TLS tests, mixed
   Bolt/Query API storage tests, CLI process tests, documentation, and final
   hardening.

Each step should leave focused tests passing. Do not postpone all lifecycle,
limit, and failure-path tests until the final step.

## 9. Verification

### 9.1 Query API crate tests

- Route only `self`; reject other database names and malformed transaction
  IDs without information leakage.
- Cover every method/path combination, missing/empty statements, begin without
  a statement, continue-as-keepalive, commit with/without a statement,
  rollback, unknown IDs, expired IDs, concurrent access, and ID collision
  retry.
- Verify plain JSON, typed v1.0/v1.1, JSON Lines, nested parameters, all
  supported scalar/container/graph/path values, media type parameters,
  wildcards, `406`, `415`, invalid JSON, depth/items/body limits, and retained
  result limits.
- Verify the exact bearer behavior for disabled auth, missing, malformed,
  non-Bearer, wrong, and correct credentials; assert the token is absent from
  logs and errors.
- Verify TLS certificate-chain/key validation, private CA presentation,
  plaintext rejection on a TLS listener, handshake timeout, port zero, bind
  failure, connection admission, slow clients, cancellation, and graceful
  drain.
- Verify error bodies, codes, messages, and status distinctions for request,
  syntax, runtime, timeout, cancellation, conflict, resource, not-found, and
  internal failures.

### 9.2 Cross-crate and CLI tests

- Extend parser tests for option ordering, requirements, duplicates, invalid
  addresses, TLS combinations, and redacted bearer secrets.
- Add process tests for Query API readiness, real auto-commit HTTP requests,
  bearer authentication, TLS, occupied Query API ports, server-task failure,
  `SIGINT`, `SIGTERM`, nonzero failures, transaction rollback, and database
  lock release.
- Start Bolt and Query API together, write through each protocol, observe the
  committed data through the other, and verify concurrent write conflicts do
  not corrupt storage.
- Preserve all existing Bolt protocol, TLS, driver interoperability, and CLI
  tests unchanged except for necessary construction of the new optional CLI
  fields.

### 9.3 Final commands

Run at minimum:

```text
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test -p littlegraph-query-api
cargo test -p littlegraph --test query_api_cli
cargo test --workspace
```

Also run bounded malformed JSON and typed-value fuzz/property tests if they are
introduced. Document any Neo4j integration case that cannot pass because the
corresponding core value, bookmark, statistics, notification, or plan feature
does not yet exist.

## 10. Completion Criteria

The initial implementation is complete when:

- `littlegraph serve` remains Bolt-only without `--query` and serves both
  protocols with it;
- all five `/db/self/query/v2` endpoints implement the documented lifecycle;
- supported requests and response representations match Neo4j's observable
  Query API shapes and status codes;
- optional bearer authentication and shared CLI TLS settings behave as
  specified without leaking credentials;
- database work is isolated from async workers and bounded at every untrusted
  input, result, connection, and transaction boundary;
- partial startup, protocol failure, disconnect, timeout, signal, and shutdown
  paths close listeners and roll back transactions; and
- formatting, Clippy, query-api tests, CLI tests, mixed-protocol tests, and the
  full workspace test suite pass.
