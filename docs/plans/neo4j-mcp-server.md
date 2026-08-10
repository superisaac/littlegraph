# Neo4j MCP Server Implementation Plan

## 1. Purpose

Add a new `crates/mcp` workspace member that implements a Neo4j-compatible
Model Context Protocol server for littlegraph. Expose the server through the
existing command:

```text
littlegraph serve <neo4j-database-dir> \
  [--bolt <host:port>] \
  [--query <host:port>] \
  [--query-auth-file <path>] \
  [--mcp <host:port>] \
  [--mcp-auth-file <path>] \
  [--tls-cert <certfile>] \
  [--tls-ca <cafile>]
```

`--bolt`, `--query`, and `--mcp` are individually optional, but at least one
must be provided. Any combination of the three listeners is valid. Every
enabled listener operates on the same Neo4j record-store directory and shares
one coordinated process lifecycle.

When `--mcp` is set, expose a stateless Streamable HTTP MCP endpoint at
`/mcp`. `--mcp-auth-file` applies only to MCP requests and requires `--mcp`.
The existing `--tls-cert` and optional `--tls-ca` settings apply to all
enabled listeners, including MCP.

All implementation and documentation must be independently written in Rust
and English. The GPL-licensed source under `vendors/mcp` is a behavioral
reference, not source to copy or mechanically translate.

## 2. Compatibility Reference

The current vendored snapshot identifies as `v1.5.3-16-g64f0425`. Recheck it
with `git -C vendors/mcp describe --tags --always --dirty` before implementing
version-sensitive behavior.

Use these sources together:

- `vendors/mcp/internal/server/server.go` for server identity, instructions,
  stateless HTTP transport, `/mcp`, `/healthz`, startup, and shutdown;
- `vendors/mcp/internal/server/tools_register.go` for tool availability and
  annotations;
- `vendors/mcp/internal/server/middleware.go` for authentication, paths, and
  HTTP method behavior;
- `vendors/mcp/internal/tools/cypher/*_spec.go` for tool names, descriptions,
  input schemas, titles, and behavior annotations;
- `vendors/mcp/internal/tools/cypher/*_handler.go` for argument validation,
  tool-result errors, read/write execution, and schema output;
- `vendors/mcp/internal/tools/cypher/json_tagged_types.go` for JSON number
  preservation;
- `vendors/mcp/internal/database/service.go` for query routing and result JSON;
- colocated unit tests plus `vendors/mcp/test/integration` and
  `vendors/mcp/test/e2e` for observable edge cases.

Use the official Rust MCP SDK, `rmcp`, for protocol negotiation, JSON-RPC,
tool schemas, and Streamable HTTP framing. At planning time `rmcp` 3.1.1 is
current and supports stateless Streamable HTTP; pin a compatible 3.1 release
and record any API-driven plan adjustment in this document. Do not hand-roll
the MCP protocol.

## 3. Initial Scope

The initial server provides these tools:

| Tool | Input | Result | Annotations |
| --- | --- | --- | --- |
| `get-schema` | No arguments | JSON text describing labels, relationship types, properties, directions, and endpoint labels | read-only, non-destructive, idempotent, open-world |
| `read-cypher` | Required `query` string and optional `params` object | JSON text containing an array of record objects | read-only, non-destructive, idempotent, open-world |
| `write-cypher` | Required `query` string and optional `params` object | JSON text containing an array of record objects | write-capable, destructive, non-idempotent, open-world |

The names, titles, descriptions, input field names, required fields, and tool
annotations must match the vendored definitions. Preserve `params` as optional;
an omitted value and an empty object both execute with no parameters.

Do not register `list-gds-procedures` in the initial implementation.
`vendors/mcp` suppresses GDS tools when GDS is unavailable, and littlegraph
does not implement GDS. Tool discovery must therefore return the same set an
official Neo4j MCP server would expose without GDS.

### 3.1 Non-goals

- Do not add stdio or legacy HTTP+SSE transport; the CLI starts Streamable HTTP.
- Do not implement MCP resources, prompts, sampling, elicitation, or server
  notifications.
- Do not add OAuth, Basic authentication, per-request database identity, CORS
  configuration, telemetry, or a read-only server mode.
- Do not add APOC or GDS procedures to littlegraph merely to support MCP.
- Do not expose explicit database transactions across tool calls. Each Cypher
  tool call is one bounded auto-commit operation.
- Do not claim support for littlegraph value variants that do not exist.

## 4. HTTP and MCP Contract

### 4.1 Endpoints and methods

Implement the following observable HTTP behavior:

| Method | Path | Behavior |
| --- | --- | --- |
| `POST` | `/mcp` or `/mcp/` | Handle a stateless Streamable HTTP MCP message |
| `OPTIONS` | `/mcp` or `/mcp/` | Return `204 No Content` with allowed method/header metadata |
| `GET` | `/healthz` | Return `200`, `application/json`, and `{"status":"ok"}` without authentication |

Return `405 Method Not Allowed` with an `Allow` header for other methods on
known paths, and `404 Not Found` for other paths. Do not expose a stateful GET
SSE stream or issue `Mcp-Session-Id` headers.

Configure `rmcp::StreamableHttpService` with stateless legacy-session behavior
disabled, JSON responses preferred for simple request/response exchanges, and
the server cancellation token attached. Retain SDK protocol-version
negotiation and required `Content-Type`/`Accept` validation rather than
reimplementing them in Axum middleware.

Advertise server name `neo4j-mcp`, the littlegraph package version, tool
capabilities, and instructions equivalent in meaning to the vendored server:
the server can inspect schema and execute Cypher through `get-schema` and
`read-cypher`/`write-cypher`.

### 4.2 Statelessness and limits

One HTTP request must not retain conversation, database transaction, or
authentication state for the next request. Configure conservative public
limits in `McpLimits`, including:

- maximum concurrent HTTP requests;
- maximum request-body bytes, enforced while streaming and before JSON decode;
- maximum JSON nesting depth and collection items for tool arguments;
- query timeout and core transaction/query-memory/workspace/record/journal
  limits;
- maximum result rows and encoded result bytes;
- TLS handshake timeout and graceful-shutdown timeout.

Acquire the request concurrency permit before parsing an authenticated MCP
body. A saturated server returns a stable overload response without spawning
blocking work. Oversized bodies return `413 Payload Too Large`. Invalid limits
and inaccessible TLS/database configuration fail during `bind`, before any
readiness line is printed.

Use the MCP SDK's Host and Origin validation deliberately. Permit the bound
authority and loopback aliases needed by tests; do not silently disable DNS
rebinding protection. If resolved CLI hostnames cannot be represented safely
from `SocketAddr`, retain the original host in the CLI-to-server configuration
rather than accepting arbitrary Host headers.

## 5. Tool Semantics

### 5.1 Argument conversion

Deserialize tool arguments with Serde and JSON schemas generated by `rmcp` and
`schemars`. Convert every `params` value recursively through
`littlegraph_core::Value::from_json`:

- JSON integers in the signed 64-bit range become `Value::Integer`;
- fractional or exponent notation becomes finite `Value::Float`;
- strings, booleans, null, lists, and maps retain their structure;
- out-of-range integers, non-finite values, excessive depth/items, and
  unsupported values produce a tool-result error.

Reject a missing, non-string, or empty `query` before opening a graph. Do not
coerce argument types or interpolate parameters into Cypher text.

### 5.2 Cypher execution

Run all storage and Cypher work in bounded `tokio::task::spawn_blocking` jobs;
never block an async HTTP worker. Each tool call opens its own
`Graph::open_neo4j_writable` so it participates in the existing same-process
MVCC and database-lock coordination used by Bolt and Query API.

For `read-cypher`:

1. Start a transaction with `TransactionOptions::read_only = true` and the MCP
   resource limits and cancellation token.
2. Execute the query and let the core parser/procedure metadata reject every
   write statement or write-capable procedure.
3. Commit the successful read-only transaction; roll back on every error or
   cancellation path.
4. Map `Error::AccessMode` to the vendored `read-cypher can only run read-only
   Cypher statements...` tool error. Preserve useful parse and execution
   messages while redacting internal paths and storage details.

This replaces Neo4j MCP's `EXPLAIN` query classification with littlegraph's
native transaction access-mode enforcement while preserving the externally
observable safety property.

For `write-cypher`, start a normal bounded transaction, execute any supported
read or write statement, validate the bounded result, and commit only after
the result can be encoded. A failed execution, encoding failure, client
disconnect, timeout, or shutdown cancellation must roll back. Although named
`write-cypher`, the tool remains capable of executing read queries, matching
the vendored implementation.

### 5.3 Query result JSON

Return one MCP text content item. Its text is a JSON array with one object per
record and keys taken from `QueryResult.columns`; an empty result is `[]`.
Reject a row whose value count does not match its column count.

Implement a dedicated MCP plain-value encoder for null, booleans, signed
integers, finite floats, strings, lists, maps, nodes, relationships, and paths.
Match the JSON produced by Neo4j Go driver values in the vendored MCP server,
including element identities, labels, relationship type/endpoints, and nested
properties. Reuse lower-level conversion helpers with Query API only when the
wire shapes are proven identical; do not return Query API `$type` wrappers.
Keep object and record ordering deterministic for fixtures. Enforce row and
encoded-byte limits before commit so an unreturnable write result is rolled
back.

### 5.4 Schema discovery

Implement the `get-schema` behavior independently of APOC. Use littlegraph's
existing `db.schema.nodeTypeProperties`, `db.schema.relTypeProperties`, and
`db.schema.visualization` capabilities, or a narrow public core schema adapter
if those Cypher result shapes cannot express the required information without
loss.

Produce the vendored normalized schema array:

```json
[
  {
    "key": "Person",
    "value": {
      "type": "node",
      "properties": {"name": "STRING"},
      "relationships": {
        "KNOWS": {
          "direction": "out",
          "labels": ["Person"],
          "properties": {"since": "INTEGER"}
        }
      }
    }
  }
]
```

Include node and relationship schema entries, merge repeated observations,
sort keys/labels deterministically, and omit empty optional maps in the same
cases as the vendored serializer. Derive type names from core values using
Neo4j spellings. For an empty database, return the vendored explanatory text
rather than an empty JSON array. The schema operation is read-only and bounded
by the same query/result limits as other tools.

### 5.5 Error boundary

Expected argument, access-mode, query, resource, conflict, and storage
failures return an MCP `CallToolResult` with `isError: true` and text content;
the handler itself returns success to the JSON-RPC layer. Reserve JSON-RPC
errors for malformed MCP messages, unknown methods/tools, and failures where
the server cannot construct a tool result. This matches the vendored MCP
handler convention.

Never expose bearer credentials, local filesystem paths, journal details, or
panic text. Log internal context server-side and return stable public text.

## 6. Authentication

`--mcp-auth-file` loads `<rw|ro>:<user>:<password>` credentials for the MCP
listener:

- with no configured file, `/mcp` accepts requests without authorization;
- with a configured file, accept HTTP Basic username/password credentials and
  HTTP Bearer tokens; Bearer matches the password for username `""`;
- require non-empty passwords and unique usernames while allowing an empty
  username and additional colons in passwords;
- compare presented and configured credentials in constant time;
- enforce read-only database execution for `ro` credentials, including calls
  through `write-cypher`;
- authenticate before body parsing, MCP dispatch, or concurrency admission;
- return `401 Unauthorized` and advertise Basic and Bearer authentication for
  missing or incorrect credentials;
- return `400 Bad Request` for malformed or unsupported authorization syntax;
- keep `/healthz` and preflight `OPTIONS` unauthenticated;
- never forward credentials into database execution.

Wrap credentials in an `McpAuth` whose `Debug` representation is always
redacted. Keep the type local to `littlegraph-mcp` so protocol configurations
cannot be mixed accidentally.

## 7. Crate Design

Add `crates/mcp` to the root workspace with package name `littlegraph-mcp`.
Keep it independent of CLI parsing, Bolt, and Query API internals. Proposed
layout:

```text
crates/mcp/
  Cargo.toml
  src/
    lib.rs       public configuration, limits, authentication, TLS, and exports
    server.rs    listener, Axum routes, rmcp service, admission, shutdown
    handler.rs   MCP server identity, tool registration, and dispatch
    tools.rs     tool argument models and Cypher/schema handlers
    database.rs  spawn_blocking core adapter and error mapping
    value.rs     Neo4j MCP-compatible result JSON encoding
    schema.rs    normalized schema construction
    auth.rs      Basic/Bearer parsing and constant-time comparison
    error.rs     public configuration/server errors
```

Use Tokio, Axum, `axum-server`, Serde/serde_json with arbitrary precision,
`rmcp` with server and Streamable HTTP server features, Schemars, Rustls,
`tokio-util`, and `subtle`. Keep protocol and HTTP dependencies local to this
crate.

Representative public API:

```rust,ignore
pub struct McpServerConfig {
    pub listen_addr: SocketAddr,
    pub database_path: PathBuf,
    pub auth: Option<McpAuth>,
    pub tls: Option<McpTlsConfig>,
    pub limits: McpLimits,
}

pub struct McpTlsConfig {
    pub certificate_file: PathBuf,
    pub ca_file: Option<PathBuf>,
}

pub struct McpServer { /* private */ }

impl McpServer {
    pub async fn bind(config: McpServerConfig) -> Result<Self>;
    pub fn local_addr(&self) -> Result<SocketAddr>;
    pub async fn serve(self, shutdown: CancellationToken) -> Result<()>;
}
```

`bind` validates configuration, token, database access, TLS material, and the
listener before returning. Port zero must work for tests. `serve` owns the MCP
service and drains in-flight requests within the configured grace period.

### 7.1 TLS reuse

Map the CLI's same `--tls-cert` and `--tls-ca` paths into `McpTlsConfig`.
Match existing littlegraph semantics:

- `tls-cert` is one PEM bundle containing the leaf certificate, intermediate
  chain, and one unencrypted PKCS#1, PKCS#8, or SEC1 private key;
- the optional CA file is appended to the server-presented chain;
- `tls-ca` does not enable mutual TLS or client-certificate validation;
- when `tls-cert` is set, every enabled listener requires TLS;
- malformed certificates, missing keys, and unreadable CA files fail before
  any listener reports readiness;
- enforce TLS 1.2 or newer and a bounded handshake timeout.

Initially mirror the Query API's proven Rustls loading behavior in the MCP
crate. Do not make `mcp` depend on `query-api` solely for private TLS helpers.
Extract shared server TLS infrastructure only if the implementation reveals a
stable cross-crate abstraction rather than copying a third divergent parser.

## 8. CLI and Multi-listener Lifecycle

Extend `CliCommand::Serve` with:

```rust,ignore
mcp_addr: Option<SocketAddr>,
mcp_auth_file: Option<Box<PathBuf>>,
```

Use `resolve_address` for `--mcp`. Configure Clap so each listener option is
`required_unless_present_any` of the other two. Update help text and the
runtime fallback error to say that at least one of `--bolt`, `--query`, or
`--mcp` is required. `--mcp-auth-file` requires `--mcp`; load and validate the
file before binding listeners.

Refactor `run_server` away from a two-server tuple match:

1. Build all requested configurations while retaining cloned database and TLS
   paths as needed.
2. Bind and validate every requested server before spawning any serve loop or
   printing readiness. A partial bind/configuration failure drops already
   bound listeners and exits nonzero without background tasks.
3. Install one signal handler and create one shared cancellation token.
4. Print one line per listener, preserving existing Bolt and Query API text and
   adding `MCP server listening on <address>[ with TLS]`.
5. Spawn the enabled servers in a `JoinSet` or equivalent typed task wrapper.
   If any server returns unexpectedly, cancel all siblings, await them, and
   return the initiating failure.
6. On `SIGINT` or `SIGTERM`, cancel all servers, stop admission, cancel core
   query work, drain within bounded grace periods, release sockets/database
   handles, and exit successfully.

Mixed Bolt, Query API, and MCP writes continue to rely on the current
same-process MVCC coordinator and conflict validation. Do not add a global
database mutex. Verify mixed-protocol visibility and conflicts in tests.

## 9. Testing Strategy

### 9.1 Unit tests in `littlegraph-mcp`

- config, limit, TLS-path, and redacted-token validation;
- bearer parsing, duplicate headers, constant-time comparison behavior, and
  health/preflight bypass;
- exact tool names, descriptions, schemas, titles, and annotations;
- missing/empty/wrong-type query and malformed/nested/out-of-range parameters;
- recursive value encoding for scalars, collections, nodes, relationships,
  paths, empty results, duplicate column names, and invalid row widths;
- schema normalization for empty stores, labels, relationships, directions,
  endpoint labels, mixed property types, and deterministic ordering;
- read-tool rejection of every supported write statement and write procedure;
- tool-result errors versus JSON-RPC errors;
- request, result, concurrency, timeout, cancellation, and shutdown limits.

### 9.2 HTTP and MCP integration tests

Use an `rmcp` Streamable HTTP client where it tests negotiated behavior, and
raw HTTP requests where exact status/header/path behavior matters:

- initialize, ping, tools/list, tools/call, protocol headers, JSON and SSE
  negotiation fallback, and stateless repeated calls;
- `/mcp`, `/mcp/`, invalid paths, method restrictions, and `/healthz`;
- absent, valid, malformed, duplicate, and incorrect bearer credentials;
- oversized/chunked bodies and saturated admission;
- read, write-then-read, parameter conversion, empty parameters, graph-value
  JSON, schema discovery, and empty schema;
- client disconnect and shutdown during reads and writes, proving rollback;
- plain HTTP and TLS with a generated combined PEM bundle and optional CA;
- stalled TLS handshakes and graceful shutdown.

Derive fixtures from the observable assertions in `vendors/mcp` rather than
copying its Go implementation. Add a small compatibility fixture that can run
the same initialize/tools/list/tools/call requests against the vendored server
and littlegraph when an external Neo4j test instance is available; keep it
ignored or feature-gated in the normal workspace suite.

### 9.3 CLI process tests

Add `crates/littlegraph/tests/mcp_cli.rs` covering:

- MCP-only startup on port zero, readiness output, request handling, signal
  shutdown, and database lock release;
- all valid listener combinations and TLS readiness suffixes;
- rejection of no listener, invalid/duplicate MCP addresses,
  `--mcp-auth-file` without `--mcp`, invalid auth files, `--tls-ca`
  without `--tls-cert`, bind conflicts, and malformed TLS material;
- no secret leakage in `Debug`, CLI diagnostics, logs, or child output;
- one listener failing after startup cancels the other listeners and produces
  a nonzero process result;
- concurrent Bolt, Query API, and MCP visibility against one store.

## 10. Implementation Sequence

1. Add the workspace member, dependencies, public config/error/limit/token/TLS
   types, and validation tests.
2. Bind an Axum/Rustls listener, mount `/mcp` and `/healthz`, integrate a
   stateless `rmcp` service, and implement cancellation and admission limits.
3. Add bearer middleware before body parsing and verify exact HTTP path,
   method, status, and header behavior.
4. Define the three compatible tool specs and handlers with argument schemas
   and tool-result error semantics.
5. Add parameter conversion, bounded blocking transaction execution, read-only
   enforcement, cancellation, error mapping, and rollback behavior.
6. Implement MCP-specific Neo4j value JSON and bounded record serialization.
7. Implement native schema normalization and compatibility fixtures; verify
   that the GDS tool remains absent.
8. Extend `littlegraph serve`, refactor coordinated startup to support three
   listeners, and reuse TLS paths for MCP.
9. Add real HTTP/TLS, process, mixed-protocol, failure, and shutdown tests.
10. Run formatting, linting, focused tests, full workspace tests, and an MCP
    Inspector smoke test; document remaining compatibility limitations.

Each step must leave its focused tests passing. Do not postpone authentication,
limits, rollback, partial-bind, or shutdown failure paths until the final step.

## 11. Acceptance Criteria

The implementation is complete when:

- `littlegraph serve` accepts any non-empty combination of `--bolt`, `--query`,
  and `--mcp`, and rejects an empty combination;
- MCP starts only when `--mcp` is present and serves a stateless compatible
  endpoint at `/mcp`;
- the optional MCP bearer token is redacted, validated, enforced before body
  parsing, and never used as database credentials;
- `get-schema`, `read-cypher`, and `write-cypher` match the vendored tool
  contracts, while `list-gds-procedures` is absent;
- tool calls preserve signed JSON integers, return Neo4j-compatible record
  JSON, reject writes through `read-cypher`, and roll back failed or
  unreturnable writes;
- MCP uses the same CLI TLS bundle and CA-chain semantics as Bolt and Query API;
- startup is atomic across requested listeners, one unexpected listener exit
  cancels the others, and signal shutdown releases all resources;
- compatibility, security, resource-limit, TLS, mixed-protocol, and process
  tests pass without modifying `vendors/mcp`.
