# Python Binding Implementation Plan

## 1. Purpose

Add an in-process Python binding for littlegraph using PyO3. The binding must
open Neo4j record-store directories directly and expose Cypher execution,
explicit transactions, savepoints, cancellation, and all value kinds that
`littlegraph-core` currently supports. It is an embedded API: it does not start
Bolt, HTTP Query API, or MCP listeners and does not require a running Neo4j
server.

The initial import and distribution names are both `littlegraph`, subject to
confirming PyPI name availability before publication. The native extension is
private and imported as `littlegraph._littlegraph`, leaving a small Python
package layer for exports, type information, and future compatibility helpers.

This document is a plan only. No binding crate, Python package, build metadata,
or workspace change is part of the planning change.

## 2. Design Inputs

### 2.1 Existing littlegraph API

The binding must wrap the public API in `crates/core` instead of reaching into
storage internals:

- `Graph::open_neo4j` opens an existing database read-only.
- `Graph::open_neo4j_writable` opens an existing database for offline writes.
- `Neo4jStorage::initialize_if_empty` explicitly initializes a missing or empty
  directory as an `aligned-1.1` store.
- `Graph::query` materializes a complete `QueryResult`.
- `Graph::transaction_with_options` provides explicit transactions, timeouts,
  cancellation, read-only enforcement, workspace limits, spill limits, and
  journal limits.
- `Transaction` is deliberately confined to its creating thread, exclusively
  borrows its `Graph`, becomes rollback-only after a failed query, and rolls
  back when dropped without a commit.
- `Transaction::savepoint`, `rollback_to`, and `release_savepoint` expose opaque
  transaction-bound savepoints.
- `Value` supports null, booleans, signed 64-bit integers, 64-bit floats,
  strings, lists, string-keyed maps, nodes, relationships, and paths.

The borrowed `Transaction<'_>` is the main binding constraint. A Python object
cannot safely store both an owned `Graph` and a `Transaction` borrowing that
graph. Do not use `unsafe`, leak the graph, transmute a lifetime, or replace an
active transaction with a queue of statements to replay at commit time.

### 2.2 Neo4j behavioral reference

Use Neo4j `2026.06.0` in `vendors/neo4j` as a behavioral reference, especially:

- `community/graphdb-api/src/main/java/org/neo4j/graphdb/GraphDatabaseService.java`
  for embedded database and transaction entry points;
- `community/graphdb-api/src/main/java/org/neo4j/graphdb/Transaction.java` for
  single-thread transaction ownership, read-your-writes, explicit commit,
  rollback, close-without-commit rollback, and cross-thread termination; and
- `community/graphdb-api/src/main/java/org/neo4j/graphdb/Result.java` for ordered
  result columns and row access.

Preserve the observable lifecycle rules that are applicable to littlegraph,
but do not reproduce Neo4j's Java class hierarchy. Unlike Neo4j's potentially
lazy `Result`, littlegraph already materializes every result in Rust. Python
results should therefore be detached snapshots and should not keep a database
transaction open after `Database.execute` returns.

The vendored Neo4j source is GPLv3. It is a compatibility oracle only. Write
the binding independently in Rust and Python; do not copy or mechanically
translate vendored implementation code or comments.

## 3. Initial Scope

The first release must provide:

1. Explicit read-only and writable database open modes, with read-only as the
   safety-oriented default.
2. An explicit `create=True` option that initializes only a missing or empty
   writable database directory.
3. Synchronous, parameterized Cypher execution with materialized results.
4. Explicit transactions with context-manager behavior, commit, rollback,
   cancellation, and savepoints.
5. Python conversion for every current `littlegraph_core::Value` variant.
6. A stable Python exception hierarchy derived from structured core errors.
7. Deterministic close behavior and rollback of abandoned work.
8. Release of the Python GIL during database open, query execution, commit,
   rollback, and worker shutdown waits.
9. Bounded parameter conversion, result retention, and worker command queues.
10. PEP 561 type information, API documentation, source distributions, and
    platform wheels for the supported matrix.

### 3.1 Non-goals

The initial binding does not:

- implement the official Neo4j Python driver API or accept `neo4j://` and
  `bolt://` URIs;
- provide asyncio methods, background futures, reactive results, or streaming
  cursors while the core result remains fully materialized;
- expose internal storage records, mutable graph entities, schema mutation
  objects, query plans, counters, notifications, bookmarks, or GQL status
  objects that core does not provide;
- add temporal, spatial, duration, byte-array, decimal, or vector values before
  corresponding core `Value` variants exist;
- accept returned `Node`, `Relationship`, or `Path` objects as query
  parameters;
- execute Python callbacks inside `Graph::run_transaction`, because retrying a
  callback can repeat arbitrary Python side effects;
- support multiple simultaneous explicit transactions on one `Database`
  object; separate `Database` objects may use the existing same-process MVCC
  behavior;
- claim support for free-threaded CPython, multiple subinterpreters, PyPy, or
  process forking with a live database handle in the first release; or
- publish to PyPI until the project has release-approved package naming,
  licensing metadata, and wheel signing/release policy.

## 4. Python API Contract

### 4.1 Opening and closing a database

The representative API is:

```python
import littlegraph

with littlegraph.open(
    "/path/to/neo4j/data/databases/example",
    read_only=False,
    create=True,
) as db:
    result = db.execute(
        "CREATE (n:Person {name: $name}) RETURN n",
        {"name": "Alice"},
    )
```

`littlegraph.open(path, *, read_only=True, create=False, limits=None)` returns a
`Database`. `Database(...)`, if made public, must delegate to the same opening
implementation so the two entry points cannot diverge.

Rules:

- Accept `str` and `os.PathLike[str]` through Python's `os.fspath` contract.
  Reject byte paths so behavior is consistent across platforms.
- `read_only=True` uses `Graph::open_neo4j`; it never initializes a directory.
- `create=True` requires `read_only=False`, calls
  `Neo4jStorage::initialize_if_empty`, and then opens the writable graph.
- `create=False` requires an existing supported record store, matching the Rust
  API.
- Opening writable mode retains littlegraph's offline-writer warning: a Neo4j
  process must not use the directory concurrently.
- `Database.close()` is idempotent. It cancels active work, rolls back an open
  transaction, stops and joins the database worker, and releases the store
  lock before returning.
- `Database.__enter__` returns the database and `Database.__exit__` closes it
  without suppressing exceptions.
- Any operation after close raises `DatabaseClosedError`.
- `Database.path`, `Database.read_only`, and `Database.closed` are read-only
  inspection properties. Do not expose the internal `Graph` or worker.

### 4.2 Auto-commit execution

Expose:

```python
result = db.execute(
    "MATCH (n:Person) WHERE n.name = $name RETURN n",
    {"name": "Alice"},
    timeout=5.0,
)
```

The proposed signature is
`Database.execute(query, parameters=None, *, timeout=None) -> QueryResult`.
`query` must be a non-empty `str`; `parameters` must be `None` or a mapping with
string keys. A timeout is a finite, non-negative number of seconds and maps to
`TransactionOptions::timeout`.

Execute auto-commit queries internally through an explicit core transaction,
including reads. Validate and convert the complete result before committing a
write. If the query, result-limit check, Python value conversion, signal
handling, or result delivery fails, roll the transaction back. This prevents a
write from being committed when its result cannot be returned to Python.

The binding should not add a `query` alias initially. One canonical verb keeps
documentation, typing, and error reports unambiguous.

### 4.3 Explicit transactions

The idiomatic form is:

```python
with db.transaction(timeout=10.0) as tx:
    tx.execute("CREATE (:Person {name: $name})", {"name": "Alice"})
    checkpoint = tx.savepoint()
    tx.execute("CREATE (:Person {name: 'temporary'})")
    tx.rollback_to(checkpoint)
```

On a normal context-manager exit, `Transaction.__exit__` commits. If the body
raises, it rolls back and does not suppress the body exception. A rollback
failure is chained to the active exception rather than silently discarded.

Expose these methods and properties:

```text
Transaction.execute(query, parameters=None) -> QueryResult
Transaction.commit() -> None
Transaction.rollback() -> None
Transaction.close() -> None
Transaction.cancel() -> None
Transaction.savepoint() -> Savepoint
Transaction.rollback_to(savepoint) -> None
Transaction.release_savepoint(savepoint) -> None
Transaction.closed -> bool
```

`close()` has Neo4j's close-without-commit behavior and is therefore an alias
for rollback while active. `commit`, `rollback`, and `close` are idempotent only
after the same successful completion operation; attempts to execute or apply
savepoints after completion raise `TransactionClosedError`. A failed query
retains the core rollback-only semantics. The caller may roll back or roll back
to a valid earlier savepoint where core permits recovery, but cannot commit a
rollback-only transaction.

`Database.transaction` accepts keyword-only arguments corresponding to
portable `TransactionOptions` fields:

```text
timeout
read_only
max_workspace_bytes
max_records
max_query_memory_bytes
spill_threshold_bytes
max_spill_bytes
max_journal_bytes
```

Do not expose Rust's absolute `Instant` deadline. Python callers receive a
relative timeout with a documented monotonic-clock interpretation. A
transaction may tighten a writable database to `read_only=True`; it may not
make a read-only database writable. Reject negative, non-finite, boolean, and
out-of-range numeric options before starting a transaction.

`Savepoint` has no public constructor. It is an opaque value bound to its
originating transaction and keeps the public core `Savepoint` internally.
Using it with another transaction, after release, or after it was discarded by
an earlier rollback maps to `InvalidSavepointError`.

### 4.4 Results and records

`QueryResult` is a read-only sequence of `Record` values:

```python
result.columns             # tuple[str, ...]
len(result)
result[0]
for record in result: ...

record[0]                  # positional access
record["name"]             # column-name access
record.keys()              # tuple[str, ...]
record.values()            # tuple[object, ...]
record.items()             # tuple[tuple[str, object], ...]
record.data()              # independent dict snapshot
```

Preserve column order and validate that each core row has the same width as
`columns`. Integer indexing is the lossless interface when a query produces
duplicate column names. String indexing returns the first matching column,
matching common record APIs; `items()` retains duplicates in order, while
`data()` documents its last-value-wins dictionary projection. Unknown names
raise `KeyError`, and invalid indices raise `IndexError`.

Results and records are detached from the database. They remain usable after
transaction commit, rollback, or database close. Normal Python lists and maps
inside returned values are snapshots: mutating them does not update the graph.
Do not claim cursor streaming or add a no-op `close()` method.

### 4.5 Graph values

Expose read-only `Node`, `Relationship`, and `Path` Python classes instead of
collapsing graph values into dictionaries.

`Node` provides:

```text
element_id: str
record_id: int | None
labels: frozenset[str]
properties: Mapping[str, object]
```

`Relationship` provides:

```text
element_id: str
record_id: int | None
start_node_element_id: str
end_node_element_id: str
start_node_record_id: int | None
end_node_record_id: int | None
type: str
properties: Mapping[str, object]
```

`Path` provides ordered `nodes: tuple[Node, ...]` and
`relationships: tuple[Relationship, ...]`. Node and relationship objects also
support read-only property mapping operations such as `entity[key]`, `keys()`,
`values()`, `items()`, and `get()`. Their representations must be concise and
must not imply that the objects remain attached to live storage. Do not expose
deprecated numeric IDs as the primary identity; retain `record_id` only for
low-level interoperability already represented by core.

## 5. Value Conversion

### 5.1 Python parameters to core values

Convert with PyO3's typed APIs, in this order because `bool` is a subclass of
`int` in Python:

| Python value | Core value |
| --- | --- |
| `None` | `Value::Null` |
| `bool` | `Value::Boolean` |
| `int` in the signed 64-bit range | `Value::Integer` |
| `float` | `Value::Float` |
| `str` | `Value::String` |
| `list` or `tuple` | `Value::List` |
| mapping with `str` keys | `Value::Map` |

Reject integers outside `i64`, non-string mapping keys, arbitrary iterables,
sets, bytes-like values, user-defined numeric coercions, graph result objects,
and every unsupported type. Error messages include a structural location such
as `parameters.user.tags[2]` without formatting the entire user value.

Use structured extraction and recursion, not `repr`, JSON round trips, or
ad-hoc string parsing. Track object identity for containers to reject cycles.
Enforce the configured maximum nesting depth, aggregate collection-item count,
string bytes, and estimated retained bytes before sending parameters to the
worker. Preserve embedded NUL characters in Python strings.

Python floats can represent IEEE 754 infinities and NaNs, and core stores an
`f64`, so the native binding may preserve them. This differs deliberately from
JSON transports, which must reject non-finite JSON numbers. Add focused Cypher
tests before finalizing this behavior.

### 5.2 Core values to Python

Convert all current core variants recursively:

- null, booleans, integers, floats, and strings become their native Python
  equivalents;
- lists become Python lists and maps become insertion-ordered Python dicts;
- nodes, relationships, and paths become the graph classes above; and
- core `BTreeMap` ordering is retained when creating dicts for deterministic
  inspection and tests.

Enforce result row and retained-byte limits on the Rust materialized result
before creating Python objects. Result conversion must be total for every
public `Value` variant. When core adds a new variant, a wildcard conversion
branch returns a stable `UnsupportedValueError` until the binding is updated;
it must never panic or emit a misleading substitute.

## 6. Crate and Package Layout

Add one workspace member with Cargo package name `littlegraph-python`:

```text
crates/python/
  Cargo.toml
  pyproject.toml
  README.md
  src/
    lib.rs          PyO3 module registration and exports
    database.rs     Database pyclass and public methods
    worker.rs       owned Graph worker and command state machines
    transaction.rs  Transaction and Savepoint pyclasses
    result.rs       QueryResult and Record pyclasses
    value.rs        recursive parameter and result conversion
    options.rs      binding limits and transaction option validation
    error.rs        Python exception declarations and core mapping
  python/
    littlegraph/
      __init__.py
      _littlegraph.pyi
      py.typed
  tests/
    ...             pytest integration and package tests
```

Build the Rust library as `cdylib` plus `rlib`, and set maturin's module name
to `littlegraph._littlegraph`. The Python shim re-exports the public classes,
exceptions, `open`, and `__version__`; user code must not depend on the private
extension module.

Use PyO3 for the extension boundary and maturin as the PEP 517 build backend.
Use standard Rust channels and threads unless measurement demonstrates a need
for another dependency. The binding is synchronous and must not depend on
Tokio merely to hold a borrowed transaction.

Pin a stable PyO3/maturin pair during implementation and commit the Cargo lock
resolution. Record the minimum supported Rust version if the repository adopts
one. Do not state a dependency version in user documentation until it is
actually selected and tested.

## 7. Worker and Lifetime Design

### 7.1 One owned graph worker per database

Create and retain `Graph` on a dedicated Rust worker thread. The worker opens
the graph itself after receiving immutable path/open options and reports the
startup result through a one-shot channel. `Database` stores only thread-safe
state, bounded command senders, cancellation handles, and the worker join
handle; no Python object or GIL-bound reference enters the worker.

This architecture allows the worker to create `Transaction<'_>` and keep it in
a nested command loop on the same thread where it was created. It follows the
safe pattern already used by `crates/bolt/src/database.rs` and
`crates/query-api/src/transaction.rs` without changing core or extending a
Rust lifetime.

The command model should distinguish at least:

```text
AutoExecute
Begin
TransactionExecute
Savepoint
RollbackTo
ReleaseSavepoint
Commit
Rollback
Shutdown
```

Every explicit-transaction command carries an opaque transaction generation
so a stale Python object cannot operate on a later transaction. Use bounded
request channels and per-request reply channels. A dropped reply receiver,
disconnected command channel, worker panic, or unexpected command causes the
active core transaction to be dropped and rolled back.

### 7.2 Auto-commit acknowledgement

For `Database.execute`, the worker:

1. Starts a core transaction with binding defaults and the request's timeout
   and cancellation token.
2. Executes the query and validates row/byte limits.
3. Sends the owned core result to the calling thread while retaining the
   transaction in a nested finish loop.
4. Commits only after the caller reports successful Python-object conversion.
5. Rolls back on an explicit conversion failure, a dropped acknowledgement,
   cancellation, or shutdown.

Use an RAII acknowledgement guard on the calling side so every early return
sends rollback. This makes result construction part of the success boundary
and avoids committing a write whose result could not be represented.

### 7.3 Explicit transaction loop

`Begin` creates a core transaction and enters a nested command loop. The loop
accepts only commands carrying its generation and remains on the worker thread
until commit, rollback, close, shutdown, or channel loss. A result-conversion
failure aborts and rolls back the transaction because Python did not receive a
trustworthy outcome for the executed statement.

Only one explicit transaction may be active per `Database`. Database-level
execution while it is active raises `TransactionActiveError` instead of being
silently included in the transaction. Separate database objects are separate
core graphs and retain existing same-process MVCC conflict behavior.

The database API may be used from multiple Python threads, with operations
serialized through its worker. An individual transaction has a nonblocking
lease: concurrent use from two threads raises
`TransactionAccessedConcurrentlyError`, matching Neo4j's single-thread
transaction contract. `Transaction.cancel()` is the exception; it atomically
signals the core cancellation token and may be called from another thread.

### 7.4 GIL and interruption

Never hold the Python GIL while waiting for storage I/O, Cypher execution,
commit, rollback, startup, or worker join. Parameter extraction and Python
object creation require the GIL; worker commands operate only on owned Rust
data.

A single unbounded GIL-free receive would delay Python signal delivery. Wait
for worker replies with a modest `recv_timeout` interval, reacquire the GIL,
and call PyO3's signal check between waits. On `KeyboardInterrupt`, cancel the
current core token, wait for rollback without losing the original Python
exception, then return the `KeyboardInterrupt`. Test that a second Python
thread continues to run while a query is in progress.

Explicitly mark the initial extension as requiring the GIL on CPython builds.
Do not advertise free-threaded Python support until PyO3 annotations, pyclass
interiors, exception objects, and the full concurrency suite have been audited
under a free-threaded interpreter.

### 7.5 Shutdown, garbage collection, and fork behavior

`Database.close()` changes a shared state from open to closing exactly once,
cancels the current operation, sends `Shutdown`, joins the worker outside the
GIL, and marks every outstanding transaction closed. Closing during an active
transaction must roll it back. A worker failure moves the database to a failed
terminal state and maps all later operations to `DatabaseWorkerError`.

Rust `Drop` implementations for `Database` and `Transaction` must be
non-panicking and must at least signal shutdown or rollback without calling
Python. Deterministic resource release requires `close()` or a context manager;
garbage collection is a fallback. Add subprocess tests proving that abandoned
transactions roll back and writable locks are eventually released.

Record the creating process ID in each database. A method invoked after
`fork()` fails immediately with `ForkedProcessError`; it must not wait on a
worker thread that does not exist in the child. Documentation must require
closing databases before `fork` and reopening afterward, and recommend
`multiprocessing`'s `spawn` mode. Do not claim that detection alone releases
file descriptors inherited from the vanished worker; full fork safety is a
separate design requiring an at-fork resource registry.

## 8. Limits and Resource Behavior

Expose a read-only `Limits` configuration accepted by `open`. It supplies
documented conservative defaults for:

- parameter nesting depth, collection items, string bytes, and total retained
  parameter bytes;
- result rows and estimated retained result bytes;
- worker command capacity and signal polling interval; and
- default query memory, transaction workspace, record, spill, and journal
  limits used when a transaction call does not override them.

All sizes are non-negative Python integers that fit the corresponding Rust
type. Reject booleans, overflow, internally inconsistent spill limits, and an
unreasonably small or large signal interval at construction. Keep defaults in
one Rust definition and reflect them in stubs and documentation from tests;
do not duplicate numeric constants across Rust and Python files.

Core materializes results before the binding sees them. Set
`max_query_memory_bytes` on every internal transaction and separately validate
the final rows and retained conversion size. A result limit failure must occur
before auto-commit acknowledgement so writes roll back.

## 9. Exception Model

Export a package-specific hierarchy:

```text
LittleGraphError
  InterfaceError
    DatabaseClosedError
    DatabaseWorkerError
    ForkedProcessError
    TransactionActiveError
    TransactionClosedError
    TransactionAccessedConcurrentlyError
  DataError
    ParameterTypeError
    ParameterValueError
    UnsupportedValueError
  DatabaseError
  QueryError
    CypherSyntaxError
    UnsupportedQueryError
    QueryValidationError
    QueryExecutionError
    ProcedureError
    AccessModeError
  TransactionError
    TransactionRollbackOnlyError
    InvalidSavepointError
    TransactionTimeoutError
    TransactionCancelledError
    TransactionResourceLimitError
    TransactionConflictError
    StoragePoisonedError
```

Wrong Python call signatures continue to raise built-in `TypeError`. Convert
structured `littlegraph_core::Error` and `TransactionErrorKind` variants with
exhaustive explicit branches plus a safe fallback for their non-exhaustive
enums. Do not classify errors by matching display strings.

Every package exception exposes stable read-only `code` and `message`
attributes. Database errors may expose a `path` where core provides one, which
is appropriate for a local embedded API, but `str(error)` must not include
parameter values or Python object representations. Preserve chained I/O or
conversion causes where PyO3 permits it. A Rust panic must never unwind through
FFI: contain worker panics, roll back by dropping live core handles, and return
`DatabaseWorkerError`.

Do not reuse the HTTP or Bolt Neo4j error-code mapping. The Python binding is a
native littlegraph API and should expose stable littlegraph categories while
retaining recognizable transaction semantics.

## 10. Build, Typing, and Distribution

Use maturin with a PEP 517 `pyproject.toml`. Build the stable ABI for the chosen
minimum CPython version if PyO3, all used APIs, and the platform wheel tests
support it; the target baseline is CPython 3.10 or newer through an
`abi3-py310` feature. Keep PyO3's `extension-module` linker behavior behind a
binding-crate feature enabled by maturin so normal Rust workspace tests remain
linkable.

The package must include:

- complete `.pyi` signatures for public classes, exceptions, overloads,
  context managers, graph values, and recursive parameter/result types;
- a `py.typed` marker;
- module and method docstrings in English;
- package version metadata derived from one authoritative project version;
- the project README and release-approved license files in source and wheel
  metadata; and
- no vendored Neo4j files, test stores, Cargo target output, or build secrets.

Before publishing, build wheels in clean, pinned environments for Linux
`x86_64`/`aarch64`, macOS `x86_64`/`arm64`, and Windows `x86_64`, subject to
core support on each platform. Audit native dependencies and platform tags,
install each wheel into a fresh virtual environment, and import it from outside
the source tree. Build an sdist and prove that it builds offline from the
declared source contents once Rust dependencies are available.

The repository currently has no top-level release license file. Treat public
package publication as blocked until project licensing is explicitly selected
and included; do not infer a license from vendored projects.

## 11. Documentation

Add an English Python guide after implementation covering installation, store
compatibility, offline writable access, opening/creating databases,
parameterized Cypher, result records, graph values, explicit transactions,
savepoints, cancellation, limits, errors, threading, multiprocessing, and
deterministic close.

Examples must use context managers and parameters rather than string
interpolation. Clearly distinguish this package from the official Neo4j Python
driver. Link to the existing unsupported Cypher and value documentation rather
than implying complete openCypher or Neo4j feature coverage.

## 12. Implementation Sequence

1. Add `crates/python`, workspace membership, PyO3/maturin metadata, the private
   extension module, Python shim, version export, stubs, and an import test.
2. Implement path/open option and `Limits` validation, worker startup/shutdown,
   read-only/writable/create modes, context management, and deterministic
   close tests.
3. Implement bounded Python-to-core parameter conversion with path-aware
   errors, cycle detection, signed integer boundaries, and nested collections.
4. Implement core-to-Python scalar/container/graph/path conversion plus
   `QueryResult`, `Record`, `Node`, `Relationship`, and `Path` behavior.
5. Implement auto-commit execution with GIL release, cancellation, signal
   polling, result-limit checks, conversion acknowledgement, and rollback on
   every failed delivery path.
6. Implement the explicit transaction worker loop, context manager, terminal
   states, rollback-only handling, cancellation, and single-user lease.
7. Add opaque savepoints and transaction option overrides, including resource,
   timeout, cancellation, conflict, and invalid-savepoint errors.
8. Finish the exception hierarchy and panic/worker/fork failure boundaries;
   audit that no path parses error display text or leaks parameter values.
9. Add pytest, Rust, subprocess, concurrency, signal, MVCC, lock-release, stub,
   wheel, sdist, and clean-environment installation tests.
10. Write the Python guide, choose release metadata, run the full verification
    matrix, and document every deferred core value or platform limitation.

Each phase must leave focused Rust and Python tests passing. Lifecycle,
rollback, cancellation, limits, and packaging checks are not final-phase-only
hardening; add them with the behavior they protect.

## 13. Verification Strategy

### 13.1 Rust binding tests

- Validate every open-mode and limit combination, path extraction, startup
  error, repeated close, command-channel failure, and worker panic boundary.
- Cover parameter recursion, cycles, depth/items/bytes, signed integer limits,
  booleans before integers, non-string map keys, embedded NULs, unsupported
  objects, and error paths that do not invoke arbitrary `repr`.
- Convert every core `Value` recursively, including empty and nested graph
  values, and fail predictably for a future unsupported variant.
- Verify row-width validation, duplicate columns, positional/name lookup,
  projection behavior, result limits, and use after database close.
- Exercise every core error and transaction error mapping, including the
  non-exhaustive fallback.

### 13.2 Pytest integration tests

- Open existing `standard-1.1` and `aligned-1.1` stores read-only and writable;
  create a missing/empty aligned store only with explicit writable creation.
- Execute parameterized read/write queries and cover null, booleans, `i64`
  boundaries, floats, strings, nested lists/maps, nodes, relationships, paths,
  empty results, and duplicate columns.
- Verify auto-commit success and rollback on syntax, execution, parameter,
  result-limit, conversion, cancellation, and interruption failures.
- Verify explicit commit, explicit rollback, context-manager commit/rollback,
  drop rollback, read-your-writes, rollback-only state, read-only enforcement,
  timeout, cancellation, limits, and savepoint rollback/release/misuse.
- Open two writable database objects on one path and test committed visibility,
  disjoint writes, conflicts, and recovery without introducing a binding-wide
  global database mutex.
- Use multiple Python threads to prove GIL release, database serialization,
  immediate transaction concurrent-access errors, and cross-thread cancel.
- Use subprocesses for `KeyboardInterrupt`, abnormal Python exit, context
  cleanup, store-lock release, fork detection, and `multiprocessing` spawn.
- Confirm the extension does not start listeners or require network access.

### 13.3 Packaging and compatibility tests

- Run the supported CPython version and OS matrix, with debug and release
  extension builds where practical.
- Run a type checker and stub/API consistency check against public examples.
- Build wheel and sdist artifacts, inspect their contents, install in clean
  virtual environments, import from outside the repository, execute a real
  temporary-store query, and uninstall cleanly.
- Derive transaction lifecycle cases from the observable assertions and API
  contracts in the cited Neo4j sources. Do not run, copy, or port the full
  Neo4j Java test suite.

### 13.4 Required commands

The final implementation should make at least these command families pass;
exact virtual-environment paths and selected Python versions belong in the
implemented contributor documentation:

```text
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test -p littlegraph-python
cargo test --workspace
maturin develop -m crates/python/Cargo.toml
python -m pytest crates/python/tests
maturin build -m crates/python/Cargo.toml --release
maturin sdist -m crates/python/Cargo.toml
```

Also run the existing core, Bolt, Query API, MCP, CLI, and interoperability
suites. A binding-only change must not alter storage files, transaction
semantics, protocol behavior, or existing Rust callers.

## 14. Completion Criteria

The initial Python binding is complete when:

- a clean environment can build, install, import, and type-check the package on
  every supported CPython/platform target;
- read-only is the default, database creation and writable mode are explicit,
  and writable locking retains the documented Neo4j offline-access rules;
- parameterized Cypher exposes every current core value with documented,
  bounded, deterministic conversions;
- auto-commit writes commit only after their result can be returned, and every
  query, conversion, cancellation, interrupt, worker, close, and channel
  failure has a tested rollback outcome;
- explicit transactions provide read-your-writes, commit, rollback,
  close-without-commit rollback, savepoints, timeout, limits, cancellation, and
  stable terminal-state errors without unsafe lifetime manipulation;
- database work releases the GIL, transactions reject concurrent use, cancel
  works cross-thread, and deterministic close releases the database lock;
- exceptions are structured, documented, and mapped from core variants without
  display-string parsing or user-value leakage;
- wheels and sdist contain the required typing, documentation, and approved
  licensing metadata without vendor or build artifacts; and
- formatting, Clippy, binding tests, pytest, packaging tests, full workspace
  tests, and existing interoperability suites pass without modifying
  `vendors/neo4j`.
