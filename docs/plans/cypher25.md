# Cypher 25 and Neo4j Compatibility Plan

## Status

This document is a design for a later implementation. It does not change the
parser, executor, storage format, vendored Neo4j revision, or public APIs.

The target is to upgrade `cypher-rs-zk` to `2.0.3`, move the `vendors/neo4j`
submodule to the selected current Neo4j revision, and expose Cypher 25 through
littlegraph's normal query APIs with Neo4j-compatible parsing, diagnostics,
scope rules, and execution where the embedded database has an implementation.

## Baseline and compatibility references

The current baseline has these properties.

- `crates/core/Cargo.toml` pins `cypher-rs-zk = "2.0.3"`.
- `crates/core/src/cypher/parser.rs` converts the dependency AST into
  littlegraph's AST. The adapter currently handles a restricted query and
  update surface, with explicit errors for unsupported shapes.
- `crates/core/src/cypher/ast.rs`, `planner.rs`, and `executor.rs` use a
  littlegraph-specific intermediate representation. Parser acceptance does
  not imply that a query can be planned or executed.
- The public documentation describes the current restrictions in
  `docs/unimplemented-syntax-features.md` and `docs/opencypher-unsupported.md`.
- `vendors/neo4j` currently points to Neo4j `2026.11.0`. Its Cypher source has
  separate Cypher 25 parser and AST-factory modules, version-aware semantic
  checks, and Cypher 25 tests. Those sources and tests are the compatibility
  oracle and must remain unmodified.

The implementation must record the final Neo4j submodule commit and version in
the completed plan and in compatibility-test metadata. A version update is a
submodule pointer change plus a source and fixture audit, not a copy of Neo4j
code into littlegraph.

The current compatibility records are [the version manifest](../compatibility/cypher25-version-manifest.toml)
and [the Cypher 25 compatibility matrix](../compatibility/cypher25-compatibility-matrix.md).
The manifest records the checked-out Neo4j commit and fixture state. The matrix
classifies each tracked construct by parser, planning, execution, and backend
status.

The initial source map is `vendors/neo4j/community/cypher/front-end/parser/v25`
for the Cypher 25 grammar and AST factory,
`vendors/neo4j/community/cypher/front-end/frontend` for version-aware semantic
phases, and the corresponding `src/test` trees for boundary behavior. The
current Neo4j root `pom.xml` identifies the checked-out vendor as `2026.11.0`.
These references are implementation inputs for the later work, not new runtime
dependencies.

## Goals and boundaries

The completed work should provide the following observable behavior.

1. Every Cypher 25 construct accepted by the selected `cypher-rs-zk` release
   has a deliberate littlegraph boundary. It is either represented and
   executable, represented for analysis/planning only, or rejected with a
   stable unsupported-feature error.
2. `CYPHER 25` and per-statement options are preserved through parsing,
   planning, execution, procedure dispatch, MCP, and diagnostics.
3. Existing openCypher and Cypher 5 queries retain their behavior. Version
   specific keywords follow the dependency's compatibility rules, including
   quoted identifiers and explicit old-version rejection of Cypher 25-only
   syntax.
4. Neo4j behavior is checked against the updated vendored source and targeted
   Neo4j Community fixtures before a feature is called compatible.
5. Storage, transaction, procedure, Bolt, Python, and MCP callers receive
   explicit capability errors when a Cypher 25 statement requires a backend
   operation that littlegraph does not implement.

Cypher 25 grammar support and complete Neo4j product coverage are separate
concerns. Administration, security, database lifecycle, and schema commands
need dedicated backend interfaces. They must not be lowered into graph data
queries merely because the parser accepts them.

## Target language surface

The adapter should classify the dependency's 2.0.3 AST into these groups.

### Query structure and scope

- `LET` with sequential bindings, duplicate-binding checks, and expression
  dependencies.
- `USE` with graph-selection expression and scope preservation.
- `WHEN ... THEN ... [WHEN ... THEN ...]* [ELSE ...]`, including branch output
  names, row behavior, and type compatibility.
- `NEXT` query-segment composition and `FINISH` termination.
- `UNION` and `UNION ALL` boundaries, including their interaction with `NEXT`.
- `CALL { ... }`, `OPTIONAL CALL`, nested calls, explicit import scopes,
  `CALL (*)`, and `CALL (name, ...)`.
- `CALL ... IN TRANSACTIONS` and `IN CONCURRENT TRANSACTIONS`, including batch
  size, concurrency, retry, error mode, status reporting, and `DISJOINT BY`.
- `EXISTS { ... }`, `COUNT { ... }`, and other supported subquery expressions.

### Expressions, patterns, and updates

- Cypher 25 expression and list/pattern forms exposed by 2.0.3, with explicit
  value conversion rules for littlegraph's `Value` type.
- Quantified paths, repeatable elements, shortest-path forms, label/type
  expressions, dynamic labels and properties, comprehensions, and aggregates
  where both the planner and executor can provide correct semantics.
- `INSERT` and `REPLACE` as distinct update operations. Their bindings,
  property expressions, relationship restrictions, and write transaction
  behavior must not be hidden behind `CREATE` or `MERGE` flags.
- Existing `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, `DETACH DELETE`, and
  `FOREACH` behavior upgraded to the new AST without regressing current write
  validation.

### Schema and administration

- Named Range, Text, Point, Fulltext, and Vector indexes, modern constraint
  forms, `IF EXISTS`/`IF NOT EXISTS`, options, composite properties, and
  property-type constraints.
- Structured `SHOW` commands with result-column metadata, `YIELD`, `WHERE`,
  `RETURN`, `ORDER BY`, `SKIP`, and `LIMIT`.
- Database, alias, transaction, user, role, privilege, and server commands
  represented as a separate administration AST.

Schema and administration execution is capability based. The parser and
semantic layer may be complete before a corresponding embedded backend exists.

## Architecture

### Dependency and vendor layer

1. Change the workspace dependency to `cypher-rs-zk = "2.0.3"` and regenerate
   `Cargo.lock`.
2. Build a compatibility shim in `crates/core/src/cypher/parser.rs` around the
   2.0.3 public AST. Keep dependency types out of the rest of core so future
   parser upgrades remain localized.
3. Update the `vendors/neo4j` submodule pointer only after selecting and
   recording the target release. Audit record formats, token behavior,
   procedure signatures, management result columns, and Cypher 25 tests for
   changes that affect littlegraph.
4. Keep [the version manifest](../compatibility/cypher25-version-manifest.toml)
   current with the `cypher-rs-zk` version, Neo4j commit, Neo4j distribution
   version, and fixture generation state.

### Version and options model

Introduce an internal `CypherVersion` and `QueryOptions` model that stores the
version declaration, `EXPLAIN`/`PROFILE`, runtime settings, and transaction
options. Parse each statement with its own options and pass them through all
layers. Reject unknown versions and duplicate options at the parser boundary.

The default version keeps existing littlegraph behavior while enabling the
documented Cypher 25 extensions. An explicit old version must reject
version-gated syntax at the token or semantic location reported by the parser.
The adapter must preserve quoted identifiers that collide with `LET`, `USE`,
`NEXT`, `INSERT`, `REPLACE`, or `FINISH`.

### AST and intermediate representation

Extend the littlegraph AST with independent nodes for query segments, branch
queries, `LET`, graph selection, conditional queries, subqueries, transaction
subqueries, `INSERT`, `REPLACE`, schema commands, and administration commands.
Do not encode these constructs as raw query strings or overloaded booleans.

Represent scope explicitly. Each segment records input bindings, output
columns, local bindings, and whether it preserves or replaces the incoming row.
Branch nodes record branch output names and type information. Subquery nodes
record imported variables, output columns, optionality, and transaction
modifiers. This makes scope validation independent of executor traversal order.

Keep ordinary graph queries, schema operations, and administration commands in
different top-level statement variants. Only graph-query variants enter the
existing planner and executor.

### Semantic analysis and planning

Add a semantic pass before existing planner validation. It checks version
capabilities, duplicate bindings, variable visibility, branch column
compatibility, expression types, update dependencies, schema options, and
management result columns. Errors retain source positions and distinguish
parse, validation, unsupported capability, and backend failures.

Add plan nodes for segment composition, conditional branches, subqueries,
`USE`, `FINISH`, `INSERT`, and `REPLACE`. Extend column-demand analysis,
dependency collection, cost estimation, plan display, and optimizer boundaries
for every node. A plan must never silently discard a branch, scope, or query
option.

### Execution and backend interfaces

Refactor execution around a row-table/stream boundary so `NEXT`, `WHEN`, and
subqueries can pass zero or more rows while preserving column names and null
semantics. Add backend hooks for graph selection, subquery execution,
transaction batches, insert, replace, schema operations, and administration.

The standard Neo4j record backend should implement operations that can be
represented safely in its existing transaction and record APIs. Unsupported
operations return typed errors before a write begins. Transaction subqueries
must preserve atomicity, retry semantics, cancellation, and rollback behavior
defined by the query API and verified against Neo4j tests.

Procedure calls continue to use the existing registry, but their input and
output scopes must use the same semantic model as subqueries. MCP, Bolt, and
Python bindings expose the same diagnostics and capability boundaries.

## Delivery phases

### Phase 0: inventory and compatibility guardrails

- Pin `cypher-rs-zk` 2.0.3 and the selected Neo4j revision in a dedicated
  change.
- Compile the existing adapter and record every API or AST break.
- Freeze current parser, planner, executor, storage, Bolt, MCP, and Python
  regression tests.
- Create a matrix with syntax, version, parse status, semantic status, plan
  status, execution status, backend, and Neo4j reference tests.
- Add minimal positive and negative samples for every Cypher 25 construct.

Exit criteria are a compiling dependency shim and an unchanged baseline test
suite.

### Phase 1: versioning, scope, and query composition

Implement query options, `LET`, `USE`, `WHEN`, `NEXT`, `FINISH`, `UNION`, and
the scope model. Add semantic and plan support before executor support. Cover
quoted identifiers, comments, case, nested branches, empty rows, duplicate
columns, and explicit old-version diagnostics.

### Phase 2: subqueries and transaction modifiers

Implement ordinary and optional subqueries, subquery expressions, explicit
imports, nested scopes, and transaction subqueries. Add transaction backend
hooks only after row and scope semantics are stable. Test batch ordering,
retry, cancellation, error modes, status output, and rollback against Neo4j
fixtures and littlegraph transaction tests.

### Phase 3: expressions, paths, and updates

Upgrade expression conversion and value evaluation, then add the supported
Cypher 25 path and comprehension forms. Implement `INSERT`, `REPLACE`, and
the remaining update combinations with storage-aware validation. Each write
feature requires a read-after-write and rollback test.

### Phase 4: schema commands

Add modern index and constraint AST, semantic checks, plan nodes, and backend
interfaces. Preserve options and existence modifiers. Validate record-store
and token compatibility against the updated Neo4j source and generated
standard/aligned fixtures.

### Phase 5: administration and integrations

Add the administration AST and implement backend capabilities in batches,
starting with `SHOW` and transaction inspection. Update MCP AST/diagnostic
serialization, Bolt query metadata, Python errors, console behavior, and API
documentation. Keep unsupported commands parseable only when their semantic
and execution boundary is explicit.

### Phase 6: conformance and release

Run parser, semantic, plan, executor, storage interoperability, and integration
tests. Compare normalized rows, columns, errors, and transaction outcomes with
Neo4j. Update support and unsupported-syntax documentation, changelog, release
notes, and the compatibility manifest.

## Testing strategy

- Unit tests for every adapter conversion and every new AST variant.
- Table-driven version tests for default, Cypher 5, Cypher 25, and unknown
  versions.
- Scope tests for imports, shadowing, duplicate outputs, branch joins, empty
  results, and nested queries.
- Golden plan tests covering display, columns, dependencies, cost, and
  optimizer boundaries.
- Executor tests using an in-memory backend for row and expression semantics.
- Neo4j interoperability tests generated from the selected vendored revision.
  Compare successful results and normalized error categories, including schema
  and administration result columns.
- Write tests that inspect storage before and after success, validation failure,
  rollback, retry, and cancellation.
- Full workspace tests plus `mcp` feature, Python binding, Bolt, console, and
  documentation builds.

## Compatibility and migration decisions

The public `Graph::query` entry point remains the normal path. Existing callers
continue to receive the current result and error types, with new structured
variants added where callers need to distinguish a parse, semantic,
unsupported-capability, or backend error. Existing restricted write behavior
remains enforced until the corresponding backend implementation is complete.

The support documents must be generated from the same feature matrix used by
tests. A parser-only feature is documented as parser/analysis support and is
not listed as executable Cypher 25 support. The final release notes must call
out the dependency upgrade, Neo4j submodule revision, newly executable syntax,
and any deliberate compatibility differences.

## Risks and decisions requiring review

- The 2.0.3 AST is substantially broader than littlegraph's current IR. The
  adapter should be migrated incrementally rather than replacing the existing
  parser in one change.
- Neo4j Cypher 25 includes language syntax, Neo4j administration commands, and
  product-specific schema behavior. Capability boundaries must remain visible
  in public errors and documentation.
- A newer Neo4j record format or token rule may require fixture regeneration
  and storage compatibility work independent of the parser upgrade.
- Transaction subqueries and conditional branches can change row cardinality
  and scope. They must not be implemented as string rewriting or clause-list
  concatenation.
- The selected Neo4j revision and the exact executable feature set need review
  before implementation starts. The current repository only establishes
  `2026.11.0` as the existing reference.

## Completion criteria

The work is complete when the compatibility matrix has no unclassified Cypher
25 syntax, every executable row has parser, semantic, plan, executor, and
backend tests, every parser-only or unsupported row has a stable diagnostic,
existing tests pass, Neo4j interoperability tests pass against the updated
vendor, and all documentation identifies the actual versions and boundaries.

## Implementation checkpoints

The repository currently has the following completed checkpoints.

- `cypher-rs-zk` is upgraded to `2.0.3` and the Neo4j vendor points to
  `2026.11.0` at commit `60ecacb5367523cd13217e86342047e25c557632`.
- The fixture generator runs against Neo4j Community `2026.11.0` for aligned
  and standard record formats. Writable open reads the distribution's
  non-enveloped checkpoint records, and schema visualization includes the
  graph type dependence in constraint descriptions.
- The parser adapter preserves query options, wildcard projections, Cypher 25
  query boundaries, update boundaries, schema/admin boundaries, and the
  supported expression and path forms documented in the support matrix.
- `FOREACH` with `SET` is executable through the writable public API.
- `USE 'neo4j'`, `FINISH`, optional subquery row preservation, wildcard
  projections, and the supported scalar, collection, path, metadata, and
  aggregate expressions have public API execution coverage.
- `USE` evaluates static graph-selection expressions before execution, including
  string concatenation and supported scalar conversion functions, while still
  rejecting non-embedded graph names.
- Relationship quantifiers can follow the arrow or the undirected edge.
  Anonymous group endpoints can join outer nodes. The adapter supports
  consecutive quantified relationships, property maps and explicit ranges.
- Graph functions accept computed arguments in row expressions. Projected
  endpoints and unwound relationships retain entity identity. Computed nodes,
  relationships and maps support direct property reads.
- Ordinary fixed and variable-length matches enforce edge uniqueness within a
  path and across comma-separated parts. A new `MATCH` begins a fresh scope.
  Explicit `DIFFERENT RELATIONSHIPS` selects the default behavior.
- `REPEATABLE ELEMENTS` permits edge reuse for fixed patterns and finite
  variable-length walks. Unbounded walks and shortest-path selectors with this
  mode return capability errors.
- Named paths support anonymous edges. Named variable-length relationships
  expose ordered lists, including empty lists at zero hops. Missing optional
  paths and their relationship lists project as null.
- Matched node `REPLACE` deletes the selected node and recreates it with the
  replacement labels and properties in the enclosing transaction. Relationship
  replacement retains the existing dedicated dispatch boundary.
- `LET` bindings execute sequentially within a clause, reject redeclaration
  of visible variables, and reject aggregate projections through public API
  tests. The sequential behavior is a littlegraph extension. In Neo4j 2026.11.0,
  a binding in the same `LET` clause is outside the scope of its sibling
  expressions.
- `WHEN` predicates execute against preceding clause rows, reject non-boolean
  and duplicate-output branches, require matching branch column counts and
  named columns, support nested branches and conditional `CALL` subqueries,
  and preserve outer bindings across internal branch `NEXT` segments. Branches
  align their named outputs to the first branch's column order.
- Conditional branches execute consecutive updates in source order. A later
  clause can use an earlier binding. A failure rolls back the statement,
  including successful iterations of a loop.
- Conditional `CREATE` supports multiple patterns, bound and fresh endpoints,
  anonymous intermediate nodes, and named paths including zero-hop paths.
  Null-valued properties are omitted during creation.
- Conditional `DELETE` accepts node, relationship and path bindings.
  Conditional `SET` and `REMOVE` support multiple ordered items.
- Conditional `FOREACH` supports `CREATE`, `INSERT`, `MERGE`, `DELETE`, `SET`,
  `REMOVE` and nested loops. The iteration variable can shadow an outer binding
  within the loop. New bindings are local to each iteration.
- Read and write procedure calls can share a query stage or span two `WITH`
  boundaries. Read calls see earlier token writes in the same transaction.
- Branch `SET`, relationship properties and `MERGE` actions can read imported
  scalars and entity properties. Branch projections retain the enclosing row
  alongside the merged variable.
- Conditional deletion collects distinct targets and removes relationships
  before nodes, including overlapping explicit and detached targets.
- Conditional branches can execute node `MERGE` and reuse an existing matching
  node across repeated branch execution.
- Conditional branches can execute a single relationship `MERGE` between bound
  outer nodes and reuse an existing matching relationship.
- Conditional node and relationship `MERGE` branches execute both `ON CREATE`
  and `ON MATCH` property actions and roll back with their enclosing transaction.
- Conditional node `MERGE` can project its merged entity through a branch
  `RETURN` clause.
- Conditional `MERGE` actions support multiple ordered `SET` items in both
  `ON CREATE` and `ON MATCH` branches for nodes and relationships.
- Independent consecutive write clauses execute in order inside the same public
  query transaction. A later validation or storage failure rolls back all
  earlier writes in that sequence.
- `IN CONCURRENT TRANSACTIONS` supports write bodies through disjoint scheduled
  batches. Each batch uses an independent record transaction and publishes
  status after commit. The embedded writer serializes physical commits to
  preserve record-store consistency.
- `NEXT` segments plan and execute as chained column scopes, with conditional
  segments exporting only their branch output columns.
- Parser, planner, executor, storage, Bolt, Python, and integration tests pass
  together.
- Capability errors for unimplemented Cypher 25 backends are covered by public
  API tests that verify storage state remains unchanged.
- Node and relationship `INSERT` use the existing create backends. Node and
  relationship `REPLACE` retain distinct statement variants. Matched node
  replacement recreates the node, while matched relationship replacement
  updates properties in place and rejects relationship-type changes before
  mutation. Graph-pattern `REPLACE` is an extension exposed by the parser
  dependency. The selected Neo4j grammar only uses `REPLACE` in an
  administration command and as an identifier.
- `EXISTS { ... }` and `COUNT { ... }` execute supported read query bodies in
  row context, including correlated outer bindings, `WITH`, pagination, nested
  subquery expressions, and omitted final `RETURN` clauses.
- `LOAD CSV` supports local files with list rows and header maps.
- `LOAD CSV` supports local files, HTTP URLs, and HTTPS URLs with list rows and
  header maps. HTTPS uses the Rustls client and the webpki root certificate
  bundle.
- `START` supports node and relationship `ALL` and numeric ID lookups.
- Concurrent transaction subqueries evaluate explicit `DISJOINT BY` expressions
  once per input row when scheduling read batches. Each result is a separate
  scheduling key, and only imported variables are visible to the expressions.
  The planner requires concurrent mode for `DISJOINT BY`, rejects zero batch
  and concurrency values, and checks transaction output names, duplicates,
  and status column conflicts.
- Ordinary, optional, and transaction subqueries reject duplicate named output
  columns.
- Simple quantified path groups support bounded and open quantifiers (`+`,
  `*`, `{n}`, `{n,m}`, `{n,}`, `{,m}`) and relationship direction. The adapter
  preserves quoted text and comments when converting those groups. `REMOVE`
  targets come from the dependency AST, including quoted properties and labels.
- Neo4j node property-existence constraint maps have deterministic codec
  coverage, while constraint dispatch and physical mutation remain pending.
- Concurrent transaction status rows are column-aligned across all worker
  batches, and retry applies inside each concurrent worker.
- `DISJOINT BY AUTO` derives scheduling keys from imported transaction variables
  and serializes batches that share a key.
- Sequential transaction subqueries preserve outer rows and execute each body
  per input row. Node creation and insertion use independently committed
  batches through the implicit Rust query API. Failure and skipped status,
  rollback, and read-after-write behavior have public API coverage.
- Specialized index, administration, START, and HTTPS `LOAD CSV` boundaries
  now expose stable capability diagnostics with regression coverage.
- Schema index and constraint rule codecs reject empty, control-character, and
  duplicate property identifiers before record encoding.
- `EXPLAIN` returns a public summary for reads, unions, and writes without
  executing them. The summary preserves the declared version and settings.
  `PROFILE` and `USING PERIODIC COMMIT` return capability diagnostics before
  execution.
- `SHOW DATABASES`, `SHOW INDEXES`, and `SHOW CONSTRAINTS` dispatch through
  the administration result backend. Structured `SHOW` queries support
  projections, aliases, filtering, and pagination over the columns exposed by
  that backend. Schema filters and versioned constraint types are covered by
  the generated Neo4j schema fixture.

The remaining implementation work includes additional conditional branch update
operations, replacement-specific storage semantics, complex quantified path and
repeatable element semantics, unsupported function/write combinations, and
broader Neo4j conformance coverage.
