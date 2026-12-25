# Unsupported openCypher Scenarios

littlegraph implements a deliberately restricted openCypher surface. Parsing
is provided by the `cypher-rs-zk` version pinned in `Cargo.toml`, followed by a
littlegraph-specific AST adapter. Parser acceptance alone does not imply that
a feature is executable.

The detailed boundary record is maintained in the [Cypher 25 compatibility
matrix](compatibility/cypher25-compatibility-matrix.md), with pinned inputs in
the [version manifest](compatibility/cypher25-version-manifest.toml).

## Query Composition

`EXPLAIN` returns a plan-summary map through the public query API. Write
summaries identify the operation and projected columns. `PROFILE` requires
runtime plan statistics, and `USING PERIODIC COMMIT` requires a separate
periodic transaction executor. Both return capability errors before execution.

`LET` bindings execute sequentially within a clause, preserve existing
variables, reject duplicate or already-visible bindings, and reject aggregate
projections. Neo4j 2026.11.0 evaluates sibling bindings in the original scope.

`NEXT` and `WHEN` execute supported segments and evaluate branches per incoming
row against the bindings from preceding clauses. `WHEN` predicates must be
boolean. All branches must return the same set of uniquely named columns, and
the first branch determines their order. Conditional segments export branch
columns to a following `NEXT`. Braced branch bodies preserve outer bindings
across internal `NEXT` segments. Nested `WHEN` branches execute in branch bodies
and read-only `CALL` subqueries. Conditional branches support ordered write clauses. `CREATE` and `INSERT`
can create new endpoints or reuse bound nodes, including anonymous intermediate
nodes. Named `CREATE` paths can be returned. `MERGE` supports a node or one
relationship between bound nodes. Actions may update imported entities.
`DELETE` accepts multiple variables and paths. All branch writes share the
statement transaction.

Read-only `UNION` arms can feed a writable `NEXT` segment. `UNION` removes
duplicate rows before the next segment runs. `UNION ALL` passes every row.
A subsequent `CALL` can use those rows as arguments to a write procedure.
Write procedures reuse input rows for subsequent projections, including
`LOAD CSV` rows. Empty inputs skip the handler. `FINISH` suppresses output
after the handler runs.
Read-only transactions reject write procedures in later segments and
conditional branches during statement classification.

`USE 'neo4j'` is executable for the embedded database. Other graph names and
dynamic graph expressions return explicit validation or capability errors.

`EXISTS { ... }` and `COUNT { ... }` subquery expressions execute supported
read query bodies against the current row, including correlated outer
bindings, `WITH`, `SKIP`, `LIMIT`, nested subquery expressions, and omitted
final `RETURN` clauses. Inner bindings remain isolated from the outer scope.

`LOAD CSV` supports local files, HTTP URLs, and HTTPS URLs with list rows or
header maps. HTTPS certificate validation uses the webpki root certificate
bundle. `START` supports node and
relationship `ALL` and numeric ID lookups.
Other `START` lookup forms return an explicit embedded record lookup
capability error.

Transaction subqueries support sequential batching, parameterized batch sizes,
the concurrent syntax, `ON ERROR CONTINUE`/`BREAK`/`RETRY`, `REPORT STATUS`,
and `DISJOINT BY`. Subquery outputs must be uniquely named, transaction outputs
must use explicit names, positive batch sizes and concurrency are required,
`DISJOINT BY` requires concurrent transactions, disjoint expressions must
reference bindings imported by the subquery, and status columns cannot
overwrite existing bindings or outputs. Concurrent read batches use scoped
worker threads. Each explicit `DISJOINT BY` expression contributes its own key,
so batches with overlapping keys remain in separate waves. Automatic resource
inference requires a transaction write planner.

Sequential transaction subqueries can create or insert a node per input row
through implicit `Graph::query` execution. Each successful batch commits
independently. A failed batch rolls back its writes, and `CONTINUE` or `BREAK`
can report failure or skipped status alongside the outer row. `RETRY` retries
transient record transaction conflicts up to the specified duration.
Concurrent write bodies use the same disjoint batch scheduler and independent
record transactions. Physical commits are serialized by the embedded writer.

Structured `SHOW` queries can filter, sort, paginate, and project the catalog
columns exposed by the embedded backend. Index and constraint type filters
use the stored schema rules. Operational metrics and selectors that require
an administration service have an explicit capability boundary.

The public `Graph::query` path does not currently support:

- schema mutation commands other than non-unique range indexes in an empty
  schema store. Vector, text, point, fulltext, and constraint commands return
  explicit backend capability errors, or administration commands
  outside `SHOW DATABASES`, `SHOW INDEXES`, `SHOW CONSTRAINTS`, and
  `SHOW PROCEDURES`, `SHOW SUPPORTED PRIVILEGES`, `SHOW SERVERS`,
  `SHOW CURRENT USER`, `SHOW TRANSACTIONS`, `SHOW ALIASES`, `SHOW USERS`, and
  `SHOW ROLES`, `SHOW USERS WITH AUTH`, `SHOW SETTINGS`, and `SHOW PRIVILEGES`;
- more than two `WITH` clauses; or
- arbitrary interleaving of `MATCH`, `UNWIND`, and `WITH` beyond the scopes
  described in [Cypher Syntax Support](unimplemented-syntax-features.md).

## Patterns

The following pattern features remain outside the public execution surface:

- repeatable elements with independent per-iteration bindings and complex match
  modes;
- pattern predicates requiring semantics outside the shared pattern matcher;
- path forms that require planner/executor semantics beyond the current
  variable-length and shortest-path implementation.

Pattern predicates use the shared multi-segment matcher, including supported
variable-length segments. Read projections support pattern comprehensions with
fixed and variable-length path matching. Pattern comprehensions in write
expressions remain limited to fixed, single-hop relationships.

Postfix relationship quantifiers support outgoing, incoming and undirected
edges, with or without brackets. Bounds include `{1,3}`, `{2}`, `{1,}`, `{,2}`,
`+` and `*`. For example, this query traverses two consecutive segments and
returns a property of a computed endpoint:

```cypher
CYPHER 25
MATCH p = (:PathLeft)-[:STEP]->{1}()-[:STEP]->{1}(:PathRight)
RETURN length(p) AS hops, last(nodes(p)).id AS destination
```

Simple quantified groups such as `(a) (()-[:STEP]->()){1,2} (b)` use the
variable-length matcher. Anonymous inner endpoints can join adjacent outer
nodes. The group adapter retains its existing scalar endpoint semantics.
Full group-variable semantics and repeated multi-segment groups remain
unsupported.

Within one ordinary `MATCH`, the matcher checks for reused relationships across
segments and comma-separated parts. `MATCH DIFFERENT RELATIONSHIPS` requests
the same behavior explicitly. `MATCH REPEATABLE ELEMENTS` allows reuse in
fixed-length patterns and variable-length patterns with finite upper bounds.
Shortest-path selectors with repeatable elements are unsupported.

For `MATCH p = (a)-[rs:LINK*0..3]->(b)`, `rs` contains the relationships
in traversal order. At zero hops the list is empty. An unmatched optional
pattern yields null for both `p` and `rs`. The path functions `nodes`,
`relationships` and `length` propagate null. List comprehensions and `UNWIND`
retain graph entity bindings. Nested entity functions accept expressions such
as `type(head(rs))`, `labels(endNode(last(rs)))` and `keys(properties(a))`.

## Expressions And Projection

The current adapter still does not expose every function or aggregate
expression. `count()`, `collect()`, common numeric/string/list functions,
`CASE`, list and pattern comprehensions, map projections, and dynamic property
access have parser and executable subset coverage. Several Neo4j-specific
functions and expressions requiring a matched row remain outside the public
surface.

Map projections now also accept map-valued row bindings. Property-map write
expressions and expressions requiring graph-specific value types remain
restricted.

Temporal, spatial, and vector constructors (`date`, `datetime`, `time`,
`duration`, `point`, and `vector`) now produce tagged value maps through the
query API. Arithmetic, ordering, Bolt-native encoding, and record-store
property persistence for these values remain outside the current boundary.

The executor and planner contain implementations for some items in this list.
They remain unsupported until the parser adapter can construct the
corresponding IR and public query tests cover the complete path.

## Procedures

Namespaced READ procedure calls are supported at the initial query stage and
after either of the two supported `WITH` clauses. Calls include arguments,
`YIELD`, aliases, `YIELD WHERE`, and downstream `UNWIND`, `MATCH`, `WITH`, or
`RETURN` clauses. Within one scope, post-procedure unwinds and matches cannot
be followed by another procedure call. READ and WRITE procedures may run in
clause order at the initial stage and after each supported `WITH`. Each call
receives the rows produced by the preceding stage. Write procedures share the
enclosing transaction.
Only the built-ins listed in [Neo4j Procedures](neo4j-procedures.md) are
executable. Known Neo4j procedures whose backing service is unavailable return
a deferred-procedure error; an unrecognized name returns an unknown-procedure
error.

## Writes

`INSERT` and `REPLACE` retain distinct statement dispatch. Standalone `REPLACE`
uses graph-pattern materialization, while matched node `REPLACE` removes and
recreates the selected node with replacement labels and properties.

Relationship `INSERT` and `REPLACE` use the existing relationship-create
backend while retaining separate statement variants.

The following write forms are unsupported:

- standalone `FOREACH` bodies beyond `SET` and conditional `FOREACH` bodies beyond
  `CREATE`, `INSERT`, `MERGE`, `SET`, `REMOVE`, `DELETE` and nested `FOREACH`;
- complex standalone multiple-write clauses that depend on the output scope of a prior
  write;
- multiple patterns in a standalone `CREATE` clause;
- a standalone relationship `CREATE` or relationship `MERGE` without a
  preceding `MATCH` that binds its endpoints;
- write prefixes containing clauses other than `MATCH` and its `WHERE`; and
- clauses after a write other than the restricted `RETURN` supported by
  `CREATE`, `MERGE`, `SET`, and `REMOVE`.

Even supported write syntax may be rejected by the offline Neo4j writer when
the database format or record layout is outside its compatibility boundary.
Those storage restrictions are documented separately in
[Neo4j Storage](neo4j-storage.md).
