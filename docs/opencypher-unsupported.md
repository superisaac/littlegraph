# Unsupported openCypher Scenarios

littlegraph implements a deliberately restricted openCypher surface. Parsing
is provided by the `cypher-rs-zk` version pinned in `Cargo.toml`, followed by a
littlegraph-specific AST adapter. Parser acceptance alone does not imply that
a feature is executable.

## Query Composition

`EXPLAIN` and `PROFILE` options are parsed and preserved in the plan. The
public execution API currently returns an explicit capability error for these
result-producing modes until plan/result serialization is exposed.

`NEXT` and `WHEN` are parsed and represented in the plan. Their public
execution entry points currently return explicit capability errors until query
segment and branch row semantics are implemented.

`USE 'neo4j'` is executable for the embedded database. Other graph names and
dynamic graph expressions return explicit validation or capability errors.

`COUNT { ... }` subquery expressions remain outside the executable surface.
The parser returns a dedicated capability diagnostic until a scoped subquery
expression IR and executor are available.

The public `Graph::query` path does not currently support:

- `UNION` or `UNION ALL`;
- `CALL { ... }` subqueries;
- `LOAD CSV`, `START`, or schema commands;
- more than two `WITH` clauses; or
- arbitrary interleaving of `MATCH`, `UNWIND`, and `WITH` beyond the scopes
  described in [Cypher Syntax Support](unimplemented-syntax-features.md).

## Patterns

The following pattern features are not translated by the public parser
adapter:

- quantified path patterns and repeatable elements;
- `shortestPath()` execution for path expressions; and
- pattern predicates and pattern comprehensions.

Relationships are therefore matched as fixed, single-hop segments, although a
pattern may contain multiple such segments.

## Expressions And Projection

The current adapter still does not expose every function or aggregate
expression. `count()`, `collect()`, common numeric/string/list functions,
`CASE`, list and pattern comprehensions, map projections, and dynamic property
access now have parser and IR coverage. Property wildcards and several
Neo4j-specific functions remain outside the public surface.

The executor and planner contain implementations for some items in this list.
They remain unsupported until the parser adapter can construct the
corresponding IR and public query tests cover the complete path.

## Procedures

Namespaced READ procedure calls are supported at the initial query stage and
after either of the two supported `WITH` clauses. Calls include arguments,
`YIELD`, aliases, `YIELD WHERE`, and downstream `UNWIND`, `MATCH`, `WITH`, or
`RETURN` clauses. Within one scope, post-procedure unwinds and matches cannot
be followed by another procedure call. WRITE procedures may appear in one of
the initial, first-`WITH`, or second-`WITH` stages; mixing READ and WRITE
procedures or using multiple WRITE stages remains unsupported.
Only the built-ins listed in [Neo4j Procedures](neo4j-procedures.md) are
executable. Known Neo4j procedures whose backing service is unavailable return
a deferred-procedure error; an unrecognized name returns an unknown-procedure
error.

## Writes

`INSERT` is currently routed through the existing `CREATE` backend. `REPLACE`
is parsed as a distinct statement and returns an explicit unsupported backend
error until replacement semantics are implemented.

Relationship `INSERT` also uses the existing relationship-create backend.
Relationship `REPLACE` retains its own statement variant and returns the same
explicit backend capability error.

The following write forms are unsupported:

- `FOREACH` forms other than the supported `SET` item form;
- multiple write clauses in one query;
- multiple patterns in one `CREATE` clause;
- a standalone relationship `CREATE` or relationship `MERGE` without a
  preceding `MATCH` that binds its endpoints;
- write prefixes containing clauses other than `MATCH` and its `WHERE`; and
- clauses after a write other than the restricted `RETURN` supported by
  `CREATE`, `MERGE`, `SET`, and `REMOVE`.

Even supported write syntax may be rejected by the offline Neo4j writer when
the database format or record layout is outside its compatibility boundary.
Those storage restrictions are documented separately in
[Neo4j Storage](neo4j-storage.md).
