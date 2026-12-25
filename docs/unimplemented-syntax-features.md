# Cypher Syntax Support

littlegraph parses Cypher with `cypher-rs-zk` 2.0.3 and translates the resulting
AST into its own execution IR. A construct is part of the public query surface
only when both steps support it. The internal IR contains additional operators
that are not currently reachable through `Graph::query`.

## Read Queries

The public parser adapter supports:

- `MATCH` and `OPTIONAL MATCH`, including repeated clauses and
  comma-separated patterns;
- node and relationship pattern property maps from parameters or expressions;
- arbitrary `WITH`/`LET` projection chains and multiple statements with
  per-statement options;
- variable-length relationship ranges, named paths, and shortest-path modes;
- fixed-length node and relationship patterns, labels, relationship types,
  directions, and inline property maps;
- `WHERE` with comparisons, `AND`, `OR`, `NOT`, null tests, `IN`,
  `STARTS WITH`, `ENDS WITH`, and `CONTAINS`;
- up to two `WITH` clauses, including a following `WHERE`, `ORDER BY`, `SKIP`,
  or `LIMIT`;
- `WITH *` wildcard projection;
- `CYPHER 25` `WHEN ... THEN ... [ELSE ...]` and `NEXT` segments with matching
  branch columns, nested conditional branches, and preserved branch outer
  bindings;
- `UNWIND` before a match or within a supported `WITH` scope;
- `LOAD CSV` from local files, with list rows or header maps;
- legacy `START` node and relationship `ALL` and numeric ID lookups;
- `RETURN`, aliases, `DISTINCT`, `ORDER BY`, `SKIP`, and `LIMIT`; and
- `RETURN *` wildcard projection with planner expansion; and
- wildcard projection is also expanded for node and relationship `INSERT`
  returns;
- scalar literals, parameters, lists, maps, variable/property references,
  arithmetic including exponentiation, `XOR`, regex `=~`, chained
  comparisons, label predicates, list and pattern comprehensions, pattern
  expressions, `FILTER`/`EXTRACT`/`REDUCE`, collection predicates, `CASE`,
  dynamic property/subscript access, distinct aggregate expressions, graph
  metadata functions, string and numeric functions, and
  `elementId(node_or_relationship)`;
- `EXISTS { ... }` and `COUNT { ... }` subquery expressions over supported read
  query bodies, including correlated outer bindings and nested subqueries.

`START` index lookups and complex quantified path groups have explicit
support boundaries; local, HTTP, and HTTPS `LOAD CSV` URLs are supported.
Pattern predicates and pattern expressions use the shared matcher, including
multi-hop and supported variable-length and shortest-path forms. Pattern
comprehensions in write expressions remain limited to fixed single-hop
relationships.

`SKIP` and `LIMIT` accept integer literals, parameters, and supported scalar
expressions. Invalid or negative values are rejected during validation or
execution.

Public API execution tests cover scalar functions, `CASE`, list and pattern
comprehensions, collection predicates, dynamic properties, wildcard
projections, aggregate projections, graph metadata functions, and supported
string and numeric expressions.

## Write Queries

Writes require `Graph::open_neo4j_writable`. The parser accepts these
restricted statement shapes:

- standalone or matched node, relationship, and multi-pattern `CREATE`,
  `INSERT`, and `REPLACE` patterns, including writes inside `WHEN` branches,
  `CALL` subqueries, and `NEXT` segments;
- node `MERGE` and single- or multi-hop relationship `MERGE` with
  `ON CREATE SET` and `ON MATCH SET`;
- `MATCH ... SET` for properties (including nested property targets),
  property-map merge/replacement, and labels;
- `MATCH ... REMOVE` for properties and labels;
- `MATCH ... DELETE` and `MATCH ... DETACH DELETE` for bound variables; and
- `FOREACH` loops with `CREATE`, `INSERT`, `MERGE`, `DELETE`, `SET`,
  `REMOVE`, and nested loops, both standalone and in conditional branches.

`CREATE`, `MERGE`, `SET`, and `REMOVE` may be followed directly by `RETURN`.
Writes may be preceded by `MATCH`, `WHERE`, `WITH`, `UNWIND`, and procedure
clauses, and consecutive write clauses may share row scope. `DELETE` does not
support a trailing clause.

The Cypher surface and the Neo4j writer have separate restrictions. A write
that parses successfully can still return `Error::UnsupportedWriteQuery` when
the store layout cannot be updated safely. See
[Neo4j Storage](neo4j-storage.md) for those constraints.

## Error Boundaries

- Syntax rejected by `cypher-rs-zk` returns `Error::Parse`.
- Parsed syntax that the adapter cannot translate returns
  `Error::UnsupportedQueryFeature` or `Error::UnsupportedWriteQuery`.
- Invalid variable scope, types, or clause combinations return
  `Error::Validation`.
- A read-only graph rejects every write before modifying storage.

For a concise list of major gaps, see
[Unsupported openCypher Scenarios](opencypher-unsupported.md).
