# Unimplemented openCypher Syntax Features

This document tracks syntax and language features that are not yet implemented
or are only partially implemented in littlegraph. It is based on the current
parser, planner, and executor limits in `src/cypher`.

The compatibility harness currently has no disabled scenarios in
`docs/opencypher-unsupported.md`; this file is broader and lists known syntax
gaps for future implementation planning.

## Clause Composition

- Arbitrary Cypher clause pipelines are not implemented.
  The read grammar supports a fixed clause order around `MATCH`, `UNWIND`,
  `WITH`, `CALL { ... }`, and `RETURN`, with a limited number of post-`WITH`
  and post-`CALL` segments.
  Example not generally supported:
  ```cypher
  MATCH (n)
  WITH n
  CALL { WITH n RETURN n.name AS name }
  WITH name
  UNWIND [1, 2] AS x
  CALL { WITH x RETURN x + 1 AS y }
  RETURN name, y
  ```

- Multiple independent updating clauses in one statement are not generally
  supported.
  Example:
  ```cypher
  MATCH (n)
  SET n.seen = true
  REMOVE n.old
  RETURN n
  ```

- `DELETE` and `REMOVE` statements do not support `RETURN` in the current
  grammar.
  Examples:
  ```cypher
  MATCH (n:Temp) DELETE n RETURN count(*)
  MATCH (n) REMOVE n.old RETURN n
  ```

## Write Clauses

- Standalone `FOREACH` is rejected. `FOREACH` is currently parsed only after
  one or more `MATCH` clauses.
  Example:
  ```cypher
  FOREACH (x IN [1, 2, 3] | SET n.value = x)
  ```

- `CREATE` for nodes supports a single node pattern, not general multi-pattern
  `CREATE`.
  Example:
  ```cypher
  CREATE (a:User), (b:User)
  ```

- Relationship `CREATE` is limited to relationship patterns whose endpoints
  are already bound variables. Creating new endpoint nodes inside the same
  relationship pattern is not implemented.
  Example:
  ```cypher
  CREATE (:User {name: 'Alice'})-[:FRIEND]->(:User {name: 'Bob'})
  ```

- Relationship `CREATE` with shortest-path/path-binding forms is not
  implemented. Variable-length relationships in `CREATE` are rejected; this is
  also not normal openCypher creation syntax and should remain invalid or be
  reported with a clearer validation error.

- `SET` and `REMOVE` target collection is limited to node and relationship
  variables that can be projected from the matched rows. Dynamic property keys
  are not implemented for updating syntax.
  Examples:
  ```cypher
  SET n[$key] = 1
  REMOVE n[$key]
  ```

- `SET ... RETURN ...` has narrower projection support than read `RETURN`.
  It supports updated node/relationship variables, properties, selected graph
  functions, and scalar expressions, but not the full read projection surface.
  Example likely unsupported:
  ```cypher
  MATCH (n)
  SET n.flag = true
  RETURN count(*)
  ```

## Pattern Predicates And Pattern Comprehension

- Pattern predicates in `WHERE` are limited to a single typed single-hop
  relationship pattern. Multi-hop, variable-length, shortest-path, and path
  binding predicates are not implemented.
  Examples:
  ```cypher
  MATCH (n)
  WHERE (n)-[:A]->()-[:B]->()
  RETURN n

  MATCH (n)
  WHERE (n)-[:FRIEND*1..3]->()
  RETURN n
  ```

- Pattern comprehension is implemented for normal row expressions, but write
  expressions support only a single typed single-hop relationship pattern with
  at least one endpoint bound by the matched row.
  Example unsupported in write expressions:
  ```cypher
  MATCH (n)
  SET n.reachable = [(n)-[:FRIEND*1..3]->(m) | m.name]
  RETURN n.reachable
  ```

- Contextless write expressions cannot use graph-dependent predicates such as
  pattern predicates or `EXISTS { MATCH ... }` because there is no matched row
  context.
  Example:
  ```cypher
  CREATE (n {hasFriend: EXISTS { MATCH (n)-[:FRIEND]->() }})
  ```

- `EXISTS { OPTIONAL MATCH ... }` inside write expressions is not implemented.
  Example:
  ```cypher
  MATCH (n)
  SET n.hasMaybeFriend = EXISTS { OPTIONAL MATCH (n)-[:FRIEND]->() }
  ```

## Row Count Expressions

- `SKIP` and `LIMIT` support literals, parameters, and scalar expressions, but
  row-count expressions do not support graph pattern predicates or
  `EXISTS { ... }` subqueries.
  Examples:
  ```cypher
  MATCH (n)
  RETURN n
  SKIP CASE WHEN EXISTS { MATCH (n)-[:FRIEND]->() } THEN 1 ELSE 0 END

  MATCH (n)
  RETURN n
  LIMIT CASE WHEN (n)-[:FRIEND]->() THEN 10 ELSE 1 END
  ```

## Local And Static Expression Contexts

- List predicates in pure static/contextless expressions cannot use graph
  pattern predicates or `EXISTS { ... }` subqueries. Row-context list
  predicates support correlated `EXISTS` subqueries.
  Example unsupported without a matched row:
  ```cypher
  RETURN any(x IN [1] WHERE EXISTS { MATCH (:User) })
  ```

- Static property-map expressions cannot reference row variables, map
  projections, or pattern comprehensions. This affects property maps evaluated
  without a matched row.
  Example:
  ```cypher
  CREATE ({copy: n.name})
  ```

## CALL Subqueries And WITH

- `CALL { ... }` return-variable validation is still conservative in the
  planner. The supported surface is broad for variables, properties, scalar
  expressions, aggregates, and graph functions, but any return expression not
  covered by `ReturnExpression` validation will be rejected.

- `WITH` projection and aggregate grouping are supported for many common forms,
  but planner/executor validation still has explicit fallback errors for
  unsupported projections and aggregate grouping keys.
  Examples to verify before implementing:
  ```cypher
  MATCH (n)
  WITH n{.*} AS props, count(*) AS total
  RETURN props, total
  ```

## Functions And Operators

- Only functions represented in `Expression` and `ReturnExpression` are
  implemented. Major openCypher function families that are not represented
  include:
  - Statistical aggregates such as `stDev()` and `stDevP()`.
  - Percentile aggregates such as `percentileCont()` and `percentileDisc()`.
  - Random/UUID/date/time/duration functions.
  - Point/spatial functions.
  - Generic user-defined function calls.

- Function call syntax is function-specific rather than generic. Unknown
  functions are rejected at parse time.
  Example:
  ```cypher
  RETURN customFunction(n.name)
  ```

## Schema, Index, And Administrative Syntax

- Schema and administrative commands are not implemented.
  Examples:
  ```cypher
  CREATE INDEX FOR (n:User) ON (n.name)
  DROP INDEX user_name_index
  CREATE CONSTRAINT FOR (n:User) REQUIRE n.id IS UNIQUE
  ```

## Parameters And Dynamic Syntax

- Parameters are supported in many expression positions, but not every syntactic
  position accepts dynamic values. Known gaps include dynamic update property
  keys and other places where the grammar requires an identifier.
  Examples:
  ```cypher
  SET n[$key] = $value
  REMOVE n[$key]
  ```

## Notes For Future Updates

- When a feature is implemented, remove or narrow the corresponding entry here.
- Prefer adding a focused failing test in `tests/query_api.rs`, then a matching
  scenario in `tests/opencypher_compat.rs` when the feature maps cleanly to a
  compatibility scenario.
- Some entries above are parser gaps, while others are planner/executor context
  gaps. The implementation plan should identify the layer before changing code.
