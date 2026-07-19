# Variable-Length Relationship Design

## Context

The query API supports fixed-length relationship patterns in directed, incoming, and undirected forms. It still rejects variable-length relationship syntax:

```cypher
MATCH (a)-[r*]->(b) RETURN a, b
MATCH (a)-[*]->(b) RETURN a, b
```

## Goal

Support read-only, unbounded variable-length relationship traversal for one or more hops.

Supported syntax:

```cypher
MATCH (a)-[*]->(b) RETURN a, b
MATCH (a)-[r*]->(b) RETURN a, b
MATCH (a)-[:KNOWS*]->(b) RETURN b
MATCH (a)-[* {since: 2020}]->(b) RETURN b
```

## Semantics

- `*` means one or more relationships.
- Every traversed relationship must match the relationship direction, type filter, and property filter.
- The endpoint node must match the existing node variable, label, and property rules.
- Traversal avoids reusing the same relationship within a single path so cyclic graphs do not recurse forever.
- Distinct paths can produce duplicate result rows, matching the current row-per-match executor style.
- A relationship variable inside a variable-length pattern is parsed but not bound. Returning or filtering on that variable remains a validation error until path/list binding is implemented.

## Non-Goals

- Bounded ranges such as `*0..3`, `*1..5`, or `*..5`
- Zero-length traversal
- Binding variable-length relationship variables to path lists
- Path return values
- Shortest path
- Write queries

## AST and Parsing

`RelationshipPattern` gains:

```rust
pub variable_length: bool
```

The grammar accepts `*` inside relationship details after an optional variable and optional relationship type list. Existing fixed-length syntax remains unchanged.

## Planning

The planner keeps binding fixed-length relationship variables as relationship values.

For variable-length relationships:

- The endpoint node variable is still bound as a node.
- The relationship variable is not added to bound variables.
- Reusing a variable-length relationship variable name elsewhere is not treated as a valid binding.

This avoids exposing incorrect scalar relationship values for path matches.

## Execution

The executor branches per pattern chain:

- Fixed-length chains use the existing single-hop expansion.
- Variable-length chains perform depth-first expansion from the source node.
- Each traversal step uses the existing direction, type, and property checks.
- Each candidate endpoint is tested with the existing `node_matches`.
- The endpoint node variable is bound on the output row.
- The relationship variable is ignored for binding.

## Tests

Add parser coverage for:

- `-[*]->`
- `-[r*]->`
- `-[:TYPE*]->`

Add planner coverage for:

- Accepting `MATCH (a)-[r*]->(b) RETURN a, b`
- Rejecting `RETURN r` for a variable-length relationship variable

Add API coverage for:

- Directed variable-length traversal returns one-hop and multi-hop endpoints.
- Typed variable-length traversal filters each relationship.
- Removing `-[r*]->` and `-[*]->` from unsupported-read-feature coverage.

## Acceptance Criteria

- Variable-length relationship queries can traverse one or more hops.
- Fixed-length relationship behavior remains unchanged.
- Variable-length relationship variables are not exposed as bound values.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
