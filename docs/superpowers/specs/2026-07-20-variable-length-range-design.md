# Variable-Length Range Design

## Context

The query API supports unbounded variable-length relationship traversal with `*`, but bounded ranges were intentionally left out of the first implementation.

Current support:

```cypher
MATCH (a)-[*]->(b) RETURN b
MATCH (a)-[:KNOWS*]->(b) RETURN b
```

## Goal

Support simple variable-length relationship ranges:

```cypher
MATCH (a)-[*0..2]->(b) RETURN b
MATCH (a)-[*1..2]->(b) RETURN b
MATCH (a)-[*1..]->(b) RETURN b
MATCH (a)-[*..2]->(b) RETURN b
```

## Semantics

- `*` remains one or more hops.
- `*N..M` means at least `N` and at most `M` hops.
- `*N..` means at least `N` hops with no upper bound.
- `*..M` means at least one hop and at most `M` hops.
- `*0..M` includes a zero-length path, so the endpoint node can be the source node.
- Every non-zero hop still applies direction, relationship type, and relationship property filters.
- The endpoint node pattern is tested at every eligible path length.
- A relationship variable inside a ranged variable-length pattern is still not bound.

## Non-Goals

- Binding path lists
- Path values
- Shortest path
- Multiple comma-separated path alternatives
- Negative bounds
- Write queries

## AST and Parsing

`RelationshipPattern` gains:

```rust
pub min_hops: usize,
pub max_hops: Option<usize>,
```

Fixed-length relationships use `min_hops = 1` and `max_hops = Some(1)`.

Unbounded `*` uses `min_hops = 1` and `max_hops = None`.

The parser rejects ranges where the minimum exceeds the maximum.

## Execution

The existing variable-length DFS tracks the current path depth.

At each depth:

- If `depth >= min_hops`, test the current node as the endpoint.
- If `max_hops` is reached, stop expanding from that node.
- Otherwise expand one relationship and recurse.

The current no-repeated-relationship-per-path rule remains in place.

## Tests

Add parser coverage for:

- `*0..2`
- `*1..2`
- `*1..`
- `*..2`
- Rejecting `*3..1`

Add API coverage for:

- Zero-length range includes the source node.
- Upper-bounded range excludes endpoints beyond the maximum.
- Lower-bounded range excludes endpoints below the minimum.

## Acceptance Criteria

- Ranged variable-length relationship patterns execute with predictable one-row-per-path behavior.
- Existing `*` behavior remains unchanged.
- Fixed-length relationship behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
