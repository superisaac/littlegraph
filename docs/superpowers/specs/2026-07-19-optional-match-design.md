# OPTIONAL MATCH Design

## Context

The read-only query API now supports the practical `MATCH ... RETURN ...` subset, including relationship traversal, variable-length relationships, filtering, ordering, and count aggregation.

The last explicit unsupported read feature is:

```cypher
OPTIONAL MATCH (n:Person) RETURN n
```

## Goal

Support a single top-level `OPTIONAL MATCH` clause as an alternative to the current single `MATCH` clause.

Supported examples:

```cypher
OPTIONAL MATCH (n:Missing) RETURN n
OPTIONAL MATCH (n:Missing) RETURN n.name
OPTIONAL MATCH (n:Missing) RETURN count(n), count(*)
OPTIONAL MATCH (a:Person {name: 'Alice'})-[r:LIKES]->(b) RETURN a, r, b
```

## Semantics

- If the optional pattern produces one or more complete matches, execution behaves like `MATCH`.
- If the optional pattern produces no complete matches, execution produces one synthetic row.
- Every variable introduced by the optional pattern is bound to `null` in that synthetic row.
- Returning a null-bound variable returns `Value::Null`.
- Returning a property from a null-bound variable returns `Value::Null`.
- `count(*)` over the synthetic row returns `1`.
- `count(variable)` and `count(variable.property)` ignore null-bound values and return `0`.
- `WHERE` still filters after matching. A false predicate over the synthetic row removes it.

## Non-Goals

- Multiple `MATCH` or `OPTIONAL MATCH` clauses
- Optional sub-patterns attached to an earlier required `MATCH`
- Null relationship/path values beyond simple null bindings
- Write queries

## AST and Planning

`Query` and `Plan` gain:

```rust
pub optional_match: bool
```

The parser accepts either `MATCH` or `OPTIONAL MATCH` at the start of a query. The planner carries the flag forward and continues validating return, where, and order expressions against variables introduced by the pattern.

## Execution

The executor keeps the current pattern matching algorithm.

After all pattern chains are expanded, if `optional_match` is true and there are no rows, the executor builds one row with every planner-bound variable mapped to a null binding. Projection and aggregation then use the existing paths with null-aware helpers.

Null-aware helper changes:

- `Binding` gains a `Null` variant.
- `binding_value` returns `Value::Null` for `Binding::Null`.
- `property_value` and `binding_property_value` return `Value::Null` for `Binding::Null`.
- `count(variable)` counts only non-null bindings.
- `count(DISTINCT variable)` ignores null bindings.

## Tests

Add parser coverage for:

- `OPTIONAL MATCH (n:Person) RETURN n`

Add planner coverage for:

- Carrying the `optional_match` flag.
- Keeping unbound return validation.

Add API coverage for:

- Optional node miss returns one null row.
- Optional property miss returns null.
- Optional relationship miss null-binds all pattern variables.
- Optional `count(n), count(*)` returns `0` and `1` for no matches.
- Removing `OPTIONAL MATCH` from unsupported-read-feature coverage.

## Acceptance Criteria

- `OPTIONAL MATCH` works as the first and only match clause.
- Existing `MATCH` behavior remains unchanged.
- Null optional bindings project and aggregate predictably.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
