# RETURN Star Design

## Context

The read-only Cypher subset supports a single `MATCH`, optional `WHERE`, `RETURN` items, `ORDER BY`, `SKIP`, `LIMIT`, aliases, `DISTINCT`, `IN`, and string predicates.

`RETURN *` is still rejected by the parser. It is a useful small addition because it lets callers inspect all named bindings in a matched pattern without listing every variable.

## Goal

Support `RETURN *` for named variables bound by the `MATCH` pattern.

Examples:

```cypher
MATCH (n:Person) RETURN *
MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN *
MATCH (a)-[r]->(b) RETURN * ORDER BY a SKIP 1 LIMIT 2
MATCH (n:Person) RETURN DISTINCT *
```

## Non-Goals

- `RETURN *, n.name`
- `RETURN n.*, r.*`
- Map projections
- Aggregation
- `WITH *`
- Expanding anonymous pattern elements
- Write query support

## Syntax

`return_clause` accepts either:

```text
RETURN [DISTINCT] *
RETURN [DISTINCT] return_item (, return_item)*
```

Mixing star with explicit return items is not supported in this milestone.

## AST

Add a `ReturnProjection` enum:

```rust
pub enum ReturnProjection {
    Items(Vec<ReturnItem>),
    Star,
}
```

`Query` stores `returns: ReturnProjection`.

`Plan` continues to store `returns: Vec<ReturnItem>`. The planner expands `Star` into concrete `ReturnItem` values.

## Planning

The planner already collects bound variables from `MATCH` in deterministic pattern order:

1. Start node variable
2. Each relationship variable
3. Each chained node variable

For `RETURN *`, use that bound-variable order to create return items with no property and no alias:

```rust
ReturnItem {
    variable,
    property: None,
    alias: None,
}
```

This keeps executor projection, `DISTINCT`, `ORDER BY`, `SKIP`, and `LIMIT` unchanged.

Anonymous pattern elements are not returned because they do not create bound variables.

## Ordering

`ORDER BY` continues to require the order item to be projected. With `RETURN *`, every named binding is projected, so `ORDER BY a`, `ORDER BY r`, and `ORDER BY b` are valid when those variables are bound.

`ORDER BY n.name` is not valid with `RETURN *` unless `n.name` is explicitly projected in a future mixed-return milestone.

## Result Shape

Columns are the expanded variable names:

```text
["a", "r", "b"]
```

Rows contain existing entity values:

- `Value::Node`
- `Value::Relationship`

## Errors

- `RETURN *, n` returns `Error::Parse` or `Error::UnsupportedQueryFeature`.
- `ORDER BY n.name` with `RETURN *` returns `Error::Validation`.
- Existing write-query rejection remains unchanged.

## Tests

Parser tests:

- Parse `RETURN *`.
- Parse `RETURN DISTINCT *`.
- Reject mixed star and explicit returns.

Planner tests:

- Expand `RETURN *` into bound variables in pattern order.
- Accept `ORDER BY` for an expanded variable.
- Reject `ORDER BY` for a property when only `RETURN *` is projected.

Executor/API tests:

- Return all named node and relationship bindings as entity values.
- Apply `DISTINCT` to expanded star rows.
- Apply `ORDER BY`, `SKIP`, and `LIMIT` after star projection.

## Success Criteria

- `MATCH (n:Person) RETURN *` returns column `n`.
- `MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN *` returns columns `a`, `r`, `b`.
- Existing explicit `RETURN` queries keep the same behavior.
- Full `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
