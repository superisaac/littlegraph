# RETURN DISTINCT Design

## Context

The current read-only Cypher subset supports:

- One `MATCH`
- Optional `WHERE`
- `RETURN` variables and property projections
- Optional `RETURN ... AS ...` aliases
- Optional `ORDER BY`
- Optional `SKIP`
- Optional `LIMIT`

This milestone adds simple projected-row deduplication with `RETURN DISTINCT`.

## Goal

Support `DISTINCT` immediately after `RETURN`:

```cypher
MATCH (n:Person)
RETURN DISTINCT n.name AS name
ORDER BY name
```

`DISTINCT` removes duplicate projected result rows before ordering and pagination.

## Non-Goals

This milestone does not implement:

- Aggregation such as `count(DISTINCT n)`
- `DISTINCT` outside `RETURN`
- `WITH DISTINCT`
- `ORDER BY` expressions that are not returned
- `RETURN *`
- Expression evaluation beyond existing variable/property projections
- Query optimization for deduplication
- Write queries

## Syntax

`DISTINCT` is optional and appears after `RETURN` and before the first return item:

```cypher
MATCH (n) RETURN DISTINCT n
MATCH (n) RETURN DISTINCT n.name
MATCH (n) RETURN DISTINCT n.name AS name, n.age AS age
MATCH (n) RETURN DISTINCT n.name AS name ORDER BY name SKIP 1 LIMIT 10
```

The keyword is case-insensitive.

Unsupported positions, such as `RETURN n DISTINCT` or `ORDER BY DISTINCT n.name`, continue to return `Error::Parse` or `Error::UnsupportedQueryFeature`.

## AST

Add a boolean flag to `Query`:

```rust
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub distinct: bool,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
}
```

`ReturnItem` remains unchanged. `DISTINCT` applies to the full projected row, not to individual return items.

## Planning

The planner carries the `distinct` flag into `Plan`:

```rust
pub struct Plan {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub distinct: bool,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
    pub bound_variables: Vec<String>,
}
```

Existing return-variable, alias, `ORDER BY`, `SKIP`, and `LIMIT` validation remains unchanged.

## Execution

Execution order becomes:

1. Match graph patterns.
2. Apply `WHERE`.
3. Project `RETURN` items into records.
4. Apply optional `DISTINCT`.
5. Apply optional `ORDER BY`.
6. Apply optional `SKIP`.
7. Apply optional `LIMIT`.

`DISTINCT` compares the full `Record.values` vector. Two rows are duplicates when their projected values compare equal with the existing `Value` equality semantics.

The first occurrence is preserved. This makes `RETURN DISTINCT` deterministic for the current in-memory scan order and keeps later `ORDER BY` behavior straightforward.

`Value` contains floats and intentionally does not implement `Eq` or `Hash`, so this milestone uses a simple ordered `Vec<Vec<Value>>` seen list instead of introducing a hash key or changing value traits.

## Errors

No new error variant is required.

Unsupported `DISTINCT` syntax returns existing parse or unsupported-feature errors.

Validation errors for unbound return variables and invalid `ORDER BY` references remain unchanged.

## Tests

Parser tests cover:

- Parsing `RETURN DISTINCT n.name`
- Parsing case-insensitive `DISTINCT`
- Combining `DISTINCT` with aliases, `ORDER BY`, `SKIP`, and `LIMIT`

Planner tests cover:

- Carrying the `distinct` flag in `Plan`
- Continuing to validate aliases and `ORDER BY` with `DISTINCT`

Executor tests cover:

- Removing duplicate single-column rows
- Removing duplicate multi-column rows
- Applying `DISTINCT` before `ORDER BY`, `SKIP`, and `LIMIT`

Public API tests cover:

- `MATCH (n:Person) RETURN DISTINCT n.name AS name ORDER BY name`
- `MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active SKIP 1 LIMIT 1`

## Acceptance Criteria

- Existing queries without `DISTINCT` continue to work.
- `RETURN DISTINCT` removes duplicate projected rows.
- Deduplication occurs before `ORDER BY`, `SKIP`, and `LIMIT`.
- Aliased distinct columns keep alias column names.
- Invalid `ORDER BY` references still fail with `Error::Validation`.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
