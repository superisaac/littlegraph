# SKIP Design

## Context

`littlegraph` currently supports a read-only Cypher subset over an in-memory graph loaded from JSONL:

- Single `MATCH`
- Optional `WHERE`
- Single `RETURN`
- Optional `ORDER BY`
- Optional `LIMIT`

This milestone adds `SKIP` for simple result pagination.

## Goal

Support skipping projected result rows before applying `LIMIT`:

```cypher
MATCH (n:Person)
RETURN n.name
ORDER BY n.name
SKIP 10
LIMIT 20
```

The public API remains unchanged. Users continue to call `Graph::query(query, params)`.

## Non-Goals

This milestone does not implement:

- `OFFSET` as an alias for `SKIP`
- Arithmetic or expression values in `SKIP`
- Query planning optimizations for pagination
- `DISTINCT`
- Aggregation
- `OPTIONAL MATCH`
- Multiple `MATCH` clauses
- `WITH`
- Write clauses

## Supported Syntax

`SKIP` is optional and appears after `RETURN` and optional `ORDER BY`, before optional `LIMIT`:

```cypher
MATCH (n) RETURN n.name SKIP 10
MATCH (n) RETURN n.name SKIP $skip
MATCH (n) RETURN n.name ORDER BY n.name SKIP 10 LIMIT 20
```

Clause order is fixed:

```text
MATCH ... WHERE ... RETURN ... ORDER BY ... SKIP ... LIMIT ...
```

`SKIP` can be used without `ORDER BY` and without `LIMIT`.

## SKIP Values

Supported `SKIP` values:

- Non-negative integer literals
- Parameters whose runtime value is a non-negative integer

Negative values, floats, strings, booleans, null, nodes, relationships, lists, and maps return `Error::Validation`.

Syntactically recognizable scalar literals of the wrong type, such as `SKIP 1.5`, `SKIP true`, `SKIP null`, and `SKIP 'two'`, should parse and then fail during planning with `Error::Validation`.

## AST Changes

Reuse the existing limit-style representation by renaming it to a general row offset/count value:

```rust
pub enum RowCount {
    Literal(i64),
    Parameter(String),
    InvalidLiteral(String),
}
```

Extend `Query`:

```rust
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
}
```

The existing `Limit` enum can be renamed to `RowCount`. This is an internal API change; no public API changes are needed.

## Parser Behavior

The grammar parses optional `skip_clause` after optional `order_clause` and before optional `limit_clause`.

Unsupported clause order, such as `LIMIT 10 SKIP 5`, returns `Error::Parse` or `Error::UnsupportedQueryFeature`.

The parser should accept integer, parameter, and existing scalar literal values for `SKIP`, matching `LIMIT` behavior.

## Planner Validation

The planner validates:

- `SKIP` integer literals are non-negative.
- `SKIP` invalid scalar literal types return `Error::Validation`.
- Existing `LIMIT` validation remains unchanged.

The `Plan` carries `skip` and `limit` to the executor.

## Executor Behavior

Execution order:

1. Match rows.
2. Apply optional `WHERE`.
3. Project `RETURN` items into records.
4. Apply optional `ORDER BY`.
5. Apply optional `SKIP`.
6. Apply optional `LIMIT`.

`SKIP $param` is resolved at execution time. Missing parameters and non-integer parameters return `Error::Validation`.

If `SKIP` is greater than the number of rows, the result has zero rows.

## Tests

Add parser tests for:

- `SKIP 10`
- `SKIP $skip`
- `ORDER BY ... SKIP ... LIMIT ...`
- Invalid scalar literals such as `SKIP 1.5` parsing into an invalid row-count literal

Add planner tests for:

- Accepting non-negative literal `SKIP`
- Rejecting negative literal `SKIP`
- Rejecting invalid scalar literal `SKIP` values with `Error::Validation`
- Continuing to reject invalid `LIMIT` values with `Error::Validation`

Add executor tests for:

- Literal `SKIP`
- Parameter `SKIP`
- `SKIP` with `LIMIT`
- `SKIP` beyond row count
- Missing `SKIP` parameter
- Invalid `SKIP` parameter type

Add public API integration tests for:

- `MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 1`
- `MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP $skip LIMIT 1`
- Rejection of invalid `SKIP` parameter values

## Acceptance Criteria

The milestone is complete when:

- Existing `MATCH`, `WHERE`, `ORDER BY`, and `LIMIT` queries continue to work.
- `SKIP` skips projected rows after ordering and before limiting.
- `SKIP` works with literal and parameter values.
- Invalid `SKIP` values return `Error::Validation`.
- Unit and integration tests cover parser, planner, executor, and public API behavior.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
