# ORDER BY And LIMIT Design

## Context

`littlegraph` currently supports JSONL-backed in-memory graph loading and a read-only Cypher subset:

- Single `MATCH`
- Optional `WHERE`
- Single `RETURN`
- Pattern matching over nodes and relationships
- Projection of variables and properties

This milestone adds result ordering and truncation after projection.

## Goal

Support practical result shaping for read queries:

```cypher
MATCH (n:Person)
WHERE n.active = true
RETURN n.name, n.age
ORDER BY n.age DESC, n.name ASC
LIMIT 10
```

The public API remains unchanged. Users continue to call `Graph::query(query, params)`.

## Non-Goals

This milestone does not implement:

- `SKIP`
- Aggregation
- `DISTINCT`
- Expressions or arithmetic in `RETURN`
- Ordering by expressions not present in `RETURN`
- Multiple `MATCH` clauses
- Multiple `RETURN` clauses
- `WITH`
- Write clauses

## Supported Syntax

`ORDER BY` and `LIMIT` are optional and appear after `RETURN`:

```cypher
MATCH (n) RETURN n.name ORDER BY n.name
MATCH (n) RETURN n.name ORDER BY n.name DESC
MATCH (n) RETURN n.name, n.age ORDER BY n.age DESC, n.name ASC LIMIT 10
MATCH (n) RETURN n.name LIMIT $limit
```

Clause order is fixed:

```text
MATCH ... WHERE ... RETURN ... ORDER BY ... LIMIT ...
```

`LIMIT` without `ORDER BY` is supported.

## Ordering Items

Supported `ORDER BY` items:

- A returned variable, such as `ORDER BY n`
- A returned property projection, such as `ORDER BY n.name`

Each ordering item may include:

- `ASC`
- `DESC`

If omitted, direction defaults to ascending.

Ordering by a variable or property not included in `RETURN` is rejected during planning. This keeps executor ordering simple and avoids hidden projection dependencies.

## LIMIT Values

Supported `LIMIT` values:

- Non-negative integer literals
- Parameters whose runtime value is a non-negative integer

Negative limits, floats, strings, booleans, null, nodes, relationships, lists, and maps return `Error::Validation`.

## AST Changes

Extend `Query`:

```rust
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<Limit>,
}
```

Add:

```rust
pub struct OrderItem {
    pub item: ReturnItem,
    pub direction: OrderDirection,
}

pub enum OrderDirection {
    Ascending,
    Descending,
}

pub enum Limit {
    Literal(i64),
    Parameter(String),
}
```

## Parser Behavior

The grammar parses optional `order_clause` and `limit_clause` after `return_clause`.

Unsupported clause order, such as `LIMIT 10 ORDER BY n.name`, returns `Error::Parse` or `Error::UnsupportedQueryFeature`.

The write-clause detector must continue to avoid rejecting identifiers, properties, parameters, or strings containing write keywords.

## Planner Validation

The planner validates:

- Every `ORDER BY` item references a variable bound in `MATCH`.
- Every `ORDER BY` item exactly matches one item in `RETURN`.
- `LIMIT` integer literals are non-negative.

The `Plan` carries `order_by` and `limit` to the executor.

## Executor Behavior

Execution order:

1. Match rows.
2. Apply optional `WHERE`.
3. Project `RETURN` items into records.
4. Apply `ORDER BY` to projected records.
5. Apply `LIMIT`.

Ordering compares projected `Value`s:

- Integer and float values compare numerically.
- Strings compare lexicographically.
- Booleans compare `false < true`.
- `Value::Null` sorts before non-null values in ascending order and after non-null values in descending order.
- Nodes, relationships, lists, maps, and incompatible scalar type pairs are ordered by a stable type rank, then by their debug representation if needed. This keeps sorting deterministic without claiming full openCypher semantics.

`LIMIT $param` is resolved at execution time after parameter validation.

## Tests

Add parser tests for:

- `ORDER BY n.name`
- `ORDER BY n.age DESC, n.name ASC`
- `LIMIT 10`
- `LIMIT $limit`

Add planner tests for:

- Accepting ordering by returned items.
- Rejecting ordering by non-returned items.
- Rejecting ordering by unbound variables.
- Rejecting negative literal limits.

Add executor tests for:

- Ascending and descending ordering.
- Multiple ordering keys.
- Null ordering.
- Literal limit.
- Parameter limit.
- Invalid limit parameter type.

Add public API integration tests for:

- `MATCH (n:Person) RETURN n.name ORDER BY n.name`
- `MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC LIMIT 2`
- `MATCH (n:Person) RETURN n.name LIMIT $limit`
- Rejection when ordering by a non-returned item.

## Acceptance Criteria

The milestone is complete when:

- Existing `MATCH ... RETURN` and `MATCH ... WHERE ... RETURN` queries continue to work.
- `ORDER BY` sorts projected results deterministically.
- `LIMIT` truncates projected results.
- Invalid `ORDER BY` references fail during planning.
- Invalid `LIMIT` values fail with `Error::Validation`.
- Unit and integration tests cover parser, planner, executor, and public API behavior.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
