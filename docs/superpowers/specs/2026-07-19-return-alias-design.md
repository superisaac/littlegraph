# RETURN Alias Design

## Context

The current read-only Cypher subset supports a single `MATCH`, optional `WHERE`, one `RETURN`, optional `ORDER BY`, optional `SKIP`, and optional `LIMIT`.

`RETURN` items currently support only bound variables and property projections:

```cypher
MATCH (n:Person) RETURN n, n.name
```

Result column names are derived directly from the returned expression, such as `n` or `n.name`.

## Goal

Add simple `RETURN ... AS ...` aliases for projected columns:

```cypher
MATCH (n:Person)
RETURN n.name AS name
ORDER BY name
```

This improves result usability and enables ordering by a returned alias without adding expression evaluation, aggregation, or `WITH`.

## Non-Goals

This milestone does not implement:

- Expression aliases such as `RETURN n.age + 1 AS next_age`
- Function calls such as `RETURN count(n) AS total`
- Aggregation
- `WITH`
- `DISTINCT`
- Quoted aliases
- Duplicate-column validation
- Alias references in `WHERE`
- Alias references in `MATCH` patterns

## Syntax

Aliases are optional and appear after a return item:

```cypher
MATCH (n) RETURN n AS node
MATCH (n) RETURN n.name AS name
MATCH (n)-[r]->(m) RETURN n.name AS from_name, r.since AS since, m.name AS to_name
```

Alias names use the existing identifier rule.

`AS` is case-insensitive, matching other keywords.

## AST

Extend `ReturnItem` with an optional alias:

```rust
pub struct ReturnItem {
    pub variable: String,
    pub property: Option<String>,
    pub alias: Option<String>,
}
```

The source expression remains the variable/property pair. The alias affects only projected column naming and alias lookup by `ORDER BY`.

`OrderItem` continues to store the same item type for now. For `ORDER BY name`, the parsed item is still `ReturnItem { variable: "name", property: None, alias: None }`; planner validation resolves whether that item is a bound variable return item or an alias.

## Planning

The planner keeps validating every `RETURN` item expression against variables bound by `MATCH`.

`ORDER BY` validation accepts an order item when either:

1. The order item exactly matches a returned expression, ignoring aliases.
2. The order item is a bare identifier that matches a return alias.

Examples:

```cypher
MATCH (n) RETURN n.name AS name ORDER BY name
MATCH (n) RETURN n.name AS name ORDER BY n.name
```

Both are valid.

This milestone does not validate duplicate aliases or alias/name collisions. If duplicate projected column names are returned, executor ordering uses the first matching projected column, consistent with the current column-position lookup behavior.

## Execution

Projection values are unchanged.

Projected column names use:

1. The alias when present.
2. The existing derived expression name otherwise.

Execution order remains:

1. Match graph patterns.
2. Apply `WHERE`.
3. Project `RETURN` items into records.
4. Apply optional `ORDER BY`.
5. Apply optional `SKIP`.
6. Apply optional `LIMIT`.

`ORDER BY` maps each order item to a projected column name:

- `ORDER BY name` maps to the alias `name` when present.
- `ORDER BY n.name` maps to the derived expression column `n.name`.

If an `ORDER BY` item was accepted by the planner but no projected column can be found, execution returns `Error::Execution`, preserving the existing defensive behavior.

## Errors

Unsupported alias forms return `Error::Parse` or `Error::UnsupportedQueryFeature` through existing parser behavior.

Invalid `RETURN` expressions keep returning `Error::Validation`.

Invalid `ORDER BY` references keep returning `Error::Validation`.

## Tests

Parser tests cover:

- `RETURN n.name AS name`
- Multiple aliases in one `RETURN`
- Case-insensitive `AS`

Planner tests cover:

- Accepting `ORDER BY` through an alias
- Continuing to accept `ORDER BY` through the original returned expression
- Rejecting unknown alias references

Executor tests cover:

- Alias column names in query results
- `ORDER BY` using an alias

Public API tests cover:

- `MATCH (n:Person) RETURN n.name AS name ORDER BY name`
- Multiple aliased columns
- Invalid `ORDER BY` alias reference

## Acceptance Criteria

- Existing supported queries continue to work without aliases.
- Aliased return columns use alias names in `QueryResult.columns`.
- `ORDER BY` can reference a returned alias.
- `ORDER BY` can still reference the original returned expression.
- Invalid `ORDER BY` references fail with `Error::Validation`.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
