# RETURN Count Design

## Context

The read-only Cypher subset supports matching, filtering, explicit return projections, `RETURN *`, aliases, distinct rows, ordering, skip, and limit. It does not support aggregation.

Counting matched rows is a common inspection query for an in-memory graph database, and it can be implemented without adding grouping or expression arithmetic.

## Goal

Support global count aggregation in `RETURN`:

```cypher
MATCH (n:Person) RETURN count(*)
MATCH (n:Person) RETURN count(n) AS total
MATCH (n:Person) WHERE n.active = true RETURN count(n) AS active
```

The result is a single row with one integer value.

## Non-Goals

- Grouped aggregation such as `RETURN n.active, count(n)`
- Multiple aggregate return items
- `count(DISTINCT n)`
- `count(n.name)`
- Aggregation in `WHERE`, `ORDER BY`, or `WITH`
- `sum`, `avg`, `min`, `max`, `collect`, or other functions
- Write queries

## Syntax

`return_item` gains a count expression:

```text
count(*)
count(identifier)
count(identifier) AS alias
```

The `count` keyword is case-insensitive.

## AST

Replace variable/property fields in `ReturnItem` with a return expression enum:

```rust
pub enum ReturnExpression {
    Variable(String),
    Property { variable: String, key: String },
    CountStar,
    CountVariable(String),
}

pub struct ReturnItem {
    pub expression: ReturnExpression,
    pub alias: Option<String>,
}
```

`ReturnProjection::Star` remains separate. Planner expansion of `RETURN *` creates `ReturnExpression::Variable` items.

## Planning

Planner validation checks:

- Variable returns reference a bound variable.
- Property returns reference a bound variable.
- `count(variable)` references a bound variable.
- Any return list containing a count expression must contain exactly one item.

This avoids grouping semantics and keeps result shape clear.

## Execution

Execution keeps the existing flow:

1. Match graph patterns.
2. Apply `WHERE`.
3. If the return list is one count expression, produce one `Record` with `Value::Integer(count)`.
4. Otherwise project rows normally.
5. Apply `DISTINCT`, `ORDER BY`, `SKIP`, and `LIMIT`.

`count(*)` counts every matched row after `WHERE`.

`count(variable)` counts rows where the variable is bound in the row. In the current non-optional matcher this is the same as `count(*)`, but it gives the right shape for future optional-match work.

The default column names are:

- `count(*)`
- `count(n)`

Aliases override the column name.

## Errors

- `RETURN count(n), n` returns `Error::Validation`.
- `RETURN count(m)` when `m` is not bound returns `Error::Validation`.
- Unsupported count forms return `Error::Parse` or `Error::UnsupportedQueryFeature`.

## Tests

Parser tests:

- Parse `RETURN count(*)`.
- Parse case-insensitive `RETURN CoUnT(n) AS total`.
- Reject `count(DISTINCT n)` and `count(n.name)`.

Planner tests:

- Accept `count(*)` and `count(n)`.
- Reject `count(m)` for unbound variable.
- Reject mixed aggregation and non-aggregation returns.

Executor/API tests:

- Count all matched rows.
- Count filtered rows.
- Use alias column names.

## Success Criteria

- `MATCH (n:Person) RETURN count(*)` returns one row containing `3`.
- `MATCH (n:Person) WHERE n.active = true RETURN count(n) AS active` returns one row containing `2`.
- Existing explicit `RETURN` and `RETURN *` queries keep the same behavior.
- Full `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
