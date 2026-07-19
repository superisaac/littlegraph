# ORDER BY Return Count Design

## Context

The query API supports global `count(*)` and `count(variable)` as single-item aggregate returns. It also supports ordering by projected variables, properties, graph functions, scalar expressions, and aliases.

Aggregate `ORDER BY` expressions are still rejected even when the same aggregate expression is the only returned item.

## Goal

Allow ordering by a returned global count expression:

```cypher
MATCH (n:Person) RETURN count(*) ORDER BY count(*)
MATCH (n:Person) RETURN count(n) AS total ORDER BY count(n)
```

This remains a single-row operation for the current non-grouped aggregate subset.

## Non-Goals

- Grouped aggregation such as `RETURN n.active, count(n)`
- `count(DISTINCT n)`
- `count(n.name)`
- `sum`, `avg`, `min`, `max`, or `collect`
- Aggregates in `WHERE`
- Ordering by non-returned aggregate expressions

## Planning

Planner validation changes from rejecting aggregate order expressions outright to validating:

- `count(*)` requires no variable validation.
- `count(variable)` must reference a bound variable.

The existing projected-item check remains the guard:

- `RETURN count(*) ORDER BY count(*)` succeeds.
- `RETURN count(n) ORDER BY count(*)` fails because `count(*)` is not returned.
- `RETURN count(n) AS total ORDER BY total` continues to succeed through alias matching.

Existing aggregate return validation still requires a single aggregate return item.

## Execution

No executor change is required. The count execution path already produces one projected record and calls `apply_order_by` using the return items.

## Tests

Add planner tests for:

- Accepting `ORDER BY count(*)` when `count(*)` is returned.
- Accepting `ORDER BY count(n)` when `count(n)` is returned.
- Rejecting `ORDER BY count(m)` for an unbound variable.
- Rejecting a non-returned count order expression.

Add API tests for:

- `RETURN count(*) ORDER BY count(*)`.
- `RETURN count(n) AS total ORDER BY count(n)`.

## Acceptance Criteria

- Direct `ORDER BY` of projected global count expressions works.
- Direct `ORDER BY` of non-projected or unbound count expressions fails with `Error::Validation`.
- Existing aggregate restrictions remain unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
