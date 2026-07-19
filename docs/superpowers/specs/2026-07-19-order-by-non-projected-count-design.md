# ORDER BY Non-Projected Count Design

## Context

The query API supports global `count` returns and already accepts direct `ORDER BY` for the same projected count expression.

The remaining unsupported case is a global aggregate query ordered by a different count expression:

```cypher
MATCH (n:Person) RETURN count(n) ORDER BY count(*)
```

## Goal

Allow non-projected `count` expressions in `ORDER BY` when the query is already a single global aggregate query.

Supported forms:

- `ORDER BY count(*)`
- `ORDER BY count(n)`
- `ORDER BY count(DISTINCT n)`
- `ORDER BY count(n.property)`
- `ORDER BY count(DISTINCT n.property)`

The returned columns remain unchanged. `ORDER BY count(*)` does not add a `count(*)` column when it is not returned.

## Non-Goals

- Grouped aggregation such as `RETURN n, count(n) ORDER BY count(*)`
- Non-count aggregate functions
- Non-projected non-aggregate sorting, such as `RETURN n.name ORDER BY n.age`
- Aggregates outside `RETURN` and `ORDER BY`

## Planning

The planner keeps the existing single aggregate return restriction.

For each `ORDER BY` item:

- Aliases still match projected return aliases.
- Returned expressions still match as before.
- A non-returned count expression is accepted only when every projected return item is also a count expression.
- Count expressions still validate referenced variables against the `MATCH` bindings.
- Non-count expressions still must appear in `RETURN` unless they are aliases.

This keeps non-aggregate behavior unchanged while unblocking aggregate-only queries.

## Execution

The aggregate execution path currently projects one record before sorting. To support a non-projected aggregate sort expression, the executor will compute count values from the matched binding rows directly.

Because the current aggregate subset is global and produces one row, sorting has no observable row-order effect. The executor still evaluates the `ORDER BY` count expressions so validation-time guarantees match execution behavior and future multi-row aggregate support has a clear extension point.

## Tests

Add planner coverage for:

- Accepting `RETURN count(n) ORDER BY count(*)`.
- Accepting non-projected count variable, distinct variable, property, and distinct property order expressions in aggregate-only returns.
- Rejecting non-projected count order expressions for non-aggregate returns.
- Continuing to reject unbound count order variables.

Add API coverage for:

- `RETURN count(n) ORDER BY count(*)` returning only the projected `count(n)` column.
- Removing that query from the unsupported-read-feature list.

## Acceptance Criteria

- Global aggregate queries can order by non-projected `count` expressions.
- Non-aggregate queries still reject non-projected `ORDER BY` expressions.
- Grouped aggregation remains unsupported.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
