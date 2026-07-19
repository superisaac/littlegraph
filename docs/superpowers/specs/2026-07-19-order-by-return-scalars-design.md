# ORDER BY Return Scalars Design

## Context

`RETURN` supports scalar literals and parameters. `ORDER BY` can sort projected variables, properties, aliases, and now projected graph functions.

Scalar `ORDER BY` expressions are still rejected even when the same scalar expression appears in `RETURN`.

## Goal

Allow ordering by a scalar expression when that exact expression is projected:

```cypher
MATCH (n:Person) RETURN n.name, 1 ORDER BY 1
MATCH (n:Person) RETURN n.name, $tag ORDER BY $tag
```

The order item must still appear in `RETURN`, unless it matches an alias through the existing alias rule.

## Non-Goals

- Standalone `RETURN` without `MATCH`
- Arithmetic expressions
- Function calls beyond the supported graph metadata functions
- Ordering by non-projected scalar expressions
- Aggregation or grouping

## Planning

Planner validation changes from rejecting scalar order expressions outright to accepting literal and parameter scalar expressions. The existing projected-item check remains the actual guard:

- `RETURN n.name, 1 ORDER BY 1` succeeds.
- `RETURN n.name ORDER BY 1` fails because `1` is not projected.
- `RETURN $tag AS tag ORDER BY tag` continues to succeed through alias matching.

## Execution

No sorter change is needed. Projected scalar values already appear in `Record` values, and the executor sorts records by projected column index.

Return parameter validation remains upfront, so `RETURN $tag ORDER BY $tag` still requires `$tag` even if no rows match.

## Tests

Add planner tests for:

- Accepting a returned scalar literal order expression.
- Accepting a returned scalar parameter order expression.
- Rejecting a non-returned scalar order expression.

Add API tests for:

- Direct ordering by a returned scalar literal.
- Direct ordering by a returned scalar parameter.
- Missing returned parameter validation with direct scalar `ORDER BY`.

## Acceptance Criteria

- Direct `ORDER BY` of projected scalar return expressions works.
- Direct `ORDER BY` of non-projected scalar expressions still returns `Error::Validation`.
- Existing alias, variable, property, graph function, and aggregate ordering behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
