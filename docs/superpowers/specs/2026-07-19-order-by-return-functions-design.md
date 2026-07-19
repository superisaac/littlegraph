# ORDER BY Return Functions Design

## Context

The query API supports several graph metadata functions in `RETURN`: `labels`, `type`, `properties`, `keys`, and `elementId`.

`ORDER BY` currently supports aliases and projected variables/properties, but rejects graph function expressions even when the same expression appears in `RETURN`.

## Goal

Allow ordering by a graph function expression when that exact expression is projected:

```cypher
MATCH (n:Person) RETURN elementId(n) ORDER BY elementId(n)
MATCH (a)-[r]->(b) RETURN type(r) AS rel_type ORDER BY type(r)
```

The order item must still also appear in `RETURN`, unless it matches a return alias through the existing alias rule.

## Non-Goals

- Ordering by non-projected graph functions
- Ordering by scalar expressions such as `ORDER BY 1` or `ORDER BY $param`
- Ordering by aggregate expressions
- Full Neo4j ordering semantics for lists and maps
- General expression evaluation in `ORDER BY`

## Planning

Planner validation changes from rejecting graph functions outright to validating their argument variable is bound by the `MATCH` pattern.

The existing projected-item check remains in place:

- `RETURN elementId(n) ORDER BY elementId(n)` succeeds.
- `RETURN n.name ORDER BY elementId(n)` fails because `elementId(n)` is not returned.
- `RETURN elementId(n) AS id ORDER BY id` continues to succeed through alias matching.

## Execution

No executor change is required for the sorting mechanism. It already sorts projected `Record` values by locating the `ORDER BY` item among `RETURN` items.

Existing deterministic ordering remains:

- Scalars order by scalar comparison.
- Lists, maps, nodes, and relationships use the existing stable fallback sort key.

## Tests

Add planner tests for:

- Accepting `ORDER BY elementId(n)` when `elementId(n)` is returned.
- Rejecting `ORDER BY elementId(n)` when it is not returned.

Update previous graph-function direct `ORDER BY` rejection tests to assert the non-projected case rather than the projected case.

Add API tests for:

- Sorting rows by `elementId(n)`.
- Sorting rows by `type(r)` when `type(r)` is returned with an alias.

## Acceptance Criteria

- Direct `ORDER BY` of projected graph functions works.
- Direct `ORDER BY` of non-projected graph functions still returns `Error::Validation`.
- Existing scalar and aggregate `ORDER BY` rejection behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
