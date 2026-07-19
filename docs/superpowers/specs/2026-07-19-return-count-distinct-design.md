# RETURN Count Distinct Design

## Context

The query API supports global `count(*)` and `count(variable)` as single aggregate return items. `RETURN DISTINCT` deduplicates projected rows, but `count(DISTINCT n)` is still unsupported.

## Goal

Support global `count(DISTINCT variable)`:

```cypher
MATCH (n:Person) RETURN count(DISTINCT n) AS people
MATCH (a)-[r:KNOWS]->(b) RETURN count(DISTINCT b)
```

The result is a single row containing the number of distinct bindings for the variable after `MATCH` and `WHERE`.

## Non-Goals

- `count(DISTINCT *)`
- `count(DISTINCT n.name)`
- Multiple aggregate return items
- Grouped aggregation such as `RETURN n.active, count(DISTINCT n)`
- `sum`, `avg`, `min`, `max`, or `collect`
- Aggregates in `WHERE`

## Syntax

Extend count parsing to accept:

```pest
count_expression = { kw_count ~ "(" ~ (kw_distinct ~ identifier | star_return | identifier) ~ ")" }
```

`DISTINCT` stays case-insensitive through the existing keyword rule.

## AST And Planning

Add:

```rust
ReturnExpression::CountDistinctVariable(String)
```

Planner validation:

- The variable must be bound by the `MATCH` pattern.
- It is an aggregate return item.
- Existing aggregate validation keeps aggregate returns single-item only.
- `ORDER BY count(DISTINCT n)` is allowed only when the same return expression is projected.

Default column name is `count(DISTINCT n)`.

## Execution

For `count(DISTINCT variable)`:

1. Iterate matched rows after `WHERE`.
2. Read the binding for `variable`.
3. Insert the binding into a `BTreeSet`.
4. Return the set length as `Value::Integer`.

Current rows bind nodes and relationships by internal IDs, so binding identity is stable and cheap to deduplicate.

## Tests

Add parser tests for:

- `count(DISTINCT n)` with alias and mixed keyword case.
- Rejecting unsupported distinct count forms.

Add planner tests for:

- Accepting `count(DISTINCT n)` on a bound variable.
- Rejecting `count(DISTINCT m)` for an unbound variable.
- Rejecting mixed aggregate/non-aggregate returns.
- Accepting direct `ORDER BY count(DISTINCT n)` when projected.

Add executor/API tests for:

- Counting distinct endpoint nodes in a pattern that can produce duplicates.
- Alias/default column naming.
- Zero matches return `0`.

## Acceptance Criteria

- `count(DISTINCT variable)` parses, plans, and executes through the public API.
- Unsupported distinct count forms still fail with structured errors.
- Existing `count(*)` and `count(variable)` behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
