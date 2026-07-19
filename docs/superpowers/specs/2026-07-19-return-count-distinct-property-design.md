# RETURN Count Distinct Property Design

## Context

The read-only query path supports global `count(*)`, `count(variable)`, `count(DISTINCT variable)`, and `count(variable.property)`.
The remaining narrow count variant is `count(DISTINCT variable.property)`.

## Scope

Support global distinct property counts:

```cypher
MATCH (n:Person) RETURN count(DISTINCT n.active) AS active_values
MATCH (n:Person) RETURN count(DISTINCT n.name)
MATCH (n:Missing) RETURN count(DISTINCT n.name)
```

`count(DISTINCT variable.property)` evaluates the property for each matched row, drops null values, deduplicates the remaining values, and returns the number of distinct values.
Missing properties evaluate as `Null` and are excluded.

Still unsupported:

- grouped aggregation such as `RETURN n.active, count(DISTINCT n.name)`
- distinct count over arbitrary expressions
- aggregate functions other than `count`

## Design

Add `ReturnExpression::CountDistinctProperty { variable, key }`.
Extend `count_distinct_variable` into a distinct count argument that can parse either an identifier or a property return.

Planner validation mirrors `CountProperty`:
the variable must be bound by `MATCH`, it is treated as an aggregate, and direct `ORDER BY count(DISTINCT n.name)` is valid only when the exact expression is returned.

Executor behavior mirrors Cypher count semantics for nulls:
read each bound entity property, ignore `Value::Null`, keep the first instance of each distinct value according to the executor's existing deterministic value comparison, then count those distinct values.
This avoids adding `Ord` to `Value`.

Default column name is `count(DISTINCT n.name)`.

## Tests

- Parser accepts `count(DISTINCT n.name)` with alias and mixed keyword case.
- Planner accepts bound distinct property count and rejects unbound variables.
- Planner rejects mixed aggregate/non-aggregate returns.
- Planner accepts returned direct `ORDER BY count(DISTINCT n.name)` and rejects non-returned variants.
- API counts distinct non-null property values, supports aliases/default column names, and returns zero for no matches.

## Acceptance Criteria

- `count(DISTINCT variable.property)` parses, plans, and executes through the public API.
- Missing/null property values are excluded before deduplication.
- Existing count variants keep their current behavior.
