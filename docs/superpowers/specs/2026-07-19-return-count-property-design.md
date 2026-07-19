# RETURN Count Property Design

## Context

The read-only Cypher subset supports global `count(*)`, `count(variable)`, and `count(DISTINCT variable)`.
The next narrow aggregation gap is counting a projected property expression.

## Scope

Support global property counts:

```cypher
MATCH (n:Person) RETURN count(n.name)
MATCH (n:Person) RETURN count(n.deleted) AS deleted
MATCH (n:Missing) RETURN count(n.name)
```

`count(variable.property)` counts matched rows where the property expression evaluates to a non-null value.
Missing properties count as `Null` and are not included.

Still unsupported:

- `count(DISTINCT n.name)`
- `count(n.name + 1)` or other expression counts
- grouped aggregation such as `RETURN n.active, count(n.name)`
- aggregate functions other than `count`

## Design

Add `ReturnExpression::CountProperty { variable, key }`.
Extend the grammar so `count(...)` accepts a property argument in addition to star, variable, and distinct variable.

Planner validation reuses existing return variable validation for the property variable.
`CountProperty` is a global aggregate, so the existing mixed aggregate rejection applies.
Direct `ORDER BY count(n.name)` is valid only when the exact count property expression is projected.

Executor counting evaluates each bound entity property and increments only when the property exists and is not `Value::Null`.
The default column name is `count(n.name)`.

## Tests

- Parser accepts `count(n.name)` with alias.
- Parser continues to reject `count(DISTINCT n.name)`.
- Planner accepts bound property count and rejects unbound variables.
- Planner rejects mixed aggregate/non-aggregate property counts.
- Planner accepts returned direct `ORDER BY count(n.name)` and rejects non-returned variants.
- API returns correct counts for present, missing, and null-like missing properties.

## Acceptance Criteria

- `count(variable.property)` parses, plans, and executes through the public API.
- Missing properties are counted as null and excluded.
- Existing count forms keep their current behavior.
- Unsupported count forms still fail with structured errors.
