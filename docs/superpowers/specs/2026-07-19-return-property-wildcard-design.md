# RETURN Property Wildcard Design

## Context

The query API supports `properties(n)` and `properties(r)` for returning all properties of a bound node or relationship as a `Value::Map`.
`RETURN n.*` is still rejected.

## Scope

Support property wildcard return expressions:

```cypher
MATCH (n:Person) RETURN n.*
MATCH (a)-[r]->(b) RETURN r.* AS rel_props
MATCH (n:Person) RETURN n.*, n.name
```

`variable.*` returns a map of the bound entity's properties.
It is intentionally equivalent to `properties(variable)` at execution time, but keeps the default column name as `variable.*`.

Still unsupported:

- Expanding properties into multiple result columns
- `n.*` in `WHERE`, inline property maps, `ORDER BY`, `SKIP`, or `LIMIT`
- Aggregate mixing such as `RETURN count(n), n.*`

## Design

Add `ReturnExpression::PropertyWildcard(String)`.
Extend `return_expression` with a `property_wildcard_return = identifier ~ "." ~ "*"` rule before normal property returns.

Planner validation mirrors `properties(variable)`:
the variable must be bound by the `MATCH` pattern, and the expression is non-aggregate.

Executor evaluates the bound entity and returns a `Value::Map` clone of its properties, reusing the existing `properties_value` helper.
Wrong binding kinds do not apply because both nodes and relationships have properties.

Default column name is `n.*`.
Aliases work normally.

## Tests

- Parser accepts `RETURN n.*` and `RETURN r.* AS props`.
- Planner accepts bound property wildcard and rejects unbound variables.
- Planner rejects mixed aggregate/property wildcard returns.
- API returns node and relationship property maps.
- API supports aliases and mixed return items.
- Unsupported read feature list no longer includes `RETURN n.*`.

## Acceptance Criteria

- `RETURN variable.*` parses, plans, and executes through the public API.
- The returned value is a property map.
- Existing `properties(variable)` behavior remains unchanged.
