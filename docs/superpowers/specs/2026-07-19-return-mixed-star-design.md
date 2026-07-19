# RETURN Mixed Star Design

## Context

`RETURN *` expands to all named bindings in pattern order.
Explicit `RETURN` items support variables, properties, scalar returns, graph functions, and supported global count forms.
The parser still rejects mixed star projections such as `RETURN *, n.name`.

## Scope

Support mixed `*` in non-aggregate return lists:

```cypher
MATCH (a)-[r]->(b) RETURN *, b.name
MATCH (a)-[r]->(b) RETURN a, *, type(r) AS rel_type
MATCH (n:Person) RETURN DISTINCT *, n.active
```

`*` expands in place to the bound variables in deterministic pattern order.
Duplicate columns are allowed, matching the current behavior for repeated explicit return expressions.

Still unsupported:

- Aliasing `*`, such as `RETURN * AS all`
- `n.*` property expansion
- Mixing aggregate return items with star or other non-aggregate items
- `WITH *`

## Design

Add `ReturnExpression::Star` as a parser-only marker for `*` when it appears inside `RETURN` item lists.
Keep `ReturnProjection::Star` for the exact `RETURN *` form.

Update the grammar so `return_items` can contain either `*` or a normal aliased return expression.
`*` does not accept aliases because it is parsed as its own return-item alternative.

Planner `expand_returns` expands both exact `ReturnProjection::Star` and any `ReturnExpression::Star` item into variable return items using the already collected bound variables.
Expansion preserves item order: items before `*` stay before the expanded bindings, and items after `*` stay after them.

Executor receives only normal expanded return items, so no execution changes are needed.

## Tests

- Parser accepts `RETURN *, n.name` and `RETURN n, *, type(r) AS rel_type`.
- Planner expands mixed star in place and keeps aliases on following items.
- Planner rejects aggregate mixes such as `RETURN *, count(n)`.
- API returns columns and values for mixed star, distinct mixed star, ordering, skip, and limit.
- Unsupported list no longer includes `RETURN *, n`; `RETURN n.*` remains unsupported.

## Acceptance Criteria

- Mixed `RETURN *` item lists parse, plan, and execute through the public API.
- Expansion order is deterministic and matches item order.
- Existing exact `RETURN *` behavior remains unchanged.
