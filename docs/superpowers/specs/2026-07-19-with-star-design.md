# WITH Star Design

## Context

The current read-only query path supports one `MATCH`, optional `WHERE`, `RETURN`, `ORDER BY`, `SKIP`, and `LIMIT`.
`WITH` is still rejected, including the simple pass-through form `WITH *`.

## Scope

Support only pass-through `WITH *` between `MATCH`/`WHERE` and `RETURN`:

```cypher
MATCH (n:Person) WITH * RETURN n.name
MATCH (n:Person) WHERE n.active = true WITH * RETURN n
MATCH (a)-[r]->(b) WITH * RETURN *, type(r)
```

`WITH *` keeps every currently bound variable available to the following `RETURN`.
It does not project, rename, filter, aggregate, order, skip, or limit rows.

Still unsupported:

- `WITH n`, `WITH n.name AS name`, or any explicit `WITH` item list
- `WITH DISTINCT *`
- `WITH * WHERE ...`
- `ORDER BY`, `SKIP`, or `LIMIT` attached to `WITH`
- multiple `WITH` clauses

## Design

Add an optional `with_star_clause` to the grammar after `WHERE` and before `RETURN`.
The parser recognizes it but does not need to store it in the AST because it has no semantic effect in this narrow form.

Existing planning and execution remain unchanged:
the pattern still determines bound variables, `WHERE` still filters matched rows, and `RETURN` still controls projection.

Unsupported `WITH` forms should keep failing as parse or unsupported-feature errors.

## Tests

- Parser accepts `MATCH (n) WITH * RETURN n`.
- Parser accepts `MATCH (n) WHERE n.active = true WITH * RETURN n`.
- Parser rejects explicit `WITH n RETURN n`.
- API executes pass-through `WITH *`.
- API executes `WITH *` with `WHERE`, `RETURN *`, `ORDER BY`, `SKIP`, and `LIMIT`.
- Unsupported read feature list no longer includes `MATCH (n:Person) WITH * RETURN n`.

## Acceptance Criteria

- `WITH *` pass-through parses and executes through the public API.
- Existing queries without `WITH` keep their current behavior.
- Unsupported `WITH` forms remain rejected.
