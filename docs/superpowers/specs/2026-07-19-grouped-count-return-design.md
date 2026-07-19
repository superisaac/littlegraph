# Grouped Count Return Design

## Context

The query API supports global `count` expressions, including `count(*)`, `count(n)`, `count(DISTINCT n)`, `count(n.property)`, and `count(DISTINCT n.property)`.

It still rejects mixed aggregate and non-aggregate returns such as:

```cypher
MATCH (n:Person) RETURN count(n), n
```

## Goal

Support read-only grouped count returns. When a `RETURN` list contains one or more count expressions, every non-count return expression becomes part of the grouping key.

Examples:

```cypher
MATCH (n:Person) RETURN count(n), n
MATCH (n:Person) RETURN n.active, count(n) AS total ORDER BY n.active
MATCH (n:Person) RETURN n.active, count(n.name), count(DISTINCT n.name)
```

## Semantics

- If every return expression is a count expression, the query remains a single global aggregate row.
- If the return list mixes count and non-count expressions, rows are grouped by the projected non-count expression values.
- Count expressions are evaluated over the matched rows in each group.
- `count(*)` counts every row in the group.
- `count(variable)` counts rows where the variable is bound.
- `count(DISTINCT variable)` counts distinct bindings in the group.
- `count(variable.property)` counts non-null property values in the group.
- `count(DISTINCT variable.property)` counts distinct non-null property values in the group.
- Output columns follow the existing return item order and alias rules.

## Non-Goals

- Aggregate functions other than `count`
- Aggregates in `WHERE` or `WITH`
- Grouping by expressions that are not already valid return expressions
- `HAVING`
- Write queries

## Planning

The planner no longer rejects a return list only because it mixes count and non-count expressions.

It still validates every return expression against bound variables. Existing `ORDER BY` rules remain:

- Alias matches are accepted.
- Returned expressions are accepted.
- Non-projected count expressions are accepted only for aggregate queries.
- Non-count `ORDER BY` expressions must be returned.

## Execution

The executor replaces the single-count special case with an aggregate path whenever any return expression is a count expression.

For aggregate queries:

1. Split return items into group key expressions and count expressions.
2. Evaluate group key values for each matched row.
3. Store row indexes per group in insertion order.
4. For each group, project return items in original order:
   - group expressions use their grouped key value
   - count expressions compute over that group's rows
5. Apply `DISTINCT`, `ORDER BY`, `SKIP`, and `LIMIT` to the projected aggregate records.

Global aggregate queries are represented as one empty grouping key.

## Tests

Add planner coverage for:

- Accepting `RETURN count(n), n`.
- Accepting multiple count expressions.
- Keeping unbound aggregate and grouping validation failures.

Add API coverage for:

- Grouping by a node entity with `RETURN count(n), n`.
- Grouping by a property with `RETURN n.active, count(n)`.
- Multiple aggregate values in one return list.
- Removing `RETURN count(n), n` from unsupported-read-feature coverage.

## Acceptance Criteria

- Grouped count queries return stable rows with existing column naming behavior.
- Existing global count behavior remains unchanged.
- Existing non-count query behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
