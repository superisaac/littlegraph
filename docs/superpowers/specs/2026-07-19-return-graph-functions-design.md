# RETURN Graph Functions Design

## Context

The read-only Cypher subset supports `MATCH`, `WHERE`, explicit `RETURN` items, `RETURN *`, aliases, `DISTINCT`, global `count`, ordering, skip, limit, and scalar literal or parameter returns.

Callers can return whole node and relationship values, but cannot project common graph metadata without unpacking entity values outside the query API.

## Goal

Support two graph metadata functions in `RETURN`:

```cypher
MATCH (n:Person) RETURN labels(n) AS labels
MATCH (a)-[r:KNOWS]->(b) RETURN type(r) AS rel_type
```

`labels(n)` returns a `Value::List` of label strings in storage order.
`type(r)` returns a `Value::String` with the relationship type.

## Non-Goals

- `id`, `elementId`, `properties`, or arbitrary functions
- Function calls in `WHERE`, inline property maps, `ORDER BY`, `SKIP`, or `LIMIT`
- Function arguments other than one identifier
- `labels(r)` or `type(n)` coercions
- Aggregation or grouping with function return items

## Syntax

Add function return forms before variable returns so function names are not parsed as variables:

```pest
return_expression = { count_expression | graph_function_return | property_return | scalar_return | variable_return }
graph_function_return = { graph_function_name ~ "(" ~ identifier ~ ")" }
graph_function_name = { kw_labels | kw_type }
```

Aliases reuse the existing `return_item` rule.

## AST And Planning

Add:

```rust
ReturnExpression::Labels(String)
ReturnExpression::Type(String)
```

The planner validates the function argument is bound by the `MATCH` pattern. It does not validate node-vs-relationship type statically because the current bound-variable collection records names only, not binding kinds. Wrong binding kind is reported as `Error::Validation` during execution.

Graph functions are non-aggregate return items. Mixing them with `count` remains invalid through the existing aggregate validation.

Default column names are `labels(n)` and `type(r)` unless an alias is present.

`ORDER BY labels(n)` and `ORDER BY type(r)` remain unsupported. Callers can order by an alias only if they return one, but executor ordering of list values is deterministic rather than Neo4j-complete.

## Execution

Projection evaluates graph functions per matched row:

- `labels(n)` requires `n` to be bound to a node and returns `Value::List(labels.map(Value::String))`.
- `type(r)` requires `r` to be bound to a relationship and returns `Value::String(relationship.type.clone())`.
- Missing variables should normally be caught by planning; if execution sees one, return `Error::Execution`.
- Wrong binding kinds return `Error::Validation` with the function name in the message.

## Tests

Add parser tests for:

- `RETURN labels(n) AS labels`
- `RETURN type(r) AS rel_type`

Add planner tests for:

- Accepting `labels(n)` and `type(r)` on bound variables
- Rejecting unbound function variables
- Rejecting graph functions mixed with `count`

Add executor/API tests for:

- Returning labels for matched nodes
- Returning relationship type for matched relationships
- Rejecting `labels(r)` and `type(n)` with validation errors
- Alias column names and default column names

## Acceptance Criteria

- Supported graph functions parse, plan, and execute through the public API.
- Unsupported function positions and wrong binding kinds fail with structured errors.
- Existing query behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
