# RETURN Keys Function Design

## Context

The query API can now return whole entities, individual properties, labels, relationship types, and full property maps. Callers still cannot ask the query interface for just the property names on an entity.

## Goal

Support the openCypher `keys` metadata function in `RETURN`:

```cypher
MATCH (n:Person) RETURN keys(n) AS keys
MATCH (a)-[r:KNOWS]->(b) RETURN keys(r)
```

`keys(n)` and `keys(r)` return `Value::List` containing the entity property names as `Value::String`.

## Ordering

Properties are stored in `BTreeMap`, so returned key names are sorted lexicographically. This gives deterministic results without adding a separate property insertion-order model.

## Non-Goals

- `keys` in `WHERE`, inline property maps, `ORDER BY`, `SKIP`, or `LIMIT`
- Function arguments other than one identifier
- `keys` over map expressions, list values, or scalar expressions
- General function dispatch for arbitrary openCypher functions

## Syntax

Extend the existing graph function return rule:

```pest
graph_function_name = { kw_labels | kw_type | kw_properties | kw_keys }
```

Aliases reuse the existing `return_item` rule. Default column name is `keys(n)`.

## AST And Planning

Add:

```rust
ReturnExpression::Keys(String)
```

The planner validates that the argument is bound by the `MATCH` pattern. `keys` is a non-aggregate return item, so existing aggregate validation rejects `RETURN count(n), keys(n)`.

Direct `ORDER BY keys(n)` remains unsupported through the existing graph-function order validation. Ordering by an alias is allowed by the current alias mechanism.

## Execution

Projection evaluates `keys(variable)` per matched row:

- If the variable is a node, return the node property keys.
- If the variable is a relationship, return the relationship property keys.
- Missing variables should be caught by planning; execution still returns `Error::Execution` if one is encountered.

## Tests

Add parser tests for `keys(n)` and aliases.

Add planner tests for:

- Accepting `keys` on bound node and relationship variables
- Rejecting unbound variables
- Rejecting mixed `count` and `keys`
- Rejecting direct `ORDER BY keys(n)`

Add executor/API tests for:

- Returning node keys
- Returning relationship keys with default column name
- Alias column naming

## Acceptance Criteria

- `keys` parses, plans, and executes through the public API.
- Unsupported positions and invalid aggregate mixes fail with structured errors.
- Existing return function behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
