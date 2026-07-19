# RETURN ElementId Function Design

## Context

The query API can return whole entities and several metadata functions: `labels`, `type`, `properties`, and `keys`. Whole entity values include the external JSONL ID, but callers cannot project only that identifier from Cypher.

## Goal

Support `elementId` in `RETURN`:

```cypher
MATCH (n:Person) RETURN elementId(n) AS id
MATCH (a)-[r:KNOWS]->(b) RETURN elementId(r)
```

`elementId(n)` and `elementId(r)` return `Value::String` containing the external JSONL ID for the bound node or relationship.

## Non-Goals

- `id()` integer IDs
- `elementId` in `WHERE`, inline property maps, `ORDER BY`, `SKIP`, or `LIMIT`
- Function arguments other than one identifier
- Stable ID generation beyond preserving loaded JSONL IDs
- General function dispatch for arbitrary openCypher functions

## Syntax

Extend the existing graph function return rule:

```pest
graph_function_name = {
    kw_labels | kw_type | kw_properties | kw_keys | kw_element_id
}
```

Function keyword parsing stays case-insensitive. Default column name is `elementId(n)`, matching the canonical function spelling.

## AST And Planning

Add:

```rust
ReturnExpression::ElementId(String)
```

The planner validates that the argument is bound by the `MATCH` pattern. `elementId` is a non-aggregate return item, so existing aggregate validation rejects `RETURN count(n), elementId(n)`.

Direct `ORDER BY elementId(n)` remains unsupported through the existing graph-function order validation. Ordering by an alias is allowed by the current alias mechanism.

## Execution

Projection evaluates `elementId(variable)` per matched row:

- If the variable is a node, return `Value::String(node.external_id.clone())`.
- If the variable is a relationship, return `Value::String(relationship.external_id.clone())`.
- Missing variables should be caught by planning; execution still returns `Error::Execution` if one is encountered.

## Tests

Add parser tests for `elementId(n)` and aliases.

Add planner tests for:

- Accepting `elementId` on bound node and relationship variables
- Rejecting unbound variables
- Rejecting mixed `count` and `elementId`
- Rejecting direct `ORDER BY elementId(n)`

Add executor/API tests for:

- Returning node external IDs
- Returning relationship external IDs with default column name
- Alias column naming

## Acceptance Criteria

- `elementId` parses, plans, and executes through the public API.
- Unsupported positions and invalid aggregate mixes fail with structured errors.
- Existing return function behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
