# RETURN Properties Function Design

## Context

`RETURN labels(n)` and `RETURN type(r)` expose basic graph metadata. Callers can still only inspect full entity properties by returning the whole node or relationship and unpacking the `Value::Node` or `Value::Relationship` outside the query.

## Goal

Support the openCypher metadata function `properties` in `RETURN`:

```cypher
MATCH (n:Person) RETURN properties(n) AS props
MATCH (a)-[r:KNOWS]->(b) RETURN properties(r)
```

`properties(n)` and `properties(r)` return `Value::Map` containing a clone of the bound entity properties.

## Non-Goals

- `properties` in `WHERE`, inline maps, `ORDER BY`, `SKIP`, or `LIMIT`
- Function arguments other than one identifier
- Map projection syntax such as `n { .name }`
- Mutating returned property maps
- General function dispatch for arbitrary openCypher functions

## Syntax

Extend the existing graph function return rule:

```pest
graph_function_name = { kw_labels | kw_type | kw_properties }
```

Aliases continue to use the existing `return_item` rule. Default column name is `properties(n)`.

## AST And Planning

Add:

```rust
ReturnExpression::Properties(String)
```

The planner validates the argument is bound by the `MATCH` pattern. `properties` is a non-aggregate return item, so existing aggregate validation rejects mixes such as `RETURN count(n), properties(n)`.

Direct `ORDER BY properties(n)` remains unsupported through the graph-function order validation. Ordering by an alias is allowed by existing alias matching, with deterministic existing value ordering.

## Execution

Projection evaluates `properties(variable)` per matched row:

- If the variable is a node, return `Value::Map(node.properties.clone())`.
- If the variable is a relationship, return `Value::Map(relationship.properties.clone())`.
- Missing variables should be caught during planning; execution still returns `Error::Execution` if it sees one.

## Tests

Add parser tests for `properties(n)` and aliases.

Add planner tests for:

- Accepting `properties` on bound node and relationship variables
- Rejecting unbound variables
- Rejecting mixed `count` and `properties`

Add executor/API tests for:

- Returning node properties
- Returning relationship properties with the default `properties(r)` column name
- Alias column naming

## Acceptance Criteria

- `properties` parses, plans, and executes through the public API.
- Unsupported positions and invalid aggregate mixes fail with structured errors.
- Existing graph function behavior remains unchanged.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
