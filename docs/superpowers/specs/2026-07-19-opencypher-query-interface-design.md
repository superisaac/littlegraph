# openCypher Query Interface Design

## Context

`littlegraph` is a Rust embedded in-memory graph database. Graph data is loaded from JSONL files, and `vendors/neo4j` is available only as a reference implementation for Cypher behavior and terminology.

The repository currently has no Rust crate, source modules, or existing graph engine code. This design therefore covers the first crate structure and the first read-only query interface.

## Goal

Implement a minimal read-only openCypher-compatible query interface for in-memory graph data.

The first milestone supports practical `MATCH ... RETURN ...` queries over nodes and relationships loaded from JSONL files. Write queries are explicitly out of scope for this milestone and should return a clear unsupported-query error.

## Non-Goals

The first milestone does not implement:

- `WHERE`
- `ORDER BY`
- `LIMIT`
- Aggregation
- `OPTIONAL MATCH`
- Variable-length paths
- Multiple `MATCH` clauses
- `CREATE`, `MERGE`, `SET`, `DELETE`, or other write clauses
- A Neo4j-compatible cost planner
- Direct reuse of Neo4j Scala/JVM frontend code

## Supported Cypher Subset

The parser should accept one `MATCH` clause followed by one `RETURN` clause.

Supported pattern forms:

- Single node: `(n)`
- Node with label: `(n:Person)`
- Directed relationship: `(a)-[r]->(b)`
- Reverse directed relationship: `(a)<-[r]-(b)`
- Undirected relationship: `(a)-[r]-(b)`
- Relationship type: `[r:KNOWS]`
- Inline property maps on nodes or relationships: `(n {name: "Alice"})`, `[r {since: 2020}]`
- Inline parameters: `(n {id: $id})`
- Continuous paths made from the above, such as `(a)-[r]->(b)-[s]->(c)`

Supported return items:

- Bound variables: `RETURN n, r, m`
- Property projection: `RETURN n.name, r.since`

Unsupported clauses or syntax should fail during parsing or validation with a structured error.

## Crate And Module Layout

The first implementation should create a Rust library crate with these internal modules:

- `storage`: Owns the in-memory graph data model, JSONL loading, and adjacency indexes.
- `value`: Defines Cypher-compatible scalar and container values used by properties, parameters, and result cells.
- `cypher::ast`: Defines query, pattern, expression, and return-item AST types independent of the parser generator.
- `cypher::parser`: Uses a parser generator to parse the supported Cypher subset into `cypher::ast`.
- `cypher::planner`: Converts validated AST into a simple executable plan.
- `cypher::executor`: Executes plans against `storage` and produces row-oriented results.
- `api`: Exposes stable public entry points and hides parser/planner/executor internals.

The public API should be small and stable:

```rust
let graph = Graph::load(nodes_path, relationships_path)?;
let result = graph.query(
    "MATCH (a:Person {name: $name})-[r:KNOWS]->(b) RETURN a, r, b",
    params,
)?;
```

## Parser Choice

Use a Rust parser generator instead of ad hoc string splitting. `pest` is the preferred first choice because the grammar file is readable, easy to keep small, and sufficient for the initial Cypher subset.

The parser module should convert generator-specific parse trees into repository-owned AST structs immediately. Other modules should never depend on parser-generator types.

## JSONL Data Format

Use two files in the first milestone: one for nodes and one for relationships.

Node line format:

```json
{"id":"1","labels":["Person"],"properties":{"name":"Alice"}}
```

Relationship line format:

```json
{"id":"10","start":"1","end":"2","type":"KNOWS","properties":{"since":2020}}
```

IDs are strings at the API boundary. The storage layer may intern them into compact internal identifiers while preserving external IDs in returned entities.

Supported property values in the first milestone:

- `null`
- boolean
- integer
- float
- string
- list
- map

## Storage Model

Store nodes and relationships in contiguous vectors keyed by internal IDs, with hash maps from external ID strings to internal IDs.

Maintain indexes needed for predictable first-version query performance:

- Node ID lookup
- Relationship ID lookup
- Outgoing adjacency by start node
- Incoming adjacency by end node
- Optional label-to-node map if it keeps node scans simple and cheap

No secondary property index is required in the first milestone. Property predicates in inline maps can be applied as filters during scans or expansions.

## Planning And Execution

The first planner should produce a simple linear plan from the path pattern:

1. Choose a start node scan from the leftmost node pattern.
2. Apply label and inline property filters as early as possible.
3. Expand relationships left to right through adjacency lists.
4. Apply relationship type, relationship property, and endpoint node filters.
5. Preserve variable bindings in each row.
6. Project `RETURN` items from the final bindings.

For reverse-directed patterns, the executor should use incoming adjacency. For undirected patterns, it should consider both outgoing and incoming relationships while avoiding duplicate relationship bindings for the same expansion step.

The planner is intentionally not a Neo4j-style cost planner. Its responsibility is validation and executable shape, not optimization.

## Result Model

Query results should be row-oriented and column-named:

- `QueryResult.columns`: ordered return item names
- `QueryResult.rows`: ordered row values

Returning a node or relationship should produce an entity value containing:

- external ID
- labels or relationship type
- properties

Returning a property should produce the property value or `null` when the property does not exist.

## Error Handling

Expose a single public error type with variants for:

- JSONL loading errors
- Invalid graph references, such as a relationship pointing to a missing node
- Cypher parse errors
- Unsupported query features
- Validation errors, such as returning an unbound variable
- Execution errors

Write clauses should return `UnsupportedQueryFeature` or a more specific `UnsupportedWriteQuery` variant.

## Testing

The first implementation should include focused tests for:

- Loading valid node and relationship JSONL files
- Rejecting malformed JSONL
- Rejecting relationships that reference missing nodes
- Parsing each supported pattern shape
- Rejecting unsupported clauses
- Matching nodes by label and inline properties
- Matching directed, reverse-directed, and undirected relationships
- Returning variables and property projections
- Returning a validation error for unbound return variables

Integration tests should use small temporary JSONL fixtures and execute queries through the public API.

## Acceptance Criteria

The milestone is complete when:

- The repository has a working Rust library crate.
- JSONL node and relationship files can be loaded into memory.
- The public query API can execute the supported `MATCH ... RETURN ...` subset.
- Unsupported writes fail clearly without mutating graph state.
- Unit and integration tests cover the supported query forms and key error cases.
- `cargo fmt` and `cargo test` pass.
