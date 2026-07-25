# Unsupported openCypher Scenarios

littlegraph delegates Cypher parsing to `cypher-rs`, pinned in `Cargo.toml`.
The accepted syntax is therefore limited to the syntax exposed by that pinned
revision and the expressions supported by littlegraph's AST adapter.

## Disabled Scenarios

- Write clauses: `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and `FOREACH`.
- Query composition: `UNWIND`, `UNION`, and `CALL` subqueries.
- Variable-length relationships, path bindings, and shortest-path forms.
- Function calls, aggregate expressions, `RETURN *`, and property wildcards.
- Comprehensions, `CASE`, dynamic property access, and backtick identifiers.

These clauses may still have execution code in littlegraph's internal IR. They
are not reachable through `Graph::query` until `cypher-rs` can parse them and
the adapter in `src/cypher/parser.rs` maps the corresponding AST nodes.
