# Cypher Syntax Support

Cypher syntax is parsed by `cypher-rs`; littlegraph no longer owns a Pest
grammar. `Cargo.toml` pins the dependency to an exact Git revision so grammar
changes cannot silently alter the query API.

## Supported Surface

- `MATCH` and `OPTIONAL MATCH`, including multiple clauses and comma-separated
  patterns.
- Node labels, relationship types and directions, and inline property maps.
- `WHERE` comparisons, boolean operators, null checks, `IN`, `STARTS WITH`,
  `ENDS WITH`, and `CONTAINS`.
- Up to two `WITH` pipeline breaks, plus `RETURN`, aliases, `DISTINCT`,
  `ORDER BY`, `SKIP`, and `LIMIT`.
- Literals, parameters, lists, maps, property access, and basic arithmetic.

## Current Gaps

The authoritative gap list is in `docs/opencypher-unsupported.md`. Syntax not
represented by the pinned `cypher-rs` AST is returned as `Error::Parse`.
Syntax parsed by `cypher-rs` but not translatable to littlegraph's execution IR
is returned as `Error::UnsupportedQueryFeature`.

The internal AST is an execution IR rather than a parser-owned public AST. It
is intentionally broader than the current parser adapter so existing storage
and execution work can be reused as `cypher-rs` adds syntax.
