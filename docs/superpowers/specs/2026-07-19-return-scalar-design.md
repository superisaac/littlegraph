# RETURN Scalar Design

## Context

The read-only Cypher subset now supports `RETURN` variables, properties, `*`, aliases, `DISTINCT`, and global `count(*)` / `count(variable)`.

It still cannot return scalar constants or query parameters, which are useful for simple probes and for tagging projected rows.

## Goal

Support scalar literal and parameter expressions in `RETURN`:

```cypher
MATCH (n:Person) RETURN n.name, 1 AS one, true AS ok
MATCH (n:Person) RETURN n.name, $tag AS tag
MATCH (n:Person) RETURN null AS missing
```

Each scalar expression is evaluated once per matched row after `MATCH` and `WHERE`.

## Non-Goals

- Standalone `RETURN 1` without `MATCH`
- Arithmetic expressions
- Function calls beyond existing `count`
- Map/list construction beyond existing scalar literal parsing
- Returning property maps with expression syntax
- Parameters in `ORDER BY`
- Aggregation with scalar grouping such as `RETURN n.active, count(n)`
- Write queries

## Syntax

`return_expression` accepts:

- Existing variable return
- Existing property return
- Existing count return
- Existing literals: integer, float, string, boolean, null
- Existing parameters: `$name`

Aliases use the existing `AS` syntax.

## AST

Reuse the existing `Expression` enum for scalar values:

```rust
pub enum ReturnExpression {
    Variable(String),
    Property { variable: String, key: String },
    Scalar(Expression),
    CountStar,
    CountVariable(String),
}
```

`Expression::Literal(Value)` stores literal values. `Expression::Parameter(String)` stores parameter references.

## Planning

Planner validation:

- Variable/property/count-variable expressions keep current bound-variable validation.
- Scalar literals need no validation.
- Scalar parameters are accepted at plan time because parameter values are provided at execution.
- Aggregation rules stay unchanged: scalar returns cannot be mixed with `count`.

`ORDER BY` remains limited to projected return items and aliases. `ORDER BY $param` is rejected by validation because order items are parsed as return expressions but aggregate/scalar order expressions are not supported.

## Execution

Execution adds upfront validation for return scalar parameters so missing parameters return `Error::Validation` even when the matched row set is empty.

Per-row projection:

- `Scalar(Literal(value))` returns a clone of the literal.
- `Scalar(Parameter(name))` returns a clone of the supplied parameter value.

Default column names:

- Literals use their source-like value: `1`, `true`, `null`, `'Alice'`.
- Parameters use `$name`.
- Aliases override these names.

## Tests

Parser tests:

- Parse scalar literals in `RETURN`.
- Parse return parameters with aliases.

Planner tests:

- Accept scalar return expressions.
- Reject scalar `ORDER BY` expressions.
- Reject mixed scalar and count returns.

Executor/API tests:

- Project literals once per matched row.
- Project parameter values and aliases.
- Missing return parameter returns `Error::Validation`, including no-row queries.

## Success Criteria

- `MATCH (n:Person) RETURN n.name, 1 AS one` returns a literal `1` for each matched row.
- `MATCH (n:Person) RETURN $tag AS tag` returns the supplied parameter value for each matched row.
- Missing return parameters fail validation.
- Existing explicit `RETURN`, `RETURN *`, and `RETURN count` behavior stays unchanged.
- Full `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
