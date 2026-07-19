# WHERE String Predicate Design

## Context

The read-only Cypher subset now supports `WHERE` comparisons, null checks, boolean composition, grouping, and `IN` membership.

This milestone adds the common string predicates:

```cypher
STARTS WITH
ENDS WITH
CONTAINS
```

## Goal

Support string filtering in `WHERE`:

```cypher
MATCH (n:Person)
WHERE n.name STARTS WITH 'Al'
RETURN n.name
```

The right-hand side may be a string literal or parameter.

## Non-Goals

This milestone does not implement:

- Case-insensitive matching
- Regular expressions
- Function calls such as `toLower`
- `NOT STARTS WITH` as a separate grammar form
- String predicates outside `WHERE`
- List or map string coercion
- Write queries

Existing `NOT` can be used with grouping:

```cypher
MATCH (n) WHERE NOT (n.name CONTAINS 'x') RETURN n
```

## Syntax

Supported forms:

```cypher
MATCH (n) WHERE n.name STARTS WITH 'A' RETURN n.name
MATCH (n) WHERE n.name ENDS WITH $suffix RETURN n.name
MATCH (n) WHERE n.name CONTAINS 'li' RETURN n.name
```

Keywords are case-insensitive.

The parser accepts any existing operand on both sides, but execution returns `false` unless both sides evaluate to strings. Missing parameters continue to return `Error::Validation`.

## AST

Add a string predicate variant and operator:

```rust
pub enum Predicate {
    StringPredicate {
        left: Operand,
        operator: StringOperator,
        right: Operand,
    },
    // existing variants
}

pub enum StringOperator {
    StartsWith,
    EndsWith,
    Contains,
}
```

## Planning

The planner validates variables referenced by both operands, using the same `validate_operand` helper as comparisons.

Parameter types are not validated during planning because parameter values are only available during execution.

## Execution

Evaluation rules:

- Evaluate both operands with existing operand evaluation.
- If both are `Value::String`, apply the selected Rust string operation.
- If either side is not a string, return `false`.
- Missing parameters return the existing missing parameter `Error::Validation`.
- Missing properties evaluate to `Value::Null`, so string predicates on missing properties return `false`.

`NOT`, `AND`, `OR`, and grouping continue to compose around string predicates through the existing predicate tree.

## Tests

Parser tests cover:

- `STARTS WITH`
- `ENDS WITH`
- `CONTAINS`
- Case-insensitive keywords
- Grouped `NOT`

Planner tests cover:

- Accepting bound string predicate operands
- Rejecting unbound variables

Executor tests cover:

- Filtering by all three operators
- Parameter right-hand side
- Non-string operands returning false
- Missing parameter returning `Error::Validation`
- Grouped `NOT`

Public API tests cover:

- `MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n.name`
- `MATCH (n:Person) WHERE n.name ENDS WITH $suffix RETURN n.name`
- `MATCH (n:Person) WHERE n.name CONTAINS 'o' RETURN n.name ORDER BY n.name`

## Acceptance Criteria

- Existing `WHERE` queries continue to work.
- The three string predicates filter string values correctly.
- String predicate keywords are case-insensitive.
- Non-string operands evaluate to `false`.
- Missing parameters return `Error::Validation`.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
