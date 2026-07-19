# WHERE IN Design

## Context

The current read-only Cypher subset supports `WHERE` predicates with:

- Equality and ordering comparisons
- Boolean `AND`, `OR`, and `NOT`
- Grouping with parentheses
- `IS NULL` and `IS NOT NULL`
- Operands for variables, properties, literals, and parameters

This milestone adds a small membership predicate for common filtering queries.

## Goal

Support `WHERE ... IN ...` with a left operand and a right list value:

```cypher
MATCH (n:Person)
WHERE n.name IN ['Alice', 'Bob']
RETURN n.name
```

The right side can be either a list literal or a parameter whose runtime value is a list.

## Non-Goals

This milestone does not implement:

- `NOT IN` as a distinct grammar form
- List comprehensions
- Ranges
- Pattern predicates
- `ANY`, `ALL`, `SINGLE`, or `NONE`
- Arithmetic or expression evaluation
- Map literals as list elements
- Nested list literals
- Index optimization
- Write queries

Existing `NOT` can be used with a grouped `IN` predicate:

```cypher
MATCH (n) WHERE NOT (n.name IN ['Alice']) RETURN n
```

## Syntax

Supported forms:

```cypher
MATCH (n) WHERE n.name IN ['Alice', 'Bob'] RETURN n.name
MATCH (n) WHERE n.age IN [17, 30] RETURN n.name
MATCH (n) WHERE n.active IN [true] RETURN n.name
MATCH (n) WHERE n.name IN $names RETURN n.name
MATCH (n) WHERE n.missing IN [null] RETURN n.name
```

`IN` is case-insensitive.

List literals support the existing scalar literal types:

- `null`
- boolean
- integer
- float
- string

Empty list literals are supported:

```cypher
MATCH (n) WHERE n.name IN [] RETURN n.name
```

Unsupported right-hand values, such as `n.name IN n.tags`, return parse errors for now.

## AST

Add an `In` predicate variant:

```rust
pub enum Predicate {
    Comparison {
        left: Operand,
        operator: ComparisonOperator,
        right: Operand,
    },
    In {
        item: Operand,
        list: Operand,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
    IsNull(Operand),
    IsNotNull(Operand),
}
```

The `list` operand is either:

- `Operand::Literal(Value::List(...))`
- `Operand::Parameter(name)`

No new public value type is required because `Value::List` already exists.

## Planning

The planner validates:

- Variables referenced by the left operand are bound by the `MATCH` pattern.
- Parameter right-hand values are allowed and checked at execution time.
- Literal list right-hand values need no additional validation.

The planner does not validate parameter types because `Params` are only available during execution.

## Execution

Evaluation rules:

- Evaluate the left operand to a `Value`.
- Evaluate the right operand to a `Value`.
- If the right value is `Value::List(values)`, the predicate is true when any list element equals the left value.
- Numeric equality follows the same cross integer/float equality rule used by `=`.
- If the right value is not a list, return `Error::Validation`.
- Missing parameters return the existing missing parameter `Error::Validation`.
- Missing properties evaluate to `Value::Null`, so `n.missing IN [null]` is true.

`IN` participates in existing boolean precedence:

1. `NOT`
2. `IN`, comparisons, null checks, and grouped predicates
3. `AND`
4. `OR`

## Errors

No new error variant is required.

Runtime non-list parameters return:

```text
Error::Validation("IN parameter `names` must be a list")
```

Unsupported syntax returns existing parse or unsupported-feature errors.

## Tests

Parser tests cover:

- `n.name IN ['Alice', 'Bob']`
- `n.name IN $names`
- Empty list literal
- Case-insensitive `IN`
- `NOT (n.name IN ['Alice'])`

Planner tests cover:

- Accepting bound variables in `IN`
- Rejecting unbound left operands
- Carrying parameter-list predicates

Executor tests cover:

- Filtering string, integer, boolean, and null membership
- Filtering with list parameters
- Returning validation errors for missing or non-list parameters
- `NOT (x IN [...])` through existing `NOT`

Public API tests cover:

- `MATCH (n:Person) WHERE n.name IN ['Alice', 'Carol'] RETURN n.name ORDER BY n.name`
- `MATCH (n:Person) WHERE n.age IN $ages RETURN n.name ORDER BY n.name`
- Invalid non-list parameter

## Acceptance Criteria

- Existing `WHERE` queries continue to work.
- `WHERE ... IN [...]` filters rows by membership.
- `WHERE ... IN $param` works when the parameter value is `Value::List`.
- Missing and non-list parameters return `Error::Validation`.
- `NOT`, `AND`, `OR`, and grouping still work around `IN`.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
