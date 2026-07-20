# WHERE Filter Design

## Context

`littlegraph` now has a Rust library crate with JSONL graph loading and a minimal read-only Cypher query path:

- `Graph::load(nodes_path, relationships_path)`
- `Graph::query(query, params)`
- Parser support for one `MATCH` followed by one `RETURN`
- Planner validation for bound variables
- Executor support for node/relationship pattern matching and projection

This milestone extends the read query subset with an optional `WHERE` clause.

## Goal

Support practical row filtering for read queries:

```cypher
MATCH (n:Person)-[r:KNOWS]->(m)
WHERE n.age >= 18 AND r.since IS NOT NULL
RETURN n.name, m.name
```

The feature should keep the public API unchanged. Users continue to call `Graph::query(query, params)`.

## Non-Goals

This milestone does not implement:

- `ORDER BY`
- `LIMIT`
- Aggregation
- `OPTIONAL MATCH`
- Multiple `MATCH` clauses
- Pattern predicates inside `WHERE`
- Functions such as `exists`, `labels`, `type`, `id`, string functions, or arithmetic functions
- List predicates or list indexing
- Full Cypher three-valued logic
- Query planning optimizations or predicate pushdown
- Write clauses

## Supported Syntax

`WHERE` is optional and appears after `MATCH` and before `RETURN`:

```cypher
MATCH (n) WHERE n.name = $name RETURN n
MATCH (n)-[r]->(m) WHERE n.age >= 18 AND r.since IS NOT NULL RETURN m.name
```

Supported predicate operators:

- Equality: `=`
- Inequality: `<>`, `!=`
- Ordering: `<`, `<=`, `>`, `>=`
- Boolean operators: `AND`, `OR`, `NOT`
- Null checks: `IS NULL`, `IS NOT NULL`
- Parentheses for predicate grouping

Supported expression operands:

- Literals already supported by the parser: `null`, boolean, integer, float, string
- Parameters: `$name`
- Property references: `n.name`, `r.since`
- Bound variable references: `n`, `r`

## AST Changes

Extend `Query`:

```rust
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
}
```

Add predicate and operand types:

```rust
pub enum Predicate {
    Comparison {
        left: Operand,
        operator: ComparisonOperator,
        right: Operand,
    },
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
    IsNull(Operand),
    IsNotNull(Operand),
}

pub enum Operand {
    Literal(Value),
    Parameter(String),
    Property { variable: String, key: String },
    Variable(String),
}

pub enum ComparisonOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
}
```

The existing inline property filter expression type can remain separate or be unified with `Operand` if that reduces duplication without exposing parser internals.

## Parser Behavior

The grammar should parse:

- Optional `where_clause` between `match_clause` and `return_clause`
- Operator precedence from tightest to loosest:
  1. Parentheses and operands
  2. `IS NULL` / `IS NOT NULL`
  3. Comparisons
  4. `NOT`
  5. `AND`
  6. `OR`

This precedence keeps common Cypher expressions predictable. The parser should reject unsupported `WHERE` forms with `Error::Parse` or `Error::UnsupportedQueryFeature`.

Write-clause classification should continue not to reject valid read identifiers or string values containing words like `set`, `delete`, or `create`.

## Planner Validation

The planner should validate all variables referenced by `WHERE` operands:

- `n.name` requires `n` to be bound in the `MATCH` pattern.
- `n IS NULL` requires `n` to be bound.
- `$name` does not require a binding, but the executor should still require the parameter at runtime.

Unbound variables in `WHERE` should return `Error::Validation`.

The `Plan` should carry the optional predicate through to the executor:

```rust
pub struct Plan {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
    pub bound_variables: Vec<String>,
}
```

## Executor Behavior

Execution remains simple:

1. Match rows using the existing pattern executor.
2. Evaluate the optional `WHERE` predicate against each bound row.
3. Keep rows where the predicate evaluates to `true`.
4. Project `RETURN` items.

Operand evaluation:

- Property references return the stored property value.
- Missing properties return `Value::Null`.
- Variable references return `Value::Node` or `Value::Relationship`.
- Missing parameters return `Error::Validation`.
- Missing variable bindings return `Error::Validation` or `Error::Execution`, depending on whether planner validation should have caught the issue.

Comparison rules:

- Same-type scalar comparisons are supported for booleans, integers, floats, and strings.
- Integer and float values can be compared numerically.
- `Value::Null = Value::Null` evaluates to `true`.
- `Value::Null != non_null` and `Value::Null <> non_null` evaluate to `true`.
- Ordering comparisons involving `null`, nodes, relationships, lists, maps, or incompatible scalar types evaluate to `false`.
- Equality between nodes or relationships compares their entity values.
- Equality between lists or maps uses existing `PartialEq`.

This is intentionally simpler than full Cypher three-valued logic. The behavior must be documented through tests so later changes are deliberate.

Boolean rules:

- `AND`, `OR`, and `NOT` operate on boolean predicate results.
- Comparisons and null checks are predicates.
- Bare scalar operands such as `WHERE n.name` are unsupported.

## Tests

Add focused unit tests for:

- Parsing `WHERE n.name = $name`
- Parsing grouped `AND` / `OR` / `NOT`
- Parsing comparison operators
- Parsing `IS NULL` and `IS NOT NULL`
- Planner rejecting unbound `WHERE` variables
- Executor filtering by property equality
- Executor filtering by numeric comparisons
- Executor filtering by `AND`, `OR`, and `NOT`
- Executor handling missing properties as `null`
- Executor returning validation errors for missing parameters

Add public API integration tests for:

- `MATCH (n:Person) WHERE n.name = $name RETURN n.name`
- `MATCH (n:Person) WHERE n.age >= 18 AND n.active = true RETURN n.name`
- `MATCH (n)-[r]->(m) WHERE r.since IS NULL RETURN m.name`
- Unsupported bare operand, such as `WHERE n.name`, returning a structured error

## Acceptance Criteria

The milestone is complete when:

- Existing `MATCH ... RETURN` queries continue to work.
- `MATCH ... WHERE ... RETURN` works for the supported predicate subset.
- Unbound variables in `WHERE` fail during planning.
- Missing parameters fail with `Error::Validation`.
- Unsupported `WHERE` expressions fail clearly.
- Unit and integration tests cover parser, planner, executor, and public API behavior.
- `cargo fmt --check`, `cargo test`, and `cargo clippy --all-targets --all-features -- -D warnings` pass.
