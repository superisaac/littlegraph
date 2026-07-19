# RETURN Scalar Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add scalar literal and parameter expressions to `RETURN` for read-only `MATCH` queries.

**Architecture:** Extend `ReturnExpression` with `Scalar(Expression)`, parse literals and parameters as return expressions, validate scalar/order-by rules in the planner, and evaluate scalar return expressions in the executor using existing `Expression` and `Params` handling. Existing entity, property, star, and count paths remain intact.

**Tech Stack:** Rust, pest parser, existing AST/planner/executor modules, existing `Value` model, `cargo test`, and `cargo clippy`.

---

## File Structure

- Modify `src/cypher/cypher.pest`: add scalar return expression alternatives.
- Modify `src/cypher/ast.rs`: add `ReturnExpression::Scalar(Expression)`.
- Modify `src/cypher/parser.rs`: parse literal and parameter return expressions.
- Modify `src/cypher/planner.rs`: allow scalar returns and reject scalar `ORDER BY` expressions.
- Modify `src/cypher/executor.rs`: validate and evaluate return scalar parameters.
- Modify `tests/query_api.rs`: add public API coverage.

## Task 1: Parse RETURN Scalar Expressions

**Files:**
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add parser tests:

```rust
#[test]
fn parses_return_scalar_literals() {
    let query = parse_query("MATCH (n) RETURN 1 AS one, true AS ok, null AS none")
        .expect("parse query");
    let returns = return_items(&query);

    assert_eq!(
        returns[0].expression,
        ReturnExpression::Scalar(Expression::Literal(Value::Integer(1)))
    );
    assert_eq!(returns[0].alias.as_deref(), Some("one"));
    assert_eq!(
        returns[1].expression,
        ReturnExpression::Scalar(Expression::Literal(Value::Boolean(true)))
    );
    assert_eq!(
        returns[2].expression,
        ReturnExpression::Scalar(Expression::Literal(Value::Null))
    );
}

#[test]
fn parses_return_parameter_with_alias() {
    let query = parse_query("MATCH (n) RETURN $tag AS tag").expect("parse query");
    let returns = return_items(&query);

    assert_eq!(
        returns[0].expression,
        ReturnExpression::Scalar(Expression::Parameter("tag".to_string()))
    );
    assert_eq!(returns[0].alias.as_deref(), Some("tag"));
}
```

- [ ] **Step 2: Run parser tests and verify RED**

Run:

```bash
cargo test cypher::parser::tests::parses_return_scalar_literals
```

Expected: fail because scalar return expressions are not parsed.

- [ ] **Step 3: Add AST and grammar support**

In `src/cypher/ast.rs`, add:

```rust
Scalar(Expression),
```

to `ReturnExpression`.

In `src/cypher/cypher.pest`, update:

```pest
return_expression = { count_expression | property_return | scalar_return | variable_return }
scalar_return = { parameter | literal }
```

- [ ] **Step 4: Parse scalar expressions**

In `build_return_expression`, handle `Rule::scalar_return`:

```rust
Rule::scalar_return => build_scalar_return(expression),
```

Implement `build_scalar_return` by reusing `build_literal` and parameter parsing.

- [ ] **Step 5: Verify and commit**

Run:

```bash
cargo test cypher::parser
cargo fmt --check
```

Commit:

```bash
git add src/cypher/cypher.pest src/cypher/ast.rs src/cypher/parser.rs
git commit -m "feat: parse RETURN scalar expressions"
```

## Task 2: Plan RETURN Scalar Expressions

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add tests:

```rust
#[test]
fn accepts_return_scalar_expressions() {
    let query = parse_query("MATCH (n:Person) RETURN n.name, 1 AS one, $tag AS tag")
        .expect("parse query");

    let plan = plan(query).expect("plan query");

    assert_eq!(plan.returns.len(), 3);
}

#[test]
fn rejects_order_by_scalar_expression() {
    let query = parse_query("MATCH (n:Person) RETURN n.name, 1 AS one ORDER BY 1")
        .expect("parse query");

    let error = plan(query).expect_err("ORDER BY scalar expression");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}

#[test]
fn rejects_mixed_scalar_and_count_returns() {
    let query = parse_query("MATCH (n:Person) RETURN count(n), 1").expect("parse query");

    let error = plan(query).expect_err("mixed aggregate return");

    assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
}
```

- [ ] **Step 2: Run planner tests and verify RED**

Run:

```bash
cargo test cypher::planner::tests::accepts_return_scalar_expressions
```

Expected: fail until planner accepts scalar returns.

- [ ] **Step 3: Update planner validation**

In `validate_return_item`, allow `ReturnExpression::Scalar(_)`.

In `validate_order_expression`, reject `Scalar(_)` with `Error::Validation("ORDER BY scalar expressions are not supported".to_string())`.

In `return_expression_column`, format literals and parameters:

```rust
ReturnExpression::Scalar(Expression::Parameter(name)) => format!("${name}")
ReturnExpression::Scalar(Expression::Literal(value)) => scalar_literal_column(value)
```

- [ ] **Step 4: Verify and commit**

Run:

```bash
cargo test cypher::planner
cargo fmt --check
```

Commit:

```bash
git add src/cypher/planner.rs
git commit -m "feat: plan RETURN scalar expressions"
```

## Task 3: Execute RETURN Scalar Expressions

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing executor/API tests**

Add executor and API tests for:

```cypher
MATCH (n:Person) RETURN n.name, 1 AS one, true AS ok ORDER BY n.name
MATCH (n:Person) RETURN $tag AS tag ORDER BY n.name
MATCH (n:Missing) RETURN $tag AS tag
```

The missing-parameter test should use `MATCH (n:Missing) RETURN $tag AS tag` and expect `Error::Validation` even with zero rows.

- [ ] **Step 2: Run tests and verify RED**

Run:

```bash
cargo test return_scalar
cargo test --test query_api query_returns_scalar
```

Expected: fail until executor evaluates scalar return expressions and validates return parameters upfront.

- [ ] **Step 3: Add executor scalar handling**

Add return-parameter validation before matching:

```rust
validate_return_params(&plan.returns, params)?;
```

Evaluate scalar return items in `project_item`:

```rust
ReturnExpression::Scalar(expression) => evaluate_expression(expression, params)
```

Add helper for return parameter validation over `ReturnExpression::Scalar(Expression::Parameter(name))`.

- [ ] **Step 4: Verify and commit**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Commit:

```bash
git add src/cypher/executor.rs tests/query_api.rs
git commit -m "feat: execute RETURN scalar expressions"
```

## Self-Review

- Spec coverage: parsing, planning, execution, parameters, aliases, ordering boundary, missing parameters, and tests are covered.
- Placeholder scan: no placeholders remain.
- Type consistency: `ReturnExpression::Scalar(Expression)` and existing `Expression` variants are used consistently.
