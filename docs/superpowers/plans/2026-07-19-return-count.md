# RETURN Count Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add narrow global `RETURN count(*)` and `RETURN count(variable)` support to read-only Cypher queries.

**Architecture:** Generalize `ReturnItem` so it stores a `ReturnExpression`, parse count as a return expression, validate count usage in the planner, and let the executor produce a single aggregate row when the planned return list contains exactly one count expression. Existing non-aggregate projections continue through the current row projection path.

**Tech Stack:** Rust, pest parser, existing in-memory graph storage, existing `Value::Integer`, `cargo test`, and `cargo clippy`.

---

## File Structure

- Modify `src/cypher/cypher.pest`: add count expression grammar.
- Modify `src/cypher/ast.rs`: add `ReturnExpression` and update `ReturnItem`.
- Modify `src/cypher/parser.rs`: parse variable, property, and count return expressions.
- Modify `src/cypher/planner.rs`: validate return expressions and reject mixed aggregation.
- Modify `src/cypher/executor.rs`: project existing expressions and execute count aggregation.
- Modify `tests/query_api.rs`: add public API coverage.

## Task 1: Parse Count Return Expressions

**Files:**
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add parser tests for:

```rust
#[test]
fn parses_return_count_star() {
    let query = parse_query("MATCH (n) RETURN count(*)").expect("parse query");
    let returns = return_items(&query);

    assert_eq!(returns[0].expression, ReturnExpression::CountStar);
    assert_eq!(returns[0].alias, None);
}

#[test]
fn parses_return_count_variable_with_alias_case_insensitively() {
    let query = parse_query("MATCH (n) RETURN CoUnT(n) AS total").expect("parse query");
    let returns = return_items(&query);

    assert_eq!(returns[0].expression, ReturnExpression::CountVariable("n".to_string()));
    assert_eq!(returns[0].alias.as_deref(), Some("total"));
}

#[test]
fn rejects_unsupported_count_forms() {
    for query in [
        "MATCH (n) RETURN count(DISTINCT n)",
        "MATCH (n) RETURN count(n.name)",
    ] {
        let error = parse_query(query).expect_err("unsupported count form");
        assert!(matches!(error, Error::Parse(_) | Error::UnsupportedQueryFeature(_)));
    }
}
```

- [ ] **Step 2: Run parser tests and verify RED**

Run:

```bash
cargo test cypher::parser::tests::parses_return_count_star
```

Expected: fail because count return expressions are not parsed.

- [ ] **Step 3: Add AST expression**

In `src/cypher/ast.rs`, add:

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnExpression {
    Variable(String),
    Property { variable: String, key: String },
    CountStar,
    CountVariable(String),
}
```

Change `ReturnItem`:

```rust
pub struct ReturnItem {
    pub expression: ReturnExpression,
    pub alias: Option<String>,
}
```

- [ ] **Step 4: Add grammar**

Use:

```pest
return_item = { return_expression ~ (kw_as ~ identifier)? }
return_expression = { count_expression | property_return | variable_return }
count_expression = { kw_count ~ "(" ~ (star_return | identifier) ~ ")" }
property_return = { identifier ~ "." ~ identifier }
variable_return = { identifier }
kw_count = @{ ^"count" ~ !identifier_continue }
```

- [ ] **Step 5: Update parser builder**

Make `build_return_item` set a `ReturnExpression` and alias. Keep the existing parser test helper:

```rust
fn return_items(query: &Query) -> &[ReturnItem]
```

Update old tests to assert `ReturnExpression::Variable` or `ReturnExpression::Property`.

- [ ] **Step 6: Verify and commit**

Run:

```bash
cargo test cypher::parser
cargo fmt --check
```

Commit:

```bash
git add src/cypher/cypher.pest src/cypher/ast.rs src/cypher/parser.rs
git commit -m "feat: parse RETURN count"
```

## Task 2: Plan Count Return Expressions

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add tests:

```rust
#[test]
fn accepts_return_count_expressions() {
    let star = plan(parse_query("MATCH (n:Person) RETURN count(*)").expect("parse query"))
        .expect("plan count star");
    let variable = plan(parse_query("MATCH (n:Person) RETURN count(n) AS total").expect("parse query"))
        .expect("plan count variable");

    assert_eq!(star.returns.len(), 1);
    assert_eq!(variable.returns.len(), 1);
}

#[test]
fn rejects_return_count_unbound_variable() {
    let query = parse_query("MATCH (n:Person) RETURN count(m)").expect("parse query");

    let error = plan(query).expect_err("unbound count variable");

    assert!(matches!(error, Error::Validation(message) if message.contains("m")));
}

#[test]
fn rejects_mixed_aggregate_and_non_aggregate_returns() {
    let query = parse_query("MATCH (n:Person) RETURN count(n), n").expect("parse query");

    let error = plan(query).expect_err("mixed aggregate return");

    assert!(matches!(error, Error::Validation(message) if message.contains("aggregate")));
}
```

- [ ] **Step 2: Run planner tests and verify RED**

Run:

```bash
cargo test cypher::planner::tests::accepts_return_count_expressions
```

Expected: fail until planner validates `ReturnExpression`.

- [ ] **Step 3: Update planner validation**

Add helper logic:

```rust
fn validate_return_item(item: &ReturnItem, bound_variables: &[String]) -> Result<()>
fn return_item_is_aggregate(item: &ReturnItem) -> bool
fn validate_aggregate_returns(returns: &[ReturnItem]) -> Result<()>
```

Rules:

- `Variable` and `Property` require bound variable.
- `CountVariable` requires bound variable.
- `CountStar` requires no variable.
- If any return item is aggregate, the return list length must be `1`.

- [ ] **Step 4: Update helper functions**

Update `return_column`, `return_expression_matches`, and alias matching to use `ReturnExpression`.

- [ ] **Step 5: Verify and commit**

Run:

```bash
cargo test cypher::planner
cargo fmt --check
```

Commit:

```bash
git add src/cypher/planner.rs
git commit -m "feat: plan RETURN count"
```

## Task 3: Execute Count Return Expressions

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing executor/API tests**

Add tests for:

```cypher
MATCH (n:Person) RETURN count(*)
MATCH (n:Person) WHERE n.active = true RETURN count(n) AS active
```

Expected rows are single `Value::Integer` records with columns `count(*)` or the alias.

- [ ] **Step 2: Run tests and verify RED**

Run:

```bash
cargo test return_count
cargo test --test query_api query_returns_count
```

Expected: fail until executor aggregate projection exists.

- [ ] **Step 3: Add executor count path**

Before normal row projection:

```rust
if returns_are_single_count(&plan.returns) {
    let columns = plan.returns.iter().map(return_column).collect::<Vec<_>>();
    let rows = vec![count_record(&rows, &plan.returns[0])?];
    return Ok(QueryResult { columns, rows });
}
```

`count(*)` returns `rows.len()`. `count(variable)` counts rows containing that variable.

- [ ] **Step 4: Update projection helpers**

Update `project_item`, `return_column`, `expression_column`, `order_column_index`, and related helpers to use `ReturnExpression`.

- [ ] **Step 5: Verify and commit**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Commit:

```bash
git add src/cypher/executor.rs tests/query_api.rs
git commit -m "feat: execute RETURN count"
```

## Self-Review

- Spec coverage: parser, planner, executor, aliases, validation, unsupported forms, and public API tests are covered.
- Placeholder scan: no placeholders remain.
- Type consistency: `ReturnExpression`, `ReturnItem`, `ReturnProjection`, `Query`, and `Plan` names are consistent.
