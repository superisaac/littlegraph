# RETURN Star Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add read-only `RETURN *` support by expanding it to all named `MATCH` bindings.

**Architecture:** Parse `RETURN *` as a distinct AST projection, then expand it in the planner to the existing `Vec<ReturnItem>` representation. The executor stays focused on projecting concrete return items, so ordering, distinct, skip, and limit reuse existing behavior.

**Tech Stack:** Rust, pest parser, existing in-memory storage, existing `cargo test`/`cargo clippy` checks.

---

## File Structure

- Modify `src/cypher/cypher.pest`: add a `star_return` grammar rule and allow it as the whole return projection.
- Modify `src/cypher/ast.rs`: add `ReturnProjection` and update `Query::returns`.
- Modify `src/cypher/parser.rs`: parse star and explicit return projections.
- Modify `src/cypher/planner.rs`: expand star to bound variables.
- Modify `src/cypher/executor.rs`: add executor regression tests; production executor should continue consuming concrete `Vec<ReturnItem>`.
- Modify `tests/query_api.rs`: add public API coverage and update unsupported read-feature expectations.

## Task 1: Parse RETURN Star

**Files:**
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add parser tests:

```rust
#[test]
fn parses_return_star() {
    let query = parse_query("MATCH (n) RETURN *").expect("parse query");

    assert_eq!(query.returns, ReturnProjection::Star);
}

#[test]
fn parses_return_distinct_star() {
    let query = parse_query("MATCH (n) RETURN DISTINCT *").expect("parse query");

    assert!(query.distinct);
    assert_eq!(query.returns, ReturnProjection::Star);
}

#[test]
fn rejects_mixed_return_star_and_items() {
    let error = parse_query("MATCH (n) RETURN *, n").expect_err("mixed star return");

    assert!(matches!(error, Error::Parse(_) | Error::UnsupportedQueryFeature(_)));
}
```

- [ ] **Step 2: Run parser tests and verify RED**

Run:

```bash
cargo test cypher::parser::tests::parses_return_star cypher::parser::tests::parses_return_distinct_star cypher::parser::tests::rejects_mixed_return_star_and_items
```

Expected: parse tests for star fail because `*` is not supported yet.

- [ ] **Step 3: Add AST projection**

In `src/cypher/ast.rs`, add:

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReturnProjection {
    Items(Vec<ReturnItem>),
    Star,
}
```

Change `Query`:

```rust
pub returns: ReturnProjection,
```

- [ ] **Step 4: Add grammar support**

Change `return_clause` and add `star_return`:

```pest
return_clause = { kw_return ~ kw_distinct? ~ return_projection }
return_projection = { star_return | return_items }
return_items = { return_item ~ ("," ~ return_item)* }
star_return = { "*" }
```

- [ ] **Step 5: Parse projection**

Update parser imports to include `ReturnProjection`. In `build_query`, initialize:

```rust
let mut returns = None;
```

For `Rule::return_clause`, parse either `star_return` or `return_items`, and set:

```rust
returns = Some(build_return_projection(pair)?);
```

Require a projection before returning:

```rust
returns: returns.ok_or_else(|| Error::Parse("RETURN clause is missing projection".to_string()))?,
```

- [ ] **Step 6: Update existing parser assertions**

For tests that access `query.returns` directly, unwrap explicit items with a helper:

```rust
fn return_items(query: &Query) -> &[ReturnItem] {
    match &query.returns {
        ReturnProjection::Items(items) => items,
        ReturnProjection::Star => panic!("expected explicit return items"),
    }
}
```

- [ ] **Step 7: Run parser tests and commit**

Run:

```bash
cargo test cypher::parser
cargo fmt --check
```

Expected: parser tests pass.

Commit:

```bash
git add src/cypher/cypher.pest src/cypher/ast.rs src/cypher/parser.rs
git commit -m "feat: parse RETURN star"
```

## Task 2: Plan RETURN Star

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add planner tests:

```rust
#[test]
fn expands_return_star_to_bound_variables() {
    let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN *").expect("parse query");

    let plan = plan(query).expect("plan query");

    assert_eq!(plan.returns.iter().map(|item| item.variable.as_str()).collect::<Vec<_>>(), vec!["a", "r", "b"]);
    assert!(plan.returns.iter().all(|item| item.property.is_none() && item.alias.is_none()));
}

#[test]
fn accepts_order_by_expanded_return_star_variable() {
    let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN * ORDER BY a").expect("parse query");

    let plan = plan(query).expect("plan query");

    assert_eq!(plan.order_by.len(), 1);
}

#[test]
fn rejects_order_by_property_with_return_star_only() {
    let query = parse_query("MATCH (n:Person) RETURN * ORDER BY n.name").expect("parse query");

    let error = plan(query).expect_err("ORDER BY property is not projected");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}
```

- [ ] **Step 2: Run planner tests and verify RED**

Run:

```bash
cargo test cypher::planner::tests::expands_return_star_to_bound_variables cypher::planner::tests::accepts_order_by_expanded_return_star_variable cypher::planner::tests::rejects_order_by_property_with_return_star_only
```

Expected: planner tests fail until star expansion exists.

- [ ] **Step 3: Implement planner expansion**

Import `ReturnProjection`. After collecting `bound_variables`, build concrete returns:

```rust
let returns = expand_returns(&query.returns, &bound_variables)?;
```

Implement:

```rust
fn expand_returns(
    returns: &ReturnProjection,
    bound_variables: &[String],
) -> Result<Vec<ReturnItem>> {
    match returns {
        ReturnProjection::Items(items) => Ok(items.clone()),
        ReturnProjection::Star => Ok(bound_variables
            .iter()
            .cloned()
            .map(|variable| ReturnItem {
                variable,
                property: None,
                alias: None,
            })
            .collect()),
    }
}
```

Validate and store the expanded `returns`.

- [ ] **Step 4: Run planner tests and commit**

Run:

```bash
cargo test cypher::planner
cargo fmt --check
```

Expected: planner tests pass.

Commit:

```bash
git add src/cypher/planner.rs
git commit -m "feat: plan RETURN star"
```

## Task 3: Execute RETURN Star Through Public API

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing executor/API tests**

Add executor and integration tests for:

```cypher
MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) RETURN *
MATCH (n:Person) RETURN DISTINCT * ORDER BY n SKIP 1 LIMIT 1
```

Assert columns are expanded variable names and values are existing `Value::Node` / `Value::Relationship` values.

- [ ] **Step 2: Run tests and verify RED if Task 2 is not complete**

Run:

```bash
cargo test return_star
cargo test --test query_api query_returns_star
```

Expected after Task 2: tests pass without executor production changes. If they fail, fix only the projection path needed for concrete `ReturnItem` rows.

- [ ] **Step 3: Update unsupported read-feature test**

Remove `MATCH (n:Person) RETURN *` from unsupported read-feature cases because it is now supported.

- [ ] **Step 4: Run full verification and commit**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: all pass.

Commit:

```bash
git add src/cypher/executor.rs tests/query_api.rs
git commit -m "feat: execute RETURN star"
```

## Self-Review

- Spec coverage: syntax, AST, planner expansion, execution behavior, ordering, errors, and tests are covered by the tasks.
- Placeholder scan: no placeholders remain.
- Type consistency: `ReturnProjection`, `ReturnItem`, `Query::returns`, and `Plan::returns` names are consistent across tasks.
