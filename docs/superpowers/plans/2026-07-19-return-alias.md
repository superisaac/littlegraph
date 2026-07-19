# RETURN Alias Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add simple `RETURN ... AS ...` aliases to the read-only Cypher query path.

**Architecture:** Extend `ReturnItem` with an optional alias, parse aliases in `RETURN` items, validate `ORDER BY` references against either returned expressions or aliases, and use aliases as projected column names. Query execution and public API signatures stay unchanged.

**Tech Stack:** Rust, pest grammar, existing `cypher::ast`, `cypher::parser`, `cypher::planner`, `cypher::executor`, and `tests/query_api.rs`.

---

## File Structure

- Modify `src/cypher/ast.rs`: add `alias: Option<String>` to `ReturnItem`.
- Modify `src/cypher/cypher.pest`: add `kw_as` and optional alias syntax to `return_item`.
- Modify `src/cypher/parser.rs`: parse aliases and update parser tests.
- Modify `src/cypher/planner.rs`: validate `ORDER BY` by returned expression or alias and update planner tests.
- Modify `src/cypher/executor.rs`: use aliases in result columns and resolve `ORDER BY` columns through aliases.
- Modify `tests/query_api.rs`: add public API alias coverage.

## Task 1: AST And Parser

**Files:**
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add these tests near the existing parser `RETURN`/`ORDER BY` tests in `src/cypher/parser.rs`:

```rust
#[test]
fn parses_return_aliases() {
    let query =
        parse_query("MATCH (n) RETURN n.name AS name, n AS node").expect("parse query");

    assert_eq!(query.returns[0].variable, "n");
    assert_eq!(query.returns[0].property.as_deref(), Some("name"));
    assert_eq!(query.returns[0].alias.as_deref(), Some("name"));
    assert_eq!(query.returns[1].variable, "n");
    assert_eq!(query.returns[1].property, None);
    assert_eq!(query.returns[1].alias.as_deref(), Some("node"));
}

#[test]
fn parses_return_alias_keyword_case_insensitively() {
    let query = parse_query("MATCH (n) RETURN n.name aS name").expect("parse query");

    assert_eq!(query.returns[0].alias.as_deref(), Some("name"));
}
```

- [ ] **Step 2: Run parser tests and confirm RED**

Run:

```bash
cargo test cypher::parser::tests::parses_return_aliases cypher::parser::tests::parses_return_alias_keyword_case_insensitively
```

Expected: FAIL because `ReturnItem` has no `alias` field and the grammar does not parse `AS`.

- [ ] **Step 3: Extend AST**

In `src/cypher/ast.rs`, change `ReturnItem` to:

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReturnItem {
    pub variable: String,
    pub property: Option<String>,
    pub alias: Option<String>,
}
```

- [ ] **Step 4: Extend grammar**

In `src/cypher/cypher.pest`, change:

```pest
return_item = { identifier ~ ("." ~ identifier)? }
```

to:

```pest
return_item = { identifier ~ ("." ~ identifier)? ~ (kw_as ~ identifier)? }
```

Add the keyword rule near the other keyword rules:

```pest
kw_as = @{ ^"as" ~ !identifier_continue }
```

- [ ] **Step 5: Parse aliases**

In `src/cypher/parser.rs`, replace `build_return_item` with:

```rust
fn build_return_item(return_item: Pair<'_, Rule>) -> Result<ReturnItem> {
    let mut variable = None;
    let mut property = None;
    let mut alias = None;
    let mut saw_as = false;

    for pair in return_item.into_inner() {
        match pair.as_rule() {
            Rule::identifier if variable.is_none() => {
                variable = Some(pair.as_str().to_string());
            }
            Rule::identifier if saw_as => {
                alias = Some(pair.as_str().to_string());
                saw_as = false;
            }
            Rule::identifier => {
                property = Some(pair.as_str().to_string());
            }
            Rule::kw_as => {
                saw_as = true;
            }
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing return item: {rule:?}"
                )));
            }
        }
    }

    Ok(ReturnItem {
        variable: variable
            .ok_or_else(|| Error::Parse("return item is missing a variable".to_string()))?,
        property,
        alias,
    })
}
```

- [ ] **Step 6: Update existing `ReturnItem` literals**

Run:

```bash
rg -n "ReturnItem \\{" src tests
```

For every `ReturnItem { variable, property }` literal, add `alias: None`.

- [ ] **Step 7: Run parser tests and confirm GREEN**

Run:

```bash
cargo test cypher::parser
```

Expected: PASS.

- [ ] **Step 8: Commit parser support**

Run:

```bash
git add src/cypher/ast.rs src/cypher/cypher.pest src/cypher/parser.rs
git commit -m "feat: parse RETURN aliases"
```

## Task 2: Planner Alias Validation

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add these tests near existing `ORDER BY` planner tests in `src/cypher/planner.rs`:

```rust
#[test]
fn accepts_order_by_return_alias() {
    let query =
        parse_query("MATCH (n:Person) RETURN n.name AS name ORDER BY name").expect("parse query");

    let plan = plan(query).expect("plan query");

    assert_eq!(plan.order_by.len(), 1);
}

#[test]
fn accepts_order_by_original_expression_when_return_has_alias() {
    let query =
        parse_query("MATCH (n:Person) RETURN n.name AS name ORDER BY n.name").expect("parse query");

    let plan = plan(query).expect("plan query");

    assert_eq!(plan.order_by.len(), 1);
}

#[test]
fn rejects_unknown_order_by_alias() {
    let query =
        parse_query("MATCH (n:Person) RETURN n.name AS name ORDER BY missing").expect("parse query");

    let error = plan(query).expect_err("unknown alias");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}
```

- [ ] **Step 2: Run planner tests and confirm RED**

Run:

```bash
cargo test cypher::planner::tests::accepts_order_by_return_alias cypher::planner::tests::accepts_order_by_original_expression_when_return_has_alias cypher::planner::tests::rejects_unknown_order_by_alias
```

Expected: FAIL because planner still treats bare `ORDER BY name` as an unbound variable and exact expression matching includes aliases.

- [ ] **Step 3: Add expression and alias helpers**

In `src/cypher/planner.rs`, add these helpers near `validate_order_by`:

```rust
fn return_expression_matches(left: &ReturnItem, right: &ReturnItem) -> bool {
    left.variable == right.variable && left.property == right.property
}

fn order_by_matches_alias(order_item: &ReturnItem, returns: &[ReturnItem]) -> bool {
    if order_item.property.is_some() {
        return false;
    }

    returns
        .iter()
        .any(|return_item| return_item.alias.as_deref() == Some(order_item.variable.as_str()))
}
```

- [ ] **Step 4: Update `validate_order_by`**

Replace the current unbound-variable and exact-return matching checks inside `validate_order_by` with:

```rust
let matches_alias = order_by_matches_alias(&order_item.item, returns);

if !matches_alias
    && !bound_variables
        .iter()
        .any(|variable| variable == &order_item.item.variable)
{
    return Err(Error::Validation(format!(
        "ORDER BY variable `{}` is not bound by the MATCH pattern",
        order_item.item.variable
    )));
}

if !matches_alias
    && !returns
        .iter()
        .any(|return_item| return_expression_matches(return_item, &order_item.item))
{
    return Err(Error::Validation(format!(
        "ORDER BY item `{}` must also appear in RETURN",
        return_column(&order_item.item)
    )));
}
```

- [ ] **Step 5: Make `return_column` prefer aliases**

Change `return_column` in `src/cypher/planner.rs` to:

```rust
fn return_column(item: &ReturnItem) -> String {
    item.alias.as_ref().map_or_else(
        || {
            item.property.as_ref().map_or_else(
                || item.variable.clone(),
                |property| format!("{}.{}", item.variable, property),
            )
        },
        Clone::clone,
    )
}
```

- [ ] **Step 6: Run planner tests and confirm GREEN**

Run:

```bash
cargo test cypher::planner
```

Expected: PASS.

- [ ] **Step 7: Commit planner validation**

Run:

```bash
git add src/cypher/planner.rs
git commit -m "feat: plan RETURN aliases"
```

## Task 3: Executor And Public API

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing executor tests**

Add these tests near existing `ORDER BY` executor tests in `src/cypher/executor.rs`:

```rust
#[test]
fn return_aliases_name_projected_columns() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan("MATCH (n:Person) RETURN n.name AS name, n AS node ORDER BY name LIMIT 1");

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(result.columns, vec!["name".to_string(), "node".to_string()]);
    assert_eq!(result.rows[0].values[0], Value::String("Alice".to_string()));
}

#[test]
fn order_by_uses_return_alias() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan("MATCH (n:Person) RETURN n.name AS name ORDER BY name DESC");

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}
```

- [ ] **Step 2: Run executor tests and confirm RED**

Run:

```bash
cargo test cypher::executor::tests::return_aliases_name_projected_columns cypher::executor::tests::order_by_uses_return_alias
```

Expected: FAIL because columns still use expression names and executor `ORDER BY` lookup does not resolve aliases.

- [ ] **Step 3: Add executor helpers**

In `src/cypher/executor.rs`, replace `return_column` with:

```rust
fn return_column(item: &ReturnItem) -> String {
    item.alias.as_ref().map_or_else(
        || expression_column(item),
        Clone::clone,
    )
}

fn expression_column(item: &ReturnItem) -> String {
    item.property.as_ref().map_or_else(
        || item.variable.clone(),
        |property| format!("{}.{}", item.variable, property),
    )
}

fn order_column(item: &ReturnItem, returns: &[ReturnItem]) -> String {
    if item.property.is_none() {
        if returns
            .iter()
            .any(|return_item| return_item.alias.as_deref() == Some(item.variable.as_str()))
        {
            return item.variable.clone();
        }
    }

    expression_column(item)
}
```

- [ ] **Step 4: Update `apply_order_by` signature and call**

Change the call in `execute` from:

```rust
apply_order_by(&mut rows, &columns, &plan.order_by)?;
```

to:

```rust
apply_order_by(&mut rows, &columns, &plan.returns, &plan.order_by)?;
```

Change `apply_order_by` signature and column mapping to:

```rust
fn apply_order_by(
    rows: &mut [Record],
    columns: &[String],
    returns: &[ReturnItem],
    order_by: &[OrderItem],
) -> Result<()> {
    let order_columns = order_by
        .iter()
        .map(|item| {
            let column = order_column(&item.item, returns);
            columns
                .iter()
                .position(|projected| projected == &column)
                .ok_or_else(|| {
                    Error::Execution(format!("ORDER BY item `{column}` was not projected"))
                })
                .map(|index| (index, item.direction))
        })
        .collect::<Result<Vec<_>>>()?;

    rows.sort_by(|left, right| compare_records(left, right, &order_columns));
    Ok(())
}
```

- [ ] **Step 5: Run executor tests and confirm GREEN**

Run:

```bash
cargo test cypher::executor
```

Expected: PASS.

- [ ] **Step 6: Write public API tests**

Add these tests near existing `ORDER BY`/`SKIP` tests in `tests/query_api.rs`:

```rust
#[test]
fn query_returns_alias_columns_and_orders_by_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name ORDER BY name DESC",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn query_returns_multiple_alias_columns() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name, n.age AS age ORDER BY age DESC LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string(), "age".to_string()]);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Carol".to_string()), Value::Integer(41)]
    );
}

#[test]
fn query_rejects_unknown_order_by_alias() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name ORDER BY missing",
            Params::new(),
        )
        .expect_err("unknown alias");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}
```

- [ ] **Step 7: Run public API tests**

Run:

```bash
cargo test --test query_api
```

Expected: PASS.

- [ ] **Step 8: Run full verification**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: all PASS.

- [ ] **Step 9: Commit executor and API support**

Run:

```bash
git add src/cypher/executor.rs tests/query_api.rs
git commit -m "feat: execute RETURN aliases"
```

## Self-Review Notes

- The plan covers every requirement in `docs/superpowers/specs/2026-07-19-return-alias-design.md`.
- Alias scope is limited to projected column names and `ORDER BY` resolution.
- No task touches `vendors/neo4j`.
- Each implementation task has a test-first RED/GREEN sequence and a focused commit.
