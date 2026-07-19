# RETURN DISTINCT Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `RETURN DISTINCT` support to remove duplicate projected rows in read-only Cypher queries.

**Architecture:** Add a `distinct: bool` flag to the query AST and plan, parse optional `DISTINCT` after `RETURN`, and apply stable projected-row deduplication in the executor after projection and before ordering/pagination. Public API signatures remain unchanged.

**Tech Stack:** Rust, pest grammar, existing `cypher::ast`, `cypher::parser`, `cypher::planner`, `cypher::executor`, and `tests/query_api.rs`.

---

## File Structure

- Modify `src/cypher/ast.rs`: add `distinct: bool` to `Query`.
- Modify `src/cypher/cypher.pest`: add optional `kw_distinct` to `return_clause`.
- Modify `src/cypher/parser.rs`: parse `DISTINCT` into `Query::distinct` and add parser tests.
- Modify `src/cypher/planner.rs`: carry `distinct` into `Plan` and add planner tests.
- Modify `src/cypher/executor.rs`: deduplicate projected `Record` values before `ORDER BY`, `SKIP`, and `LIMIT`; add executor tests.
- Modify `tests/query_api.rs`: add public API coverage.

## Task 1: AST And Parser

**Files:**
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add these tests near existing parser `RETURN` tests in `src/cypher/parser.rs`:

```rust
#[test]
fn parses_return_distinct() {
    let query = parse_query("MATCH (n) RETURN DISTINCT n.name").expect("parse query");

    assert!(query.distinct);
    assert_eq!(query.returns[0].variable, "n");
    assert_eq!(query.returns[0].property.as_deref(), Some("name"));
}

#[test]
fn parses_return_distinct_case_insensitively_with_alias_order_skip_limit() {
    let query = parse_query(
        "MATCH (n) RETURN dIsTiNcT n.name AS name ORDER BY name SKIP 1 LIMIT 2",
    )
    .expect("parse query");

    assert!(query.distinct);
    assert_eq!(query.returns[0].alias.as_deref(), Some("name"));
    assert_eq!(query.order_by.len(), 1);
    assert_eq!(query.skip, Some(RowCount::Literal(1)));
    assert_eq!(query.limit, Some(RowCount::Literal(2)));
}

#[test]
fn parses_return_without_distinct_by_default() {
    let query = parse_query("MATCH (n) RETURN n.name").expect("parse query");

    assert!(!query.distinct);
}
```

- [ ] **Step 2: Run parser tests and confirm RED**

Run:

```bash
cargo test cypher::parser
```

Expected: FAIL because `Query` has no `distinct` field and grammar does not parse `DISTINCT`.

- [ ] **Step 3: Extend AST**

In `src/cypher/ast.rs`, add `distinct` before `returns`:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub distinct: bool,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
}
```

- [ ] **Step 4: Extend grammar**

In `src/cypher/cypher.pest`, change:

```pest
return_clause = { kw_return ~ return_item ~ ("," ~ return_item)* }
```

to:

```pest
return_clause = { kw_return ~ kw_distinct? ~ return_item ~ ("," ~ return_item)* }
```

Add this keyword near the other keyword rules:

```pest
kw_distinct = @{ ^"distinct" ~ !identifier_continue }
```

- [ ] **Step 5: Parse the distinct flag**

In `src/cypher/parser.rs`, add a `distinct` local to `build_query`:

```rust
let mut distinct = false;
```

Replace the `Rule::return_clause` arm with:

```rust
Rule::return_clause => {
    distinct = pair
        .clone()
        .into_inner()
        .any(|pair| pair.as_rule() == Rule::kw_distinct);
    returns = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::return_item)
        .map(build_return_item)
        .collect::<Result<Vec<_>>>()?;
}
```

Add `distinct` to the constructed `Query`:

```rust
Ok(Query {
    pattern: pattern.ok_or_else(|| Error::Parse("query is missing MATCH".to_string()))?,
    predicate,
    distinct,
    returns,
    order_by,
    skip,
    limit,
})
```

- [ ] **Step 6: Update any direct `Query` literals**

Run:

```bash
rg -n "Query \\{" src tests
```

For every direct `Query { ... }` literal outside `build_query`, add `distinct: false` unless the test explicitly needs `true`.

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
git commit -m "feat: parse RETURN DISTINCT"
```

## Task 2: Planner Carry-Through

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add these tests near existing planner `RETURN` and `ORDER BY` tests in `src/cypher/planner.rs`:

```rust
#[test]
fn carries_return_distinct_into_plan() {
    let query = parse_query("MATCH (n:Person) RETURN DISTINCT n.name").expect("parse query");

    let plan = plan(query).expect("plan query");

    assert!(plan.distinct);
}

#[test]
fn validates_order_by_alias_with_return_distinct() {
    let query = parse_query(
        "MATCH (n:Person) RETURN DISTINCT n.name AS name ORDER BY name",
    )
    .expect("parse query");

    let plan = plan(query).expect("plan query");

    assert!(plan.distinct);
    assert_eq!(plan.order_by.len(), 1);
}
```

- [ ] **Step 2: Run planner tests and confirm RED**

Run:

```bash
cargo test cypher::planner
```

Expected: FAIL because `Plan` has no `distinct` field.

- [ ] **Step 3: Extend `Plan`**

In `src/cypher/planner.rs`, add `distinct` before `returns`:

```rust
pub struct Plan {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub distinct: bool,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub skip: Option<RowCount>,
    pub limit: Option<RowCount>,
    pub bound_variables: Vec<String>,
}
```

In `plan`, include:

```rust
distinct: query.distinct,
```

- [ ] **Step 4: Run planner tests and confirm GREEN**

Run:

```bash
cargo test cypher::planner
```

Expected: PASS.

- [ ] **Step 5: Commit planner support**

Run:

```bash
git add src/cypher/planner.rs
git commit -m "feat: plan RETURN DISTINCT"
```

## Task 3: Executor And Public API

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing executor tests**

Add these tests near existing executor `ORDER BY`/`LIMIT` tests in `src/cypher/executor.rs`:

```rust
#[test]
fn return_distinct_removes_duplicate_single_column_rows() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan("MATCH (n:Person) RETURN DISTINCT n.active ORDER BY n.active");

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![Value::Null, Value::Boolean(true)]
    );
}

#[test]
fn return_distinct_removes_duplicate_multi_column_rows() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan(
        "MATCH (n:Person) RETURN DISTINCT n.active AS active, n.deleted AS deleted ORDER BY active, deleted",
    );

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(result.rows.len(), 2);
    assert_eq!(result.columns, vec!["active".to_string(), "deleted".to_string()]);
}

#[test]
fn return_distinct_is_applied_before_skip_and_limit() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan(
        "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active SKIP 1 LIMIT 1",
    );

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::Boolean(true)]);
}
```

- [ ] **Step 2: Run executor tests and confirm RED**

Run:

```bash
cargo test cypher::executor
```

Expected: FAIL because executor ignores `Plan::distinct`.

- [ ] **Step 3: Implement stable row deduplication**

In `src/cypher/executor.rs`, add this helper near `apply_order_by`:

```rust
fn apply_distinct(rows: &mut Vec<Record>, distinct: bool) {
    if !distinct {
        return;
    }

    let mut seen = Vec::<Vec<Value>>::new();
    rows.retain(|row| {
        if seen.iter().any(|values| values == &row.values) {
            false
        } else {
            seen.push(row.values.clone());
            true
        }
    });
}
```

Update `execute` after projection and before `apply_order_by`:

```rust
apply_distinct(&mut rows, plan.distinct);
apply_order_by(&mut rows, &columns, &plan.returns, &plan.order_by)?;
```

- [ ] **Step 4: Run executor tests and confirm GREEN**

Run:

```bash
cargo test cypher::executor
```

Expected: PASS.

- [ ] **Step 5: Write public API tests**

Add these tests near existing API pagination and alias tests in `tests/query_api.rs`:

```rust
#[test]
fn query_returns_distinct_alias_rows() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["active".to_string()]);
    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![Value::Null, Value::Boolean(true)]
    );
}

#[test]
fn query_applies_distinct_before_skip_and_limit() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active SKIP 1 LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::Boolean(true)]);
}
```

- [ ] **Step 6: Run public API tests**

Run:

```bash
cargo test --test query_api
```

Expected: PASS.

- [ ] **Step 7: Run full verification**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: all PASS.

- [ ] **Step 8: Commit executor and API support**

Run:

```bash
git add src/cypher/executor.rs tests/query_api.rs
git commit -m "feat: execute RETURN DISTINCT"
```

## Self-Review Notes

- The plan covers every requirement in `docs/superpowers/specs/2026-07-19-return-distinct-design.md`.
- `DISTINCT` is scoped to full projected rows only.
- Deduplication is intentionally simple and stable because `Value` does not implement `Eq` or `Hash`.
- No task touches `vendors/neo4j`.
- Each implementation task has RED/GREEN verification and a focused commit.
