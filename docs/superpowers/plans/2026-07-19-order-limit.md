# ORDER BY And LIMIT Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add optional `ORDER BY` and `LIMIT` support to the existing read-only `MATCH ... RETURN` Cypher query path.

**Architecture:** Extend the existing parser AST with `OrderItem`, `OrderDirection`, and `Limit`, then parse optional `ORDER BY` and `LIMIT` clauses after `RETURN`. The planner validates ordering references and literal limits; the executor sorts projected records and truncates them after projection. The public API stays unchanged: users still call `Graph::query(query, params)`.

**Tech Stack:** Rust 2021, existing `pest` grammar/parser, existing in-memory `Storage`, existing `Graph::query`, `cargo test`, `cargo clippy`.

---

## File Structure

- Modify `src/cypher/ast.rs`: add `Query::order_by`, `Query::limit`, `OrderItem`, `OrderDirection`, and `Limit`.
- Modify `src/cypher/cypher.pest`: add optional `ORDER BY` and `LIMIT` grammar after `RETURN`.
- Modify `src/cypher/parser.rs`: build order and limit AST values.
- Modify `src/cypher/planner.rs`: carry order and limit in `Plan`, validate ordering references and literal limits.
- Modify `src/cypher/executor.rs`: sort projected records and apply limits.
- Modify `tests/query_api.rs`: add public API tests and update unsupported feature coverage.

## Task 1: AST And Parser For ORDER BY And LIMIT

**Files:**
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add these tests to `src/cypher/parser.rs` inside the existing `#[cfg(test)] mod tests`:

```rust
#[test]
fn parses_order_by_single_property_default_ascending() {
    let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY n.name")
        .expect("parse query");

    assert_eq!(query.order_by.len(), 1);
    assert_eq!(query.order_by[0].item.variable, "n");
    assert_eq!(query.order_by[0].item.property.as_deref(), Some("name"));
    assert_eq!(query.order_by[0].direction, OrderDirection::Ascending);
}

#[test]
fn parses_order_by_multiple_items_with_directions() {
    let query = parse_query(
        "MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC, n.name ASC",
    )
    .expect("parse query");

    assert_eq!(query.order_by.len(), 2);
    assert_eq!(query.order_by[0].item.property.as_deref(), Some("age"));
    assert_eq!(query.order_by[0].direction, OrderDirection::Descending);
    assert_eq!(query.order_by[1].item.property.as_deref(), Some("name"));
    assert_eq!(query.order_by[1].direction, OrderDirection::Ascending);
}

#[test]
fn parses_literal_and_parameter_limits() {
    let literal = parse_query("MATCH (n) RETURN n LIMIT 10").expect("parse literal limit");
    assert_eq!(literal.limit, Some(Limit::Literal(10)));

    let parameter = parse_query("MATCH (n) RETURN n LIMIT $limit").expect("parse parameter limit");
    assert_eq!(parameter.limit, Some(Limit::Parameter("limit".to_string())));
}

#[test]
fn parses_order_by_before_limit() {
    let query = parse_query("MATCH (n) RETURN n.name ORDER BY n.name DESC LIMIT $limit")
        .expect("parse query");

    assert_eq!(query.order_by.len(), 1);
    assert_eq!(query.order_by[0].direction, OrderDirection::Descending);
    assert_eq!(query.limit, Some(Limit::Parameter("limit".to_string())));
}
```

Update the test imports in `src/cypher/parser.rs`:

```rust
use crate::cypher::ast::{
    Direction, Expression, Limit, NodePattern, OrderDirection, Predicate, PropertyPredicate,
    RelationshipPattern, ReturnItem,
};
```

- [ ] **Step 2: Run parser tests to verify failure**

Run: `cargo test cypher::parser`

Expected: FAIL because `Limit`, `OrderDirection`, `Query::order_by`, `Query::limit`, and grammar support do not exist.

- [ ] **Step 3: Add AST types**

Update `src/cypher/ast.rs` so `Query` includes:

```rust
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<Limit>,
}
```

Append:

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderItem {
    pub item: ReturnItem,
    pub direction: OrderDirection,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderDirection {
    Ascending,
    Descending,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Limit {
    Literal(i64),
    Parameter(String),
}
```

- [ ] **Step 4: Extend pest grammar**

Update `src/cypher/cypher.pest`:

```pest
query = { SOI ~ match_clause ~ where_clause? ~ return_clause ~ order_clause? ~ limit_clause? ~ EOI }

order_clause = { kw_order ~ kw_by ~ order_item ~ ("," ~ order_item)* }
order_item = { return_item ~ order_direction? }
order_direction = { kw_asc | kw_desc }
limit_clause = { kw_limit ~ limit_value }
limit_value = { parameter | integer }

kw_order = @{ ^"order" ~ !identifier_continue }
kw_by = @{ ^"by" ~ !identifier_continue }
kw_asc = @{ ^"asc" ~ !identifier_continue }
kw_desc = @{ ^"desc" ~ !identifier_continue }
kw_limit = @{ ^"limit" ~ !identifier_continue }
```

Keep the existing `return_clause`, `return_item`, `parameter`, and literal rules.

- [ ] **Step 5: Build order and limit AST in parser**

Update imports at the top of `src/cypher/parser.rs`:

```rust
use crate::cypher::ast::{
    ComparisonOperator, Direction, Expression, Limit, NodePattern, Operand, OrderDirection,
    OrderItem, Pattern, PatternChain, Predicate, PropertyPredicate, Query, RelationshipPattern,
    ReturnItem,
};
```

In `build_query`, initialize:

```rust
let mut order_by = Vec::new();
let mut limit = None;
```

Handle new rules:

```rust
Rule::order_clause => order_by = build_order_clause(pair)?,
Rule::limit_clause => limit = Some(build_limit_clause(pair)?),
```

Return:

```rust
Ok(Query {
    pattern: pattern.ok_or_else(|| Error::Parse("query is missing MATCH".to_string()))?,
    predicate,
    returns,
    order_by,
    limit,
})
```

Add helpers:

```rust
fn build_order_clause(order_clause: Pair<'_, Rule>) -> Result<Vec<OrderItem>> {
    order_clause
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::order_item)
        .map(build_order_item)
        .collect()
}

fn build_order_item(order_item: Pair<'_, Rule>) -> Result<OrderItem> {
    let mut item = None;
    let mut direction = OrderDirection::Ascending;

    for pair in order_item.into_inner() {
        match pair.as_rule() {
            Rule::return_item => item = Some(build_return_item(pair)?),
            Rule::order_direction => direction = build_order_direction(pair)?,
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing ORDER BY item: {rule:?}"
                )))
            }
        }
    }

    Ok(OrderItem {
        item: item.ok_or_else(|| Error::Parse("ORDER BY item is missing expression".to_string()))?,
        direction,
    })
}

fn build_order_direction(order_direction: Pair<'_, Rule>) -> Result<OrderDirection> {
    let direction = order_direction
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("ORDER BY direction is empty".to_string()))?;

    match direction.as_rule() {
        Rule::kw_asc => Ok(OrderDirection::Ascending),
        Rule::kw_desc => Ok(OrderDirection::Descending),
        rule => Err(Error::Parse(format!("unexpected ORDER BY direction: {rule:?}"))),
    }
}

fn build_limit_clause(limit_clause: Pair<'_, Rule>) -> Result<Limit> {
    let value = limit_clause
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::limit_value)
        .ok_or_else(|| Error::Parse("LIMIT clause is missing a value".to_string()))?;
    build_limit(value)
}

fn build_limit(limit_value: Pair<'_, Rule>) -> Result<Limit> {
    let inner = limit_value
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("LIMIT value is empty".to_string()))?;

    match inner.as_rule() {
        Rule::integer => inner
            .as_str()
            .parse::<i64>()
            .map(Limit::Literal)
            .map_err(|error| Error::Parse(format!("invalid LIMIT integer: {error}"))),
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("LIMIT parameter is missing a name".to_string()))?;
            Ok(Limit::Parameter(parameter.as_str().to_string()))
        }
        rule => Err(Error::Parse(format!("unexpected LIMIT value: {rule:?}"))),
    }
}
```

- [ ] **Step 6: Run parser tests**

Run: `cargo test cypher::parser`

Expected: PASS.

- [ ] **Step 7: Run full checks**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: PASS. If existing public API tests fail because `ORDER BY` or `LIMIT` are now parsed but not yet executed, add a temporary planner guard returning `Error::UnsupportedQueryFeature("ORDER BY and LIMIT are parsed but not planned yet".to_string())`; remove that guard in Task 2.

- [ ] **Step 8: Commit**

```bash
git add src/cypher/ast.rs src/cypher/cypher.pest src/cypher/parser.rs src/cypher/planner.rs
git commit -m "feat: parse ORDER BY and LIMIT"
```

## Task 2: Planner Validation For ORDER BY And LIMIT

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add these tests to `src/cypher/planner.rs`:

```rust
#[test]
fn accepts_order_by_returned_items_and_limit() {
    let query = parse_query(
        "MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC, n.name ASC LIMIT 2",
    )
    .expect("parse query");

    let plan = plan(query).expect("plan query");

    assert_eq!(plan.order_by.len(), 2);
    assert!(plan.limit.is_some());
}

#[test]
fn rejects_order_by_item_not_in_return() {
    let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY n.age")
        .expect("parse query");

    let error = plan(query).expect_err("ORDER BY item must be returned");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}

#[test]
fn rejects_order_by_variable_not_bound_by_pattern() {
    let query = parse_query("MATCH (n:Person) RETURN n.name ORDER BY missing.name")
        .expect("parse query");

    let error = plan(query).expect_err("unbound ORDER BY variable");

    assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
}

#[test]
fn rejects_negative_literal_limit() {
    let query = parse_query("MATCH (n:Person) RETURN n.name LIMIT -1").expect("parse query");

    let error = plan(query).expect_err("negative limit");

    assert!(matches!(error, Error::Validation(message) if message.contains("LIMIT")));
}
```

- [ ] **Step 2: Run planner tests to verify failure**

Run: `cargo test cypher::planner`

Expected: FAIL because `Plan::order_by`, `Plan::limit`, and planner validation are not implemented.

- [ ] **Step 3: Carry order and limit through Plan**

Update imports:

```rust
use crate::cypher::ast::{Limit, Operand, OrderItem, Pattern, Predicate, Query, ReturnItem};
```

Update `Plan`:

```rust
pub struct Plan {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
    pub order_by: Vec<OrderItem>,
    pub limit: Option<Limit>,
    pub bound_variables: Vec<String>,
}
```

Update `plan` before constructing `Plan`:

```rust
validate_order_by(&query.order_by, &query.returns, &bound_variables)?;
validate_limit(query.limit.as_ref())?;
```

Update `Plan` construction:

```rust
Ok(Plan {
    pattern: query.pattern,
    predicate: query.predicate,
    returns: query.returns,
    order_by: query.order_by,
    limit: query.limit,
    bound_variables,
})
```

- [ ] **Step 4: Implement order and limit validation**

Add:

```rust
fn validate_order_by(
    order_by: &[OrderItem],
    returns: &[ReturnItem],
    bound_variables: &[String],
) -> Result<()> {
    for order_item in order_by {
        if !bound_variables
            .iter()
            .any(|variable| variable == &order_item.item.variable)
        {
            return Err(Error::Validation(format!(
                "ORDER BY variable `{}` is not bound by the MATCH pattern",
                order_item.item.variable
            )));
        }

        if !returns.iter().any(|return_item| return_item == &order_item.item) {
            return Err(Error::Validation(format!(
                "ORDER BY item `{}` must also appear in RETURN",
                return_column(&order_item.item)
            )));
        }
    }

    Ok(())
}

fn validate_limit(limit: Option<&Limit>) -> Result<()> {
    if let Some(Limit::Literal(value)) = limit {
        if *value < 0 {
            return Err(Error::Validation(
                "LIMIT literal must be a non-negative integer".to_string(),
            ));
        }
    }

    Ok(())
}

fn return_column(item: &ReturnItem) -> String {
    item.property.as_ref().map_or_else(
        || item.variable.clone(),
        |property| format!("{}.{}", item.variable, property),
    )
}
```

- [ ] **Step 5: Run planner tests**

Run: `cargo test cypher::planner`

Expected: PASS.

- [ ] **Step 6: Run full checks**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: PASS. If public API tests fail because ordering or limiting is planned but not yet executed, continue to Task 3 before committing so no commit silently ignores ordering or limiting.

- [ ] **Step 7: Commit**

```bash
git add src/cypher/planner.rs
git commit -m "feat: validate ORDER BY and LIMIT"
```

## Task 3: Executor Sorting And Limiting

**Files:**
- Modify: `src/cypher/executor.rs`

- [ ] **Step 1: Write failing executor tests**

Add these tests to `src/cypher/executor.rs`:

```rust
#[test]
fn order_by_sorts_projected_rows_ascending_and_descending() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let ascending = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name");
    let descending = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name DESC");

    let ascending = execute(&storage, ascending, &Params::new()).expect("execute ascending");
    let descending = execute(&storage, descending, &Params::new()).expect("execute descending");

    assert_eq!(
        ascending.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
    assert_eq!(
        descending.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn order_by_uses_multiple_keys() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan(
        "MATCH (n:Person) RETURN n.name, n.active ORDER BY n.active DESC, n.name ASC",
    );

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn order_by_sorts_null_before_non_null_ascending() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan("MATCH (n:Person) RETURN n.name, n.deleted ORDER BY n.deleted");

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn limit_literal_and_parameter_truncate_rows() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let literal = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT 2");
    let parameter = parse_and_plan("MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT $limit");
    let params = Params::from([("limit".to_string(), Value::Integer(1))]);

    let literal = execute(&storage, literal, &Params::new()).expect("execute literal limit");
    let parameter = execute(&storage, parameter, &params).expect("execute parameter limit");

    assert_eq!(literal.rows.len(), 2);
    assert_eq!(parameter.rows.len(), 1);
}

#[test]
fn invalid_limit_parameter_is_validation_error() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan("MATCH (n:Person) RETURN n.name LIMIT $limit");
    let params = Params::from([("limit".to_string(), Value::String("two".to_string()))]);

    let error = execute(&storage, plan, &params).expect_err("invalid limit");

    assert!(matches!(error, Error::Validation(message) if message.contains("LIMIT")));
}
```

Use the existing executor fixture. If `active`, `age`, or `deleted` are not present in the fixture, keep the values introduced by the WHERE milestone:

```json
{"id":"alice","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}
{"id":"bob","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}
{"id":"carol","labels":["Person"],"properties":{"name":"Carol","age":41,"active":false,"deleted":true}}
```

- [ ] **Step 2: Run executor tests to verify failure**

Run: `cargo test cypher::executor`

Expected: FAIL because executor does not sort or limit projected records.

- [ ] **Step 3: Apply ordering and limit after projection**

In `execute`, replace final projection block with:

```rust
let columns = plan.returns.iter().map(return_column).collect::<Vec<_>>();
let mut rows = rows
    .iter()
    .map(|row| project_row(storage, row, &plan.returns))
    .collect::<Result<Vec<_>>>()?;

apply_order_by(&mut rows, &columns, &plan.order_by)?;
apply_limit(&mut rows, plan.limit.as_ref(), params)?;

Ok(QueryResult { columns, rows })
```

- [ ] **Step 4: Implement sorting and limiting helpers**

Update imports:

```rust
use crate::cypher::ast::{
    ComparisonOperator, Direction, Expression, Limit, NodePattern, Operand, OrderDirection,
    OrderItem, Pattern, Predicate, PropertyPredicate, RelationshipPattern, ReturnItem,
};
```

Add:

```rust
fn apply_order_by(rows: &mut [Record], columns: &[String], order_by: &[OrderItem]) -> Result<()> {
    let order_columns = order_by
        .iter()
        .map(|item| {
            columns
                .iter()
                .position(|column| column == &return_column(&item.item))
                .ok_or_else(|| {
                    Error::Execution(format!(
                        "ORDER BY item `{}` was not projected",
                        return_column(&item.item)
                    ))
                })
                .map(|index| (index, item.direction))
        })
        .collect::<Result<Vec<_>>>()?;

    rows.sort_by(|left, right| compare_records(left, right, &order_columns));
    Ok(())
}

fn compare_records(
    left: &Record,
    right: &Record,
    order_columns: &[(usize, OrderDirection)],
) -> Ordering {
    for (index, direction) in order_columns {
        let ordering = compare_sort_values(&left.values[*index], &right.values[*index]);
        let ordering = match direction {
            OrderDirection::Ascending => ordering,
            OrderDirection::Descending => ordering.reverse(),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }

    Ordering::Equal
}

fn compare_sort_values(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        _ => numeric_or_scalar_ordering(left, right)
            .unwrap_or_else(|| value_sort_key(left).cmp(&value_sort_key(right))),
    }
}

fn value_sort_key(value: &Value) -> (u8, String) {
    let rank = match value {
        Value::Null => 0,
        Value::Boolean(_) => 1,
        Value::Integer(_) | Value::Float(_) => 2,
        Value::String(_) => 3,
        Value::List(_) => 4,
        Value::Map(_) => 5,
        Value::Node(_) => 6,
        Value::Relationship(_) => 7,
    };
    (rank, format!("{value:?}"))
}

fn apply_limit(rows: &mut Vec<Record>, limit: Option<&Limit>, params: &Params) -> Result<()> {
    let Some(limit) = limit else {
        return Ok(());
    };
    let limit = resolve_limit(limit, params)?;
    rows.truncate(limit);
    Ok(())
}

fn resolve_limit(limit: &Limit, params: &Params) -> Result<usize> {
    match limit {
        Limit::Literal(value) => usize_limit(*value),
        Limit::Parameter(name) => {
            let value = params
                .get(name)
                .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`")))?;
            match value {
                Value::Integer(value) => usize_limit(*value),
                _ => Err(Error::Validation(format!(
                    "LIMIT parameter `{name}` must be a non-negative integer"
                ))),
            }
        }
    }
}

fn usize_limit(value: i64) -> Result<usize> {
    usize::try_from(value).map_err(|_| {
        Error::Validation("LIMIT must be a non-negative integer".to_string())
    })
}
```

- [ ] **Step 5: Run executor tests**

Run: `cargo test cypher::executor`

Expected: PASS.

- [ ] **Step 6: Run full checks**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add src/cypher/executor.rs
git commit -m "feat: execute ORDER BY and LIMIT"
```

## Task 4: Public API Tests And Final Verification

**Files:**
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing public API tests**

Add these tests to `tests/query_api.rs`:

```rust
#[test]
fn query_orders_results_by_property() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_orders_and_limits_results() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC LIMIT 2",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn query_limits_with_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("limit".to_string(), Value::Integer(1))]);

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT $limit", params)
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Alice".to_string())]
    );
}

#[test]
fn query_rejects_order_by_item_not_returned() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name ORDER BY n.age", Params::new())
        .expect_err("ORDER BY item not returned");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}
```

Update the `Fixture` JSON in `tests/query_api.rs` so Person nodes include ages:

```json
{"id":"alice","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}
{"id":"bob","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}
{"id":"carol","labels":["Person"],"properties":{"name":"Carol","age":41}}
```

Remove `ORDER BY` and `LIMIT` from `query_rejects_unsupported_read_features` because they are now supported.

- [ ] **Step 2: Run public API tests to verify behavior**

Run: `cargo test --test query_api`

Expected: PASS if Tasks 1-3 are complete.

- [ ] **Step 3: Run final verification**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add tests/query_api.rs
git commit -m "test: cover ORDER BY and LIMIT public API"
```

## Self-Review

Spec coverage:

- Optional `ORDER BY` and `LIMIT` after `RETURN`: Task 1.
- `ASC`, `DESC`, and default ascending: Tasks 1 and 3.
- Multiple ordering keys: Tasks 1 and 3.
- Literal and parameter limits: Tasks 1 and 3.
- Planner validation for bound and returned ordering items: Task 2.
- Negative literal limit validation: Task 2.
- Invalid limit parameter validation: Task 3.
- Public API behavior: Task 4.
- Final `cargo fmt --check`, `cargo test`, and clippy: Task 4.

Red-flag scan:

- No red-flag markers are intentionally present.
- Every task includes concrete tests, implementation shape, exact commands, and expected outcomes.

Type consistency:

- `OrderItem`, `OrderDirection`, and `Limit` are defined in `ast.rs` and used consistently by parser, planner, and executor.
- `Plan` carries `order_by: Vec<OrderItem>` and `limit: Option<Limit>`.
- Public API remains unchanged: `Graph::query(&self, query: &str, params: Params)`.
