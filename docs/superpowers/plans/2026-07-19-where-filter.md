# WHERE Filter Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add optional `WHERE` filtering to the existing read-only `MATCH ... RETURN` Cypher query path.

**Architecture:** Extend the existing parser-owned AST with `Predicate`, `Operand`, and `ComparisonOperator`, then parse an optional `WHERE` between `MATCH` and `RETURN`. The planner validates predicate variable references and carries the predicate in `Plan`; the executor filters matched rows before projection. The public API stays unchanged: users still call `Graph::query(query, params)`.

**Tech Stack:** Rust 2021, existing `pest` grammar/parser, existing in-memory `Storage`, existing `Graph::query`, `cargo test`, `cargo clippy`.

---

## File Structure

- Modify `src/cypher/ast.rs`: add `Query::predicate`, `Predicate`, `Operand`, and `ComparisonOperator`.
- Modify `src/cypher/cypher.pest`: add optional `WHERE` grammar and predicate precedence rules.
- Modify `src/cypher/parser.rs`: build predicate AST and reject unsupported bare operands.
- Modify `src/cypher/planner.rs`: carry predicate in `Plan` and validate predicate variables.
- Modify `src/cypher/executor.rs`: evaluate predicates against matched rows before projection.
- Modify `tests/query_api.rs`: add public API tests for supported and unsupported `WHERE`.

## Task 1: AST And Parser For WHERE

**Files:**
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add these tests to the existing `#[cfg(test)] mod tests` in `src/cypher/parser.rs`:

```rust
#[test]
fn parses_where_property_equality_with_parameter() {
    let query = parse_query("MATCH (n:Person) WHERE n.name = $name RETURN n.name")
        .expect("parse query");

    assert!(matches!(
        query.predicate,
        Some(crate::cypher::ast::Predicate::Comparison { .. })
    ));
}

#[test]
fn parses_where_boolean_precedence_and_grouping() {
    let query = parse_query(
        "MATCH (n) WHERE NOT (n.deleted IS NOT NULL) OR n.age >= 18 AND n.active = true RETURN n",
    )
    .expect("parse query");

    assert!(matches!(
        query.predicate,
        Some(crate::cypher::ast::Predicate::Or(_, _))
    ));
}

#[test]
fn parses_where_null_checks() {
    let is_null = parse_query("MATCH (n) WHERE n.deleted IS NULL RETURN n").expect("parse query");
    assert!(matches!(
        is_null.predicate,
        Some(crate::cypher::ast::Predicate::IsNull(_))
    ));

    let is_not_null =
        parse_query("MATCH (n) WHERE n.deleted IS NOT NULL RETURN n").expect("parse query");
    assert!(matches!(
        is_not_null.predicate,
        Some(crate::cypher::ast::Predicate::IsNotNull(_))
    ));
}

#[test]
fn rejects_where_bare_operand() {
    let error = parse_query("MATCH (n) WHERE n.name RETURN n").expect_err("bare operand");

    assert!(matches!(
        error,
        Error::UnsupportedQueryFeature(message) if message.contains("bare")
    ));
}
```

- [ ] **Step 2: Run parser tests to verify failure**

Run: `cargo test cypher::parser`

Expected: FAIL because `Query::predicate`, `Predicate`, and `WHERE` grammar do not exist.

- [ ] **Step 3: Add predicate AST types**

Update `src/cypher/ast.rs` so `Query` includes `predicate`:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
}
```

Append these types to `src/cypher/ast.rs`:

```rust
#[derive(Clone, Debug, PartialEq)]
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

#[derive(Clone, Debug, PartialEq)]
pub enum Operand {
    Literal(Value),
    Parameter(String),
    Property { variable: String, key: String },
    Variable(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ComparisonOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanOrEqual,
    GreaterThan,
    GreaterThanOrEqual,
}
```

- [ ] **Step 4: Extend pest grammar**

Update `src/cypher/cypher.pest`:

```pest
query = { SOI ~ match_clause ~ where_clause? ~ return_clause ~ EOI }
where_clause = { kw_where ~ predicate }

predicate = { or_predicate }
or_predicate = { and_predicate ~ (kw_or ~ and_predicate)* }
and_predicate = { not_predicate ~ (kw_and ~ not_predicate)* }
not_predicate = { kw_not ~ not_predicate | comparison_predicate }
comparison_predicate = { null_predicate | comparison | grouped_predicate }
grouped_predicate = { "(" ~ predicate ~ ")" }
null_predicate = { operand ~ kw_is ~ kw_not? ~ kw_null }
comparison = { operand ~ comparison_operator ~ operand }
comparison_operator = { "<=" | ">=" | "<>" | "!=" | "=" | "<" | ">" }
operand = { property_operand | parameter | literal | variable_operand }
property_operand = { identifier ~ "." ~ identifier }
variable_operand = { identifier }

kw_where = @{ ^"where" ~ !identifier_continue }
kw_and = @{ ^"and" ~ !identifier_continue }
kw_or = @{ ^"or" ~ !identifier_continue }
kw_not = @{ ^"not" ~ !identifier_continue }
kw_is = @{ ^"is" ~ !identifier_continue }
```

Keep the existing `expression`, `literal`, `return_item`, and keyword rules. Do not remove existing parser tests.

- [ ] **Step 5: Build predicate AST in parser**

In `src/cypher/parser.rs`, import the new AST types:

```rust
use crate::cypher::ast::{
    ComparisonOperator, Direction, Expression, NodePattern, Operand, Pattern, PatternChain,
    Predicate, PropertyPredicate, Query, RelationshipPattern, ReturnItem,
};
```

Update `build_query` to read `where_clause`:

```rust
let mut predicate = None;
```

Handle `Rule::where_clause`:

```rust
Rule::where_clause => {
    let predicate_pair = pair
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::predicate)
        .ok_or_else(|| Error::Parse("WHERE clause is missing a predicate".to_string()))?;
    predicate = Some(build_predicate(predicate_pair)?);
}
```

Return:

```rust
Ok(Query {
    pattern: pattern.ok_or_else(|| Error::Parse("query is missing MATCH".to_string()))?,
    predicate,
    returns,
})
```

Add these parser helpers:

```rust
fn build_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("predicate is empty".to_string()))?;
    build_or_predicate(inner)
}

fn build_or_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair.into_inner().map(build_and_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("OR predicate is empty".to_string()))??;
    for next in predicates {
        predicate = Predicate::Or(Box::new(predicate), Box::new(next?));
    }
    Ok(predicate)
}

fn build_and_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair.into_inner().map(build_not_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("AND predicate is empty".to_string()))??;
    for next in predicates {
        predicate = Predicate::And(Box::new(predicate), Box::new(next?));
    }
    Ok(predicate)
}

fn build_not_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut inner = pair.into_inner();
    let first = inner
        .next()
        .ok_or_else(|| Error::Parse("NOT predicate is empty".to_string()))?;
    match first.as_rule() {
        Rule::not_predicate => Ok(Predicate::Not(Box::new(build_not_predicate(first)?))),
        Rule::comparison_predicate => build_comparison_predicate(first),
        rule => Err(Error::Parse(format!("unexpected NOT predicate rule: {rule:?}"))),
    }
}

fn build_comparison_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("comparison predicate is empty".to_string()))?;
    match inner.as_rule() {
        Rule::grouped_predicate => {
            let predicate = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("grouped predicate is empty".to_string()))?;
            build_predicate(predicate)
        }
        Rule::null_predicate => build_null_predicate(inner),
        Rule::comparison => build_comparison(inner),
        rule => Err(Error::Parse(format!("unexpected predicate rule: {rule:?}"))),
    }
}

fn build_null_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut operand = None;
    let mut negated = false;
    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::operand => operand = Some(build_operand(inner)?),
            Rule::kw_not => negated = true,
            _ => {}
        }
    }
    let operand = operand.ok_or_else(|| Error::Parse("null predicate is missing operand".to_string()))?;
    Ok(if negated {
        Predicate::IsNotNull(operand)
    } else {
        Predicate::IsNull(operand)
    })
}

fn build_comparison(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut inner = pair.into_inner();
    let left = build_operand(
        inner
            .next()
            .ok_or_else(|| Error::Parse("comparison is missing left operand".to_string()))?,
    )?;
    let operator = build_comparison_operator(
        inner
            .next()
            .ok_or_else(|| Error::Parse("comparison is missing operator".to_string()))?,
    )?;
    let right = build_operand(
        inner
            .next()
            .ok_or_else(|| Error::Parse("comparison is missing right operand".to_string()))?,
    )?;
    Ok(Predicate::Comparison { left, operator, right })
}

fn build_comparison_operator(pair: Pair<'_, Rule>) -> Result<ComparisonOperator> {
    match pair.as_str() {
        "=" => Ok(ComparisonOperator::Equal),
        "<>" | "!=" => Ok(ComparisonOperator::NotEqual),
        "<" => Ok(ComparisonOperator::LessThan),
        "<=" => Ok(ComparisonOperator::LessThanOrEqual),
        ">" => Ok(ComparisonOperator::GreaterThan),
        ">=" => Ok(ComparisonOperator::GreaterThanOrEqual),
        other => Err(Error::Parse(format!("unknown comparison operator `{other}`"))),
    }
}

fn build_operand(pair: Pair<'_, Rule>) -> Result<Operand> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("operand is empty".to_string()))?;
    match inner.as_rule() {
        Rule::property_operand => {
            let mut parts = inner.into_inner();
            let variable = parts
                .next()
                .ok_or_else(|| Error::Parse("property operand is missing variable".to_string()))?
                .as_str()
                .to_string();
            let key = parts
                .next()
                .ok_or_else(|| Error::Parse("property operand is missing key".to_string()))?
                .as_str()
                .to_string();
            Ok(Operand::Property { variable, key })
        }
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("parameter is missing a name".to_string()))?;
            Ok(Operand::Parameter(parameter.as_str().to_string()))
        }
        Rule::literal => Ok(Operand::Literal(build_literal(inner)?)),
        Rule::variable_operand => Ok(Operand::Variable(inner.as_str().to_string())),
        rule => Err(Error::Parse(format!("unexpected operand rule: {rule:?}"))),
    }
}
```

If the grammar accidentally accepts a bare operand as a predicate, convert that in `build_comparison_predicate` into:

```rust
Err(Error::UnsupportedQueryFeature("bare WHERE operands are not supported".to_string()))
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

Expected: all PASS.

- [ ] **Step 8: Commit**

```bash
git add src/cypher/ast.rs src/cypher/cypher.pest src/cypher/parser.rs
git commit -m "feat: parse WHERE predicates"
```

## Task 2: Planner Validation For WHERE

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add these tests to `src/cypher/planner.rs`:

```rust
#[test]
fn accepts_where_variables_bound_by_pattern() {
    let query = parse_query("MATCH (n)-[r]->(m) WHERE n.age >= 18 AND r.since IS NOT NULL RETURN m")
        .expect("parse query");

    let plan = plan(query).expect("plan query");

    assert!(plan.predicate.is_some());
}

#[test]
fn rejects_where_property_variable_not_bound_by_pattern() {
    let query = parse_query("MATCH (n) WHERE missing.name = 'Alice' RETURN n")
        .expect("parse query");

    let error = plan(query).expect_err("unbound WHERE variable");

    assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
}

#[test]
fn rejects_where_entity_variable_not_bound_by_pattern() {
    let query = parse_query("MATCH (n) WHERE missing IS NULL RETURN n").expect("parse query");

    let error = plan(query).expect_err("unbound WHERE variable");

    assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
}
```

- [ ] **Step 2: Run planner tests to verify failure**

Run: `cargo test cypher::planner`

Expected: FAIL because `Plan::predicate` and predicate validation are not implemented.

- [ ] **Step 3: Carry predicate through Plan**

Update `Plan`:

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub pattern: Pattern,
    pub predicate: Option<Predicate>,
    pub returns: Vec<ReturnItem>,
    pub bound_variables: Vec<String>,
}
```

Update imports:

```rust
use crate::cypher::ast::{
    Operand, Pattern, Predicate, Query, ReturnItem,
};
```

Update `plan` return:

```rust
validate_predicate_variables(query.predicate.as_ref(), &bound_variables)?;

Ok(Plan {
    pattern: query.pattern,
    predicate: query.predicate,
    returns: query.returns,
    bound_variables,
})
```

- [ ] **Step 4: Implement predicate variable validation**

Add to `src/cypher/planner.rs`:

```rust
fn validate_predicate_variables(predicate: Option<&Predicate>, bound_variables: &[String]) -> Result<()> {
    if let Some(predicate) = predicate {
        validate_predicate(predicate, bound_variables)?;
    }
    Ok(())
}

fn validate_predicate(predicate: &Predicate, bound_variables: &[String]) -> Result<()> {
    match predicate {
        Predicate::Comparison { left, right, .. } => {
            validate_operand(left, bound_variables)?;
            validate_operand(right, bound_variables)
        }
        Predicate::And(left, right) | Predicate::Or(left, right) => {
            validate_predicate(left, bound_variables)?;
            validate_predicate(right, bound_variables)
        }
        Predicate::Not(inner) => validate_predicate(inner, bound_variables),
        Predicate::IsNull(operand) | Predicate::IsNotNull(operand) => {
            validate_operand(operand, bound_variables)
        }
    }
}

fn validate_operand(operand: &Operand, bound_variables: &[String]) -> Result<()> {
    let variable = match operand {
        Operand::Property { variable, .. } | Operand::Variable(variable) => Some(variable),
        Operand::Literal(_) | Operand::Parameter(_) => None,
    };
    if let Some(variable) = variable {
        if !bound_variables.iter().any(|bound| bound == variable) {
            return Err(Error::Validation(format!(
                "WHERE variable `{variable}` is not bound by the MATCH pattern"
            )));
        }
    }
    Ok(())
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

Expected: all PASS.

- [ ] **Step 7: Commit**

```bash
git add src/cypher/planner.rs
git commit -m "feat: validate WHERE bindings"
```

## Task 3: Executor WHERE Evaluation

**Files:**
- Modify: `src/cypher/executor.rs`

- [ ] **Step 1: Write failing executor tests**

Add these tests to `src/cypher/executor.rs`:

```rust
#[test]
fn where_filters_by_property_equality_with_parameter() {
    let plan = plan(
        parse_query("MATCH (n:Person) WHERE n.name = $name RETURN n.name")
            .expect("parse query"),
    )
    .expect("plan query");
    let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

    let result = execute(&storage(), plan, &params).expect("execute query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::String("Alice".to_string())]);
}

#[test]
fn where_filters_by_numeric_comparison_and_boolean_logic() {
    let plan = plan(
        parse_query("MATCH (n:Person) WHERE n.age >= 18 AND n.active = true RETURN n.name")
            .expect("parse query"),
    )
    .expect("plan query");

    let result = execute(&storage(), plan, &Params::new()).expect("execute query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::String("Alice".to_string())]);
}

#[test]
fn where_filters_with_not_or_and_null_checks() {
    let plan = plan(
        parse_query("MATCH (n:Person) WHERE NOT n.deleted IS NOT NULL OR n.name = 'Bob' RETURN n.name")
            .expect("parse query"),
    )
    .expect("plan query");

    let result = execute(&storage(), plan, &Params::new()).expect("execute query");

    assert_eq!(result.rows.len(), 2);
}

#[test]
fn where_missing_property_is_null() {
    let plan = plan(
        parse_query("MATCH (n:Person) WHERE n.deleted IS NULL RETURN n.name").expect("parse query"),
    )
    .expect("plan query");

    let result = execute(&storage(), plan, &Params::new()).expect("execute query");

    assert_eq!(result.rows.len(), 2);
}

#[test]
fn where_missing_parameter_is_validation_error() {
    let plan = plan(
        parse_query("MATCH (n:Person) WHERE n.name = $name RETURN n.name").expect("parse query"),
    )
    .expect("plan query");

    let error = execute(&storage(), plan, &Params::new()).expect_err("missing parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("name")));
}
```

Update the executor test fixture in `storage()` so people have `age` and `active` properties:

```json
{"id":"1","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}
{"id":"2","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}
{"id":"3","labels":["Company"],"properties":{"name":"Acme"}}
```

- [ ] **Step 2: Run executor tests to verify failure**

Run: `cargo test cypher::executor`

Expected: FAIL because executor does not evaluate `Plan::predicate`.

- [ ] **Step 3: Apply predicate filtering before projection**

In `execute`, after all pattern chains have expanded and before computing `columns`, add:

```rust
if let Some(predicate) = &plan.predicate {
    rows = rows
        .into_iter()
        .filter_map(|row| match evaluate_predicate(storage, &row, predicate, params) {
            Ok(true) => Some(Ok(row)),
            Ok(false) => None,
            Err(error) => Some(Err(error)),
        })
        .collect::<Result<Vec<_>>>()?;
}
```

- [ ] **Step 4: Implement predicate and operand evaluation**

Add imports:

```rust
use std::cmp::Ordering;
use crate::cypher::ast::{ComparisonOperator, Operand, Predicate};
```

Add helpers in `src/cypher/executor.rs`:

```rust
fn evaluate_predicate(
    storage: &Storage,
    row: &Row,
    predicate: &Predicate,
    params: &Params,
) -> Result<bool> {
    match predicate {
        Predicate::Comparison { left, operator, right } => {
            let left = evaluate_operand(storage, row, left, params)?;
            let right = evaluate_operand(storage, row, right, params)?;
            Ok(compare_values(&left, *operator, &right))
        }
        Predicate::And(left, right) => Ok(
            evaluate_predicate(storage, row, left, params)?
                && evaluate_predicate(storage, row, right, params)?,
        ),
        Predicate::Or(left, right) => Ok(
            evaluate_predicate(storage, row, left, params)?
                || evaluate_predicate(storage, row, right, params)?,
        ),
        Predicate::Not(inner) => Ok(!evaluate_predicate(storage, row, inner, params)?),
        Predicate::IsNull(operand) => {
            Ok(evaluate_operand(storage, row, operand, params)? == Value::Null)
        }
        Predicate::IsNotNull(operand) => {
            Ok(evaluate_operand(storage, row, operand, params)? != Value::Null)
        }
    }
}

fn evaluate_operand(
    storage: &Storage,
    row: &Row,
    operand: &Operand,
    params: &Params,
) -> Result<Value> {
    match operand {
        Operand::Literal(value) => Ok(value.clone()),
        Operand::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
        Operand::Property { variable, key } => property_value(storage, row, variable, key),
        Operand::Variable(variable) => binding_value(storage, row, variable),
    }
}

fn property_value(storage: &Storage, row: &Row, variable: &str, key: &str) -> Result<Value> {
    match row.get(variable) {
        Some(Binding::Node(node_id)) => Ok(storage_node(storage, *node_id)?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
        Some(Binding::Relationship(relationship_id)) => Ok(storage_relationship(storage, *relationship_id)?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
        None => Err(Error::Validation(format!("variable `{variable}` is not bound"))),
    }
}

fn binding_value(storage: &Storage, row: &Row, variable: &str) -> Result<Value> {
    match row.get(variable) {
        Some(Binding::Node(node_id)) => {
            let node = storage_node(storage, *node_id)?;
            Ok(Value::Node(NodeValue::new(
                node.external_id.clone(),
                node.labels.clone(),
                node.properties.clone(),
            )))
        }
        Some(Binding::Relationship(relationship_id)) => {
            let relationship = storage_relationship(storage, *relationship_id)?;
            let start = storage_node(storage, relationship.start)?.external_id.clone();
            let end = storage_node(storage, relationship.end)?.external_id.clone();
            Ok(Value::Relationship(RelationshipValue::new(
                relationship.external_id.clone(),
                start,
                end,
                relationship.r#type.clone(),
                relationship.properties.clone(),
            )))
        }
        None => Err(Error::Validation(format!("variable `{variable}` is not bound"))),
    }
}

fn compare_values(left: &Value, operator: ComparisonOperator, right: &Value) -> bool {
    match operator {
        ComparisonOperator::Equal => left == right || numeric_ordering(left, right) == Some(Ordering::Equal),
        ComparisonOperator::NotEqual => left != right && numeric_ordering(left, right) != Some(Ordering::Equal),
        ComparisonOperator::LessThan => numeric_or_scalar_ordering(left, right) == Some(Ordering::Less),
        ComparisonOperator::LessThanOrEqual => matches!(
            numeric_or_scalar_ordering(left, right),
            Some(Ordering::Less | Ordering::Equal)
        ),
        ComparisonOperator::GreaterThan => numeric_or_scalar_ordering(left, right) == Some(Ordering::Greater),
        ComparisonOperator::GreaterThanOrEqual => matches!(
            numeric_or_scalar_ordering(left, right),
            Some(Ordering::Greater | Ordering::Equal)
        ),
    }
}

fn numeric_or_scalar_ordering(left: &Value, right: &Value) -> Option<Ordering> {
    numeric_ordering(left, right).or_else(|| match (left, right) {
        (Value::String(left), Value::String(right)) => Some(left.cmp(right)),
        (Value::Boolean(left), Value::Boolean(right)) => Some(left.cmp(right)),
        _ => None,
    })
}

fn numeric_ordering(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Integer(left), Value::Integer(right)) => Some(left.cmp(right)),
        (Value::Integer(left), Value::Float(right)) => (*left as f64).partial_cmp(right),
        (Value::Float(left), Value::Integer(right)) => left.partial_cmp(&(*right as f64)),
        (Value::Float(left), Value::Float(right)) => left.partial_cmp(right),
        _ => None,
    }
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

Expected: all PASS.

- [ ] **Step 7: Commit**

```bash
git add src/cypher/executor.rs
git commit -m "feat: evaluate WHERE predicates"
```

## Task 4: Public API WHERE Tests And Final Verification

**Files:**
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing public API tests**

Add these tests to `tests/query_api.rs`:

```rust
#[test]
fn query_filters_with_where_property_equality_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

    let result = fixture
        .graph()
        .query("MATCH (n:Person) WHERE n.name = $name RETURN n.name", params)
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::String("Alice".to_string())]);
}

#[test]
fn query_filters_with_where_numeric_and_boolean_predicates() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age >= 18 AND n.active = true RETURN n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::String("Alice".to_string())]);
}

#[test]
fn query_filters_relationships_with_where_null_check() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n)-[r]->(m) WHERE r.reviewed IS NULL RETURN m.name", Params::new())
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::String("Bob".to_string())]);
}

#[test]
fn query_rejects_unsupported_where_bare_operand() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n) WHERE n.name RETURN n", Params::new())
        .expect_err("bare WHERE operand");

    assert!(matches!(error, Error::Parse(_) | Error::UnsupportedQueryFeature(_)));
}
```

Update the `Fixture` JSON in `tests/query_api.rs` so Person nodes include `age` and `active`, and the relationship does not include `reviewed`:

```json
{"id":"1","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}
{"id":"2","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}
```

- [ ] **Step 2: Run public API tests to verify failure**

Run: `cargo test --test query_api`

Expected: FAIL until Tasks 1-3 are implemented; if Tasks 1-3 are complete, these tests should PASS.

- [ ] **Step 3: Run final verification**

Run:

```bash
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
```

Expected: all PASS.

- [ ] **Step 4: Commit**

```bash
git add tests/query_api.rs
git commit -m "test: cover WHERE public API"
```

## Self-Review

Spec coverage:

- Optional `WHERE` between `MATCH` and `RETURN`: Task 1.
- Predicate AST and operands: Task 1.
- Parser precedence for grouping, null checks, comparisons, NOT, AND, OR: Task 1.
- Planner variable validation: Task 2.
- `Plan::predicate`: Task 2.
- Executor row filtering: Task 3.
- Missing property as null: Task 3.
- Missing params as validation errors: Task 3.
- Public API behavior: Task 4.
- Final `cargo fmt --check`, `cargo test`, and clippy: Task 4.

Red-flag scan:

- No red-flag markers or unspecified implementation steps are present.
- Every task contains concrete tests, code shape, commands, and expected outcomes.

Type consistency:

- `Predicate`, `Operand`, and `ComparisonOperator` are introduced in `ast.rs` and used consistently by parser, planner, and executor.
- `Plan` carries `predicate: Option<Predicate>`.
- Public API remains unchanged: `Graph::query(&self, query: &str, params: Params)`.
