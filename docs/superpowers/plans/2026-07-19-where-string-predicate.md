# WHERE String Predicate Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `STARTS WITH`, `ENDS WITH`, and `CONTAINS` predicates to `WHERE`.

**Architecture:** Add a `Predicate::StringPredicate` variant with a `StringOperator`, parse string predicates at the same precedence as comparisons/null/IN, validate operand variables in planner, and evaluate only when both operands are strings. Public API signatures remain unchanged.

**Tech Stack:** Rust, pest grammar, existing `cypher::ast`, `cypher::parser`, `cypher::planner`, `cypher::executor`, `Value`, and `tests/query_api.rs`.

---

## File Structure

- Modify `src/cypher/ast.rs`: add `Predicate::StringPredicate` and `StringOperator`.
- Modify `src/cypher/cypher.pest`: add `string_predicate`, `string_operator`, and keywords.
- Modify `src/cypher/parser.rs`: parse string predicates and add parser tests.
- Modify `src/cypher/planner.rs`: validate string predicate operands and add planner tests.
- Modify `src/cypher/executor.rs`: evaluate string predicates and add executor tests.
- Modify `tests/query_api.rs`: add public API coverage.

## Task 1: AST And Parser

**Files:**
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/parser.rs`

- [ ] **Step 1: Write failing parser tests**

Add tests near existing `WHERE` parser tests in `src/cypher/parser.rs`:

```rust
#[test]
fn parses_where_string_predicates() {
    let starts = parse_query("MATCH (n) WHERE n.name STARTS WITH 'Al' RETURN n").expect("parse");
    let ends = parse_query("MATCH (n) WHERE n.name ENDS WITH $suffix RETURN n").expect("parse");
    let contains = parse_query("MATCH (n) WHERE n.name CONTAINS 'li' RETURN n").expect("parse");

    assert!(matches!(
        starts.predicate,
        Some(Predicate::StringPredicate {
            operator: StringOperator::StartsWith,
            ..
        })
    ));
    assert!(matches!(
        ends.predicate,
        Some(Predicate::StringPredicate {
            operator: StringOperator::EndsWith,
            right: Operand::Parameter(ref name),
            ..
        }) if name == "suffix"
    ));
    assert!(matches!(
        contains.predicate,
        Some(Predicate::StringPredicate {
            operator: StringOperator::Contains,
            ..
        })
    ));
}

#[test]
fn parses_where_string_predicate_keywords_case_insensitively_and_not_grouped() {
    let query =
        parse_query("MATCH (n) WHERE NOT (n.name sTaRtS wItH 'A') RETURN n").expect("parse");

    assert!(matches!(query.predicate, Some(Predicate::Not(_))));
}
```

- [ ] **Step 2: Run parser tests and confirm RED**

Run:

```bash
cargo test cypher::parser
```

Expected: FAIL because `StringOperator`, `Predicate::StringPredicate`, and grammar rules do not exist.

- [ ] **Step 3: Extend AST**

In `src/cypher/ast.rs`, add this `Predicate` variant after `In`:

```rust
StringPredicate {
    left: Operand,
    operator: StringOperator,
    right: Operand,
},
```

Add:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StringOperator {
    StartsWith,
    EndsWith,
    Contains,
}
```

- [ ] **Step 4: Extend grammar**

In `src/cypher/cypher.pest`, include `string_predicate` before `comparison`:

```pest
comparison_predicate = { null_predicate | in_predicate | string_predicate | comparison | grouped_predicate | bare_operand_predicate }
string_predicate = { operand ~ string_operator ~ operand }
string_operator = { kw_starts ~ kw_with | kw_ends ~ kw_with | kw_contains }
```

Add keyword rules:

```pest
kw_starts = @{ ^"starts" ~ !identifier_continue }
kw_ends = @{ ^"ends" ~ !identifier_continue }
kw_with = @{ ^"with" ~ !identifier_continue }
kw_contains = @{ ^"contains" ~ !identifier_continue }
```

- [ ] **Step 5: Parse string predicates**

Update parser imports to include `StringOperator`.

In `build_comparison_predicate`, add:

```rust
Rule::string_predicate => build_string_predicate(inner),
```

Add helpers:

```rust
fn build_string_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut operands = Vec::new();
    let mut operator = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::operand => operands.push(build_operand(inner)?),
            Rule::string_operator => operator = Some(build_string_operator(inner)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing string predicate: {rule:?}"
                )));
            }
        }
    }

    if operands.len() != 2 {
        return Err(Error::Parse("string predicate requires two operands".to_string()));
    }

    Ok(Predicate::StringPredicate {
        left: operands.remove(0),
        operator: operator
            .ok_or_else(|| Error::Parse("string predicate is missing operator".to_string()))?,
        right: operands.remove(0),
    })
}

fn build_string_operator(pair: Pair<'_, Rule>) -> Result<StringOperator> {
    let rules = pair
        .into_inner()
        .map(|pair| pair.as_rule())
        .collect::<Vec<_>>();

    match rules.as_slice() {
        [Rule::kw_starts, Rule::kw_with] => Ok(StringOperator::StartsWith),
        [Rule::kw_ends, Rule::kw_with] => Ok(StringOperator::EndsWith),
        [Rule::kw_contains] => Ok(StringOperator::Contains),
        _ => Err(Error::Parse("unknown string predicate operator".to_string())),
    }
}
```

- [ ] **Step 6: Run parser tests and confirm GREEN**

Run:

```bash
cargo test cypher::parser
```

Expected: PASS.

- [ ] **Step 7: Commit parser support**

Run:

```bash
git add src/cypher/ast.rs src/cypher/cypher.pest src/cypher/parser.rs src/cypher/planner.rs src/cypher/executor.rs
git commit -m "feat: parse WHERE string predicates"
```

If planner/executor exhaustive matches fail after adding the enum variant, add temporary unsupported branches that still validate parameter references. Replace them in Task 2 and Task 3.

## Task 2: Planner Validation

**Files:**
- Modify: `src/cypher/planner.rs`

- [ ] **Step 1: Write failing planner tests**

Add near existing `WHERE` planner tests:

```rust
#[test]
fn accepts_where_string_predicate_bound_operands() {
    let query =
        parse_query("MATCH (n:Person) WHERE n.name STARTS WITH $prefix RETURN n.name")
            .expect("parse query");

    let plan = plan(query).expect("plan query");

    assert!(matches!(plan.predicate, Some(Predicate::StringPredicate { .. })));
}

#[test]
fn rejects_where_string_predicate_unbound_variable() {
    let query =
        parse_query("MATCH (n:Person) WHERE missing.name CONTAINS 'A' RETURN n.name")
            .expect("parse query");

    let error = plan(query).expect_err("unbound string predicate variable");

    assert!(matches!(error, Error::Validation(message) if message.contains("missing")));
}
```

- [ ] **Step 2: Run planner tests and confirm RED**

Run:

```bash
cargo test cypher::planner
```

Expected: FAIL if a temporary unsupported planner branch exists.

- [ ] **Step 3: Validate string predicate operands**

In `validate_predicate`, add:

```rust
Predicate::StringPredicate { left, right, .. } => {
    validate_operand(left, bound_variables)?;
    validate_operand(right, bound_variables)
}
```

- [ ] **Step 4: Run planner tests and confirm GREEN**

Run:

```bash
cargo test cypher::planner
```

Expected: PASS.

- [ ] **Step 5: Commit planner validation**

Run:

```bash
git add src/cypher/planner.rs
git commit -m "feat: plan WHERE string predicates"
```

## Task 3: Executor And Public API

**Files:**
- Modify: `src/cypher/executor.rs`
- Modify: `tests/query_api.rs`

- [ ] **Step 1: Write failing executor tests**

Add near existing `WHERE` executor tests:

```rust
#[test]
fn where_string_predicates_filter_rows() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let starts = parse_and_plan("MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n.name");
    let ends = parse_and_plan("MATCH (n:Person) WHERE n.name ENDS WITH 'l' RETURN n.name");
    let contains =
        parse_and_plan("MATCH (n:Person) WHERE n.name CONTAINS 'o' RETURN n.name ORDER BY n.name");

    let starts = execute(&storage, starts, &Params::new()).expect("starts");
    let ends = execute(&storage, ends, &Params::new()).expect("ends");
    let contains = execute(&storage, contains, &Params::new()).expect("contains");

    assert_eq!(starts.rows[0].values, vec![Value::String("Alice".to_string())]);
    assert_eq!(ends.rows[0].values, vec![Value::String("Carol".to_string())]);
    assert_eq!(
        contains.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![Value::String("Bob".to_string()), Value::String("Carol".to_string())]
    );
}

#[test]
fn where_string_predicate_uses_parameter_and_not() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan(
        "MATCH (n:Person) WHERE NOT (n.name STARTS WITH $prefix) RETURN n.name ORDER BY n.name",
    );
    let params = Params::from([("prefix".to_string(), Value::String("A".to_string()))]);

    let result = execute(&storage, plan, &params).expect("execute query");

    assert_eq!(
        result.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![Value::String("Bob".to_string()), Value::String("Carol".to_string())]
    );
}

#[test]
fn where_string_predicate_non_string_operands_are_false() {
    let fixture = Fixture::new();
    let storage = fixture.storage();
    let plan = parse_and_plan("MATCH (n:Person) WHERE n.age CONTAINS '3' RETURN n.name");

    let result = execute(&storage, plan, &Params::new()).expect("execute query");

    assert!(result.rows.is_empty());
}
```

- [ ] **Step 2: Run executor tests and confirm RED**

Run:

```bash
cargo test cypher::executor
```

Expected: FAIL if executor still has a temporary unsupported branch.

- [ ] **Step 3: Evaluate string predicates**

Update `evaluate_predicate`:

```rust
Predicate::StringPredicate {
    left,
    operator,
    right,
} => {
    let left = evaluate_operand(storage, row, left, params)?;
    let right = evaluate_operand(storage, row, right, params)?;
    Ok(evaluate_string_predicate(&left, *operator, &right))
}
```

Add helper:

```rust
fn evaluate_string_predicate(left: &Value, operator: StringOperator, right: &Value) -> bool {
    let (Value::String(left), Value::String(right)) = (left, right) else {
        return false;
    };

    match operator {
        StringOperator::StartsWith => left.starts_with(right),
        StringOperator::EndsWith => left.ends_with(right),
        StringOperator::Contains => left.contains(right),
    }
}
```

- [ ] **Step 4: Run executor tests and confirm GREEN**

Run:

```bash
cargo test cypher::executor
```

Expected: PASS.

- [ ] **Step 5: Write public API tests**

Add near existing `WHERE` public API tests in `tests/query_api.rs`:

```rust
#[test]
fn query_filters_with_where_string_predicates() {
    let fixture = Fixture::new();

    let starts = fixture
        .graph()
        .query("MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n.name", Params::new())
        .expect("starts");
    let contains = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name CONTAINS 'o' RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("contains");

    assert_eq!(starts.rows[0].values, vec![Value::String("Alice".to_string())]);
    assert_eq!(
        contains.rows.iter().map(|row| row.values[0].clone()).collect::<Vec<_>>(),
        vec![Value::String("Bob".to_string()), Value::String("Carol".to_string())]
    );
}

#[test]
fn query_filters_with_where_string_predicate_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("suffix".to_string(), Value::String("l".to_string()))]);

    let result = fixture
        .graph()
        .query("MATCH (n:Person) WHERE n.name ENDS WITH $suffix RETURN n.name", params)
        .expect("query");

    assert_eq!(result.rows[0].values, vec![Value::String("Carol".to_string())]);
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
git commit -m "feat: execute WHERE string predicates"
```

## Self-Review Notes

- The plan covers every requirement in `docs/superpowers/specs/2026-07-19-where-string-predicate-design.md`.
- String predicate support stays scoped to `WHERE`.
- Non-string operands return false, matching the design.
- No task touches `vendors/neo4j`.
- Each implementation task has RED/GREEN verification and a focused commit.
