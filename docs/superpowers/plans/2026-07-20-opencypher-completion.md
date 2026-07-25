# openCypher Completion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Expand littlegraph from a small read-only openCypher subset toward broader openCypher compatibility in dependency order.

**Architecture:** Implement language features in phases that preserve the existing query pipeline where possible. Start by generalizing the query pipeline from one pattern to multiple row-transforming clauses, then add richer projection, expressions, aggregation, query composition, paths, and finally writes.

**Tech Stack:** Rust 2021, pest grammar, existing parser/planner/executor modules, integration tests in `tests/query_api.rs`.

---

### Task 1: Multiple MATCH Clauses

**Files:**
- Modify: `src/cypher/cypher.pest`
- Modify: `src/cypher/ast.rs`
- Modify: `src/cypher/parser.rs`
- Modify: `src/cypher/planner.rs`
- Modify: `src/cypher/executor.rs`
- Test: `tests/query_api.rs`

- [x] Write a failing integration test for `MATCH ... MATCH ... RETURN ...`.
- [x] Run the focused test and confirm it fails to parse.
- [x] Add `MatchClause` to the AST and parse one or more match clauses, preserving existing fields for the first clause.
- [x] Extend planning to validate variables across all match clauses.
- [x] Refactor execution to apply each match clause as a row expansion.
- [x] Run the focused test and existing query tests.

### Task 2: Full WITH Projection

- [x] Add tests for `WITH n AS user`, `WITH n.name AS name`, and `WITH count(*) AS total`.
- [x] Replace the `WITH *` special case with row projection clauses.
- [x] Enforce variable scope after `WITH`.
- [x] Run focused tests and full query tests.

### Task 3: Expression System

- [x] Add expression AST for arithmetic, list/map literals, dynamic property access, and searched `CASE`.
- [x] Add full boolean expressions as scalar expressions.
- [x] Reuse the expression evaluator in `WHERE`, `RETURN`, `WITH`, `ORDER BY`, property maps, `SKIP`, and `LIMIT`.
- [x] Run expression-focused integration tests.

### Task 4: Aggregates Beyond Count

- [x] Implement `sum`, `avg`, `min`, `max`, and `collect` for `RETURN` and `WITH`.
- [x] Add grouping tests for mixed aggregate/non-aggregate projections.
- [x] Run aggregate-focused tests.

### Task 5: UNWIND and UNION

- [x] Implement `UNWIND <expr> AS <var>` as a row-expanding clause after pre-WITH `MATCH`.
- [x] Implement `UNION` and `UNION ALL` with column compatibility checks.
- [x] Run query-composition tests for both `UNWIND` and `UNION`.

### Task 6: Paths

- [x] Add path bindings with `MATCH p = (...)`.
- [x] Add path values and `nodes(p)`, `relationships(p)`, `length(p)`.
- [x] Implement `shortestPath` and `allShortestPaths` for single variable-length relationship patterns.
- [x] Run path-focused tests for fixed-length path bindings, path functions, and shortest paths.

### Task 7: Writes

- [x] Extend storage with node mutation APIs.
- [x] Implement `CREATE` for a single node pattern with literal/parameter property values and optional `RETURN`.
- [x] Add `CREATE` node write/read-back integration test.
- [x] Implement `CREATE` for a single relationship between matched endpoint variables.
- [x] Add relationship `CREATE` write/read-back integration test.
- [x] Implement `SET` for matched node property assignments with literal/parameter values.
- [x] Add `SET` node property write/read-back integration test.
- [x] Implement `SET` for matched relationship property assignments with literal/parameter values.
- [x] Add `SET` relationship property write/read-back integration test.
- [x] Implement `DELETE` for matched relationships.
- [x] Add relationship `DELETE` read-back integration test.
- [x] Implement `DELETE` for matched nodes with no attached relationships.
- [x] Add isolated node `DELETE` read-back integration test.
- [x] Implement `DETACH DELETE` for matched nodes and their attached relationships.
- [x] Add `DETACH DELETE` read-back integration test.
- [x] Extend storage with remove mutation APIs.
- [x] Implement `REMOVE` for matched node and relationship property removals.
- [x] Add node and relationship `REMOVE` read-back integration tests.
- [x] Implement `MERGE` for single node patterns with literal/parameter properties.
- [x] Add `MERGE` existing/create read-back integration test.

### Task 8: Compatibility Harness

- [x] Add a small runner for selected openCypher TCK scenarios.
- [x] Track unsupported scenarios explicitly and grow the enabled set per feature.
