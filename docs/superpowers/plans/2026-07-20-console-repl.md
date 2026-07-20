# Console REPL Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an interactive sqlite-like console for loading JSONL graph data and running openCypher read queries.

**Architecture:** Add a binary entry point in `src/main.rs` and a focused `src/console.rs` module. The console module provides testable helpers for statement accumulation and output formatting, plus a readline REPL using `rustyline`.

**Tech Stack:** Rust 2021, existing littlegraph API, `rustyline` for readline support, standard `cargo test`/`cargo build` verification.

---

### Task 1: Console Formatting Helpers

**Files:**
- Create: `src/console.rs`
- Modify: `src/lib.rs`
- Test: `src/console.rs`

- [ ] Write failing tests for complete semicolon-terminated statements, table rendering, and value rendering.
- [ ] Run `cargo test console --lib` and confirm the new tests fail because `console` does not exist.
- [ ] Implement `is_complete_statement`, `strip_statement_terminator`, `format_query_result`, and `format_value`.
- [ ] Export `console` from `src/lib.rs` as `pub mod console;`.
- [ ] Run `cargo test console --lib` and confirm the tests pass.

### Task 2: Readline REPL

**Files:**
- Modify: `Cargo.toml`
- Modify: `src/console.rs`

- [ ] Add `rustyline = "14.0"` to dependencies.
- [ ] Add `run_repl(graph: &Graph) -> Result<()>` using `DefaultEditor`.
- [ ] Accumulate multi-line input until `is_complete_statement` returns true.
- [ ] Execute `graph.query(statement, Params::new())`, print formatted results on success, print errors to stderr and continue on failure.
- [ ] Support `.quit`, `.exit`, and `Ctrl-D`.
- [ ] Run `cargo test console --lib`.

### Task 3: Binary Entry Point

**Files:**
- Create: `src/main.rs`

- [ ] Parse exactly one positional argument: a graph directory containing `nodes.jsonl` and `relationships.jsonl`.
- [ ] Print `usage: littlegraph <graph-dir>` and exit non-zero for invalid arguments.
- [ ] Load `Graph::load(graph_dir.join("nodes.jsonl"), graph_dir.join("relationships.jsonl"))`.
- [ ] Call `littlegraph::console::run_repl(&graph)`.
- [ ] Run `cargo build`.

### Task 4: Full Verification

**Files:**
- No source changes expected.

- [ ] Run `cargo fmt`.
- [ ] Run `cargo test`.
- [ ] Run `cargo build`.
- [ ] Inspect `git diff` to confirm the changes are limited to console functionality and docs.
