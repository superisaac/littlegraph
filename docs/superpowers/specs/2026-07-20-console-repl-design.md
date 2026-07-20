# Console REPL Design

## Goal

Add a sqlite-like command-line console for littlegraph. The console loads graph data from node and relationship JSONL files, accepts openCypher read queries interactively, and renders query results in a readable table.

## User Interface

The binary is invoked as:

```bash
littlegraph <graph-dir>
```

The graph directory must contain fixed files named `nodes.jsonl` and `relationships.jsonl`. After loading the graph, it opens a readline REPL with `littlegraph> ` as the primary prompt and `        -> ` as the continuation prompt. A query is executed when the accumulated input ends with `;`. The trailing semicolon is removed before calling the existing query API. Empty input is ignored.

The console supports:

- Readline editing and command history through the `rustyline` crate.
- `.quit` and `.exit` commands.
- `Ctrl-D` to exit.
- Multi-line Cypher input before the terminating semicolon.

## Output

Query results are printed as an ASCII table with column headers, a separator row, and one row per record. Values use a compact Cypher-like display:

- `null`, `true`, `false`, integers, and floats as scalar text.
- Strings with JSON-style escaping.
- Lists and maps recursively.
- Nodes as `(:Label {key: value})` with an `id` field included.
- Relationships as `[:TYPE {id: "...", start: "...", end: "...", ...}]`.

After each successful query, the console prints `(N rows)`.

## Error Handling

Graph load errors are printed to stderr and exit with a non-zero status. Query parse, validation, and execution errors are printed to stderr, then the REPL continues and clears the current input buffer.

## Architecture

Add a binary entry point in `src/main.rs` and keep console-specific formatting logic in a small `src/console.rs` module. `src/main.rs` handles argument parsing and process exit. `src/console.rs` owns the REPL loop, statement accumulation, result formatting, and value formatting. The existing public `Graph::load` and `Graph::query` APIs remain unchanged.

## Testing

Unit tests cover graph directory argument parsing, statement completeness, result table formatting, and value formatting. Existing query API tests continue to cover openCypher execution behavior. The final verification is `cargo test` and `cargo build`.
