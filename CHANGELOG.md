# Changelog

All notable changes to littlegraph are documented in this file.

The project follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.1] - 2026-08-27

### Changed

- Replaced the Git-based Cypher parser dependency with `cypher-rs-zk` 1.1.0
  from crates.io.

### Packaging

- Prepared all six workspace crates for their initial crates.io publication.
- Added the MIT license, package metadata, versioned workspace dependencies,
  and a reproducible publication order.

## [0.2.0] - 2026-08-27

### Added

- Offline read-only and writable access to Neo4j `standard-1.1` and
  `aligned-1.1` record stores.
- An embedded Rust API with explicit transactions, savepoints, cancellation,
  timeouts, retries, and bounded transaction workspaces.
- A command-line REPL, atomic Cypher script loader, and multi-protocol server.
- Bolt 5.4, Neo4j Query API v2, and Streamable HTTP MCP endpoints with optional
  authentication and TLS.
- Python 3.10+ bindings with typed graph values and bounded parameter/result
  conversion.
- Common openCypher reads and restricted offline `CREATE`, `MERGE`, `SET`,
  `REMOVE`, and `DELETE` operations.

### Safety

- Writable access requires exclusive offline ownership of the database
  directory. Back up a database before opening it in writable mode.

[0.2.1]: https://github.com/superisaac/littlegraph/releases/tag/0.2.1
[0.2.0]: https://github.com/superisaac/littlegraph/releases/tag/0.2.0
