---
name: neo4j-code
description: Navigate and analyze the vendored Neo4j source code as an implementation and compatibility reference for littlegraph. Use when implementing, debugging, reviewing, or documenting Neo4j record storage, Bolt and PackStream, Cypher behavior, transactions, values, kernel APIs, file formats, error semantics, or interoperability tests, and when a littlegraph decision must be verified against Neo4j behavior.
---

# Neo4j Code

Use `vendors/neo4j` as the compatibility oracle for littlegraph. The vendored
tree currently identifies itself as Neo4j `2026.06.0`; verify this from its
root `pom.xml` or Git metadata when version-sensitive behavior matters.

## Workflow

1. Start from the littlegraph behavior or symbol being implemented. Identify
   the protocol message, record type, query construct, transaction operation,
   value, or error whose semantics need confirmation.
2. Search `vendors/neo4j` with `rg`. Exclude generated Maven output with
   `-g '!**/target/**'`. Search class names, method names, constants, message
   signatures, error codes, and distinctive test assertions rather than broad
   concepts alone.
3. Read both production code and the nearest tests. Treat tests as the clearest
   statement of boundary behavior, invalid input handling, byte layout, state
   transitions, and compatibility expectations.
4. Follow interfaces and callers across modules until the behavior is clear.
   Do not infer wire or storage semantics from one isolated class.
5. Reimplement the observed behavior in Rust using littlegraph's existing
   architecture and types. Record any deliberate compatibility difference in
   English documentation or code comments where it affects users or future
   maintenance.
6. Add focused littlegraph tests derived from the behavior and boundary cases,
   then run the narrowest relevant Rust tests before broader workspace checks.

Useful searches:

```bash
rg -n -g '!**/target/**' 'ClassName|SIGNATURE|error code' vendors/neo4j
rg -n -g '!**/target/**' 'expected behavior' vendors/neo4j/community/*/src/test
find vendors/neo4j/community/<module>/src -type f | sort
```

## Source Map

Route investigation to these locations first:

- Bolt negotiation, protocol versions, FSM, transport, and runtime:
  `vendors/neo4j/community/bolt/src/main/java/org/neo4j/bolt`
- PackStream codecs, markers, structures, limits, and transport framing:
  `vendors/neo4j/community/bolt/src/main/java/org/neo4j/packstream`
- Bolt request and response model classes:
  `vendors/neo4j/community/bolt-messages`
- Bolt interoperability and malformed-input tests:
  `vendors/neo4j/community/community-it/bolt-it`
- Record formats, stores, cursors, commands, and record-storage transactions:
  `vendors/neo4j/community/record-storage-engine`
- Storage abstractions shared across engines:
  `vendors/neo4j/community/storage-engine-util` and
  `vendors/neo4j/community/kernel-api`
- Page cache, channels, filesystem access, and layouts:
  `vendors/neo4j/community/io` and `vendors/neo4j/community/layout`
- IDs, freelists, and high-ID behavior:
  `vendors/neo4j/community/id-generator`
- Kernel transaction coordination, locks, recovery, and database lifecycle:
  `vendors/neo4j/community/kernel`
- Cypher parser, planner, runtime, expressions, and conformance tests:
  `vendors/neo4j/community/cypher`
- Scalar, temporal, spatial, storable, and virtual graph values:
  `vendors/neo4j/community/values`
- Schema and token behavior:
  `vendors/neo4j/community/schema` and
  `vendors/neo4j/community/token-api`
- End-to-end community integration tests:
  `vendors/neo4j/community/community-it`

Within a Maven module, inspect both `src/main` and `src/test`. Also check
`src/testFixtures` when present because Neo4j keeps reusable compatibility
fixtures and builders there.

## Investigation Rules

- Prefer the version-specific implementation for versioned formats and
  protocols. For Bolt 5.4, begin under `protocol/v54`, then follow shared code
  under `protocol/common`, `fsm`, and `packstream`.
- Distinguish public behavior from incidental Java architecture. Port byte
  layouts, state transitions, validation, and observable errors; do not mirror
  class hierarchies without a littlegraph-specific reason.
- Confirm numeric constants from their declarations and tests. For storage
  formats, trace bit packing, reserved values, endianness, null sentinels,
  record-size assumptions, and multi-record chains explicitly.
- Confirm lifecycle behavior on both success and failure paths, especially
  transaction rollback, cursor closure, lock release, disconnect, recovery,
  and partial I/O.
- Cite the relevant vendored source paths and symbols when reporting findings.
  State uncertainty when Enterprise-only behavior is absent from this
  Community Edition source tree.
- Keep `vendors/neo4j` unchanged unless the user explicitly requests vendor
  maintenance. Avoid running a full Neo4j Maven build by default; use source
  inspection and targeted module tests when execution is necessary.

## Licensing Boundary

Neo4j Community Edition in `vendors/neo4j` is GPLv3. Use it to understand and
test externally observable behavior, but do not copy or mechanically translate
its source into littlegraph. Write an independent Rust implementation in the
style of this repository. Small protocol constants, signatures, byte fixtures,
and facts required for compatibility may be reproduced when appropriate;
avoid copying expressive implementation code or comments.
