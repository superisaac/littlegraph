# Record-Level MVCC Conflict Design

This document defines the next step beyond the current in-process MVCC
implementation. It is intentionally a design gate: no stale transaction may
be allowed to commit until every physical dependency has a validated read or
write set.

## Current Model

Writable sessions share one coordinator per canonical database path. A
transaction clones a committed graph view and records a snapshot version. A
write transaction whose snapshot is older than the coordinator version returns
`TransactionErrorKind::Conflict`. This database-wide first-committer-wins rule
is conservative and safe for Neo4j record storage.

## Target Model

Two stale write transactions may commit only when their physical dependencies
do not overlap. Rebase must happen while holding the coordinator commit lock,
before the durable journal is published. A conflict is reported when any
dependency cannot be validated against the current store image.

## Dependency Classes

### Fixed record images

Node, relationship, property, token, and relationship-group overwrites can use
`(store, record_id, before_image, after_image)` entries. The current file bytes
must still match `before_image` at rebase time. If they match, the after image is
safe to journal; if they differ, return `Conflict`.

### Dynamic chains

Dynamic string, array, and node-label chains require a set of every chain record
and every link-bearing owner record. A chain resize is valid only when all
before images and the owner reference still match. Allocation and reclamation
must be treated as a single dependency, not as independent record writes.

### ID generators

High-water allocation, reuse, and free operations currently share root pages and
headers. The first implementation must keep these operations database-level
conflicts. Fine-grained merging requires an ID-generator transaction update
protocol that validates range pages, `numUnusedIds`, generation bits, and
high-ID monotonicity together.

### Counts and degree trees

Counts updates may touch a shared root or leaf page. Leaf-level merging is only
valid when the root, leaf ordering, and logical `last_id` are unchanged. Until
that validation exists, any counts or degree delta makes the transaction
database-conflicting.

### Tokens and schema

Token allocation changes both token records and dynamic name chains. Schema
indexes and constraints are currently unsupported and remain outside this
protocol.

## Implementation Order

1. Add immutable before-image entries to the transaction workspace without
   changing commit behavior.
2. Capture and validate fixed node/relationship/property record dependencies.
3. Keep dynamic chains, IDs, counts, degrees, and token allocation on the
   conservative database-conflict path.
4. Rebase validated fixed-record patches onto the current storage snapshot and
   refresh the session after commit.
5. Add crash-injection tests for rebased journals and conflict tests for every
   dependency class.
6. Only then evaluate leaf-level counts and ID-generator merging.

The durable journal format remains unchanged. Any validation failure before
journal publication must leave both the store and the transaction reusable for
a complete retry.
