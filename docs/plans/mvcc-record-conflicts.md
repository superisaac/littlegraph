# Record-Level MVCC Conflict Design

This document defines the next step beyond the current in-process MVCC
implementation. It is intentionally a design gate: no stale transaction may
be allowed to commit until every physical dependency has a validated read or
write set.

## Current Model

Writable sessions share one coordinator per canonical database path. A
transaction clones a committed graph view and records a snapshot version.
Stale transactions containing independently validated record patches may commit
when every current record still matches its immutable before image. The
validated patches are journaled while holding the coordinator commit lock, and
the rebased session reloads the complete committed graph view. In-place dynamic
string and array chains are eligible when their record IDs do not change.

The transaction workspace now records physical store-record keys, their
immutable before images, and shared dependency classes for dynamic chains, ID
generators, counts, degrees, and token allocation. These entries are preserved
by savepoints and workspace spilling and are included in workspace resource
accounting. Fixed-record entries now drive stale-transaction validation. Shared
dependency handling is classified with an exhaustive match, so adding a new
dependency class requires an explicit decision about whether stale commits must
reselect reusable IDs.

Before images are captured lazily. The coordinator retains the first record
change following each active snapshot version, so a transaction that first
mutates a record after becoming stale can still recover that record's snapshot
image. If no retained change exists for the key, the current disk image is also
the snapshot image. History entries are pruned as soon as no active snapshot
needs them. Same-version transactions are reference-counted so one transaction
cannot release another's retained history. Conflict and journal-failure exits
release their snapshot registration and retained history before returning.
Coordinator lookup canonicalizes the database directory, so path aliases cannot
create independent version domains for the same store.
Counts deltas are applied to the
latest validated counts root after
entity record validation. Pure ID reclamation also merges against the latest
validated ID-tree root. High-water allocation may rebase when every newly
allocated physical record remains unchanged. ID reuse may rebase when the
free-list selection remains identical under the commit lock. Token allocation
may rebase after token and dynamic-name records validate; reusable token IDs
additionally require an unchanged free-list selection. Repeated reusable-ID
allocation within one transaction must extend the exact sequence already
selected; a changed prefix falls back to high-water allocation and remains
subject to stale-commit validation. Property record candidates are added to the
reuse or high-water ledger only when the mutation actually creates a new
property-chain head; in-place updates do not consume a free ID. Node,
relationship, and relationship-group reuse candidates likewise enter their
ledgers only after the selected record is created. Relationship group degree
deltas merge from the latest validated degree-tree root after all
fixed relationship and group records validate.

## Target Model

Two stale write transactions may commit only when their physical dependencies
do not overlap. Rebase must happen while holding the coordinator commit lock,
before the durable journal is published. A conflict is reported when any
dependency cannot be validated against the current store image.

## Dependency Classes

### Fixed record images

Node, relationship, property, token, and relationship-group overwrites can use
`(store, record_id, before_image, after_image)` entries. The current file bytes
must still match `before_image` at rebase time. The coordinator also rejects a
dependency when its record history contains a commit after the transaction
snapshot. This prevents an ABA change from passing validation when its bytes
later return to the original image. If both checks pass, the after image is safe
to journal; otherwise, return `Conflict`.

### Dynamic chains

Dynamic string, array, and node-label chains require a set of every chain record
and every link-bearing owner record. A chain resize is valid only when all
before images and the owner reference still match. Allocation and reclamation
must be treated as a single dependency, not as independent record writes.
In-place string and array updates that retain the same record IDs now rebase
after validating all staged chain records and the owner property record. Resizes
using high-water allocation may also rebase when their owner, existing chain,
and newly allocated records remain unchanged. Resizes using reusable IDs may
rebase when the current free list selects exactly the same record IDs. Existing
string, array, and node-label chains use the same validated free-list allocator
when they grow, instead of always consuming high IDs. Node-label counts merge
from the latest counts root.

Removing a property follows Neo4j's record-chain unlinking rules. Dynamic value
records are reclaimed first; an empty property record is unlinked from its
neighbors, the owning node or relationship head is updated, and the property ID
is returned to the validated free list. These owner, property, and dynamic
record changes participate in the same stale-transaction validation.

### ID generators

High-water allocation is mergeable because allocated records are fixed
dependencies: transactions selecting the same high ID necessarily overlap and
conflict before either can overwrite the header, while allocations in different
stores or after unrelated commits remain disjoint. Pure record reclamation is
also mergeable: after fixed-record validation, the commit reads the latest
ID-tree root under the coordinator lock and applies its free-ID marks while
validating `numUnusedIds`, generation bits, and the current high ID. Allocation
and reclamation can merge in either commit order because their header patches
do not overwrite the free-ID count or range root. ID reuse is mergeable only
when free-list selection remains stable. The commit validates it by rerunning
the same selection algorithm against the latest root and requiring an exact ID
sequence; a changed selection returns `Conflict`.

### Counts and degree trees

Counts updates may touch a shared root or leaf page. Leaf-level merging is only
valid when the root, leaf ordering, and logical `last_id` are validated. Counts
deltas now read and validate the latest root under the commit lock, then apply
the transaction's logical increments after entity record validation. This now
supports concurrent deletion of disjoint sparse relationships, including their
shared count keys and ID reclamation. Degree deltas are recomputed from the
latest degree-tree root under the same commit lock.
Dense relationship operations may therefore rebase only when all relationship
and group record dependencies are disjoint and any reusable-ID selections remain
unchanged.

### Tokens and schema

Token allocation changes both token records and dynamic name chains. Schema
indexes and constraints are currently unsupported and remain outside this
protocol. Token and name records are fixed dependencies, so transactions that
select the same token ID conflict while changes in disjoint token stores may
rebase. Reusable token IDs are reselected from the latest ID-tree root and must
match the staged sequence exactly.

## Implementation Order

1. Add physical dependency keys and immutable before-image entries to the
   transaction workspace without changing commit behavior. Implemented.
2. Capture and validate fixed node/relationship/property record dependencies.
   Implemented.
3. Implement in-place and resized dynamic chains, high-water allocation,
   validated ID reuse, pure ID reclamation, token changes, counts-delta merging,
   and relationship-group degree-delta merging. Implemented.
4. Rebase validated record patches onto the current storage snapshot and
   refresh the session after commit. Implemented for fixed records and the
   shared structures after fixed-record and selection validation.
5. Add crash-injection tests for rebased journals and conflict tests for every
   dependency class. Rebased-journal rollback for fixed records, reusable-ID
   lifecycle changes, high-water allocation, reusable token/name changes, and
   reusable property and node-label dynamic-chain resize, and sparse
   relationship reuse and reclamation with endpoint heads and counts,
   fixed-record overlap, record allocation, conflicting
   same-store token allocation, disjoint cross-store
   token allocation, reusable token-ID rebase, dynamic-chain lifecycle and
   allocation conflicts, conflict retry, reusable-ID string/array/node-label
   resize, changed reuse-prefix fallback and retry, mixed reusable/high-water
   property, node, relationship, and token allocation, reusable-token savepoint
   rollback, in-place property updates with a non-empty free list,
   non-consuming allocation ledgers for property, node, relationship, and
relationship-group candidates, exhaustive fixed-store and shared-dependency
classification, create-then-delete lifecycle handling for new and reused node
IDs, same-transaction dynamic-to-inline reclamation followed by reuse, and
same-transaction relationship creation/deletion with endpoint-head, count, and
relationship/property/dynamic ID-reuse validation, and relationship-group
degree merge and underflow
delta tests are implemented. Concurrent dense
   relationship deletion is covered on real aligned and standard Neo4j fixtures
   and can be reopened through Neo4j for verification. Both layouts also pass
   the complete real-store checkpoint, counts, ID-generator, property-codec,
   offline-write, and writable commit/rollback suites.
6. Represent reusable-ID selection as a validated dependency before allowing
   reuse to rebase. Implemented for record and token stores.

The durable journal format remains unchanged. Any validation failure before
journal publication must leave both the store and the transaction reusable for
a complete retry.

## Stress Validation

The regular test suite includes a bounded deterministic model test that mixes
overlapping conflicts, disjoint stale rebases, retries, dynamic property
removal, and property/string ID reuse. It also includes a bounded threaded
counter test that verifies conflict retries do not lose updates.

Long-running variants are ignored by default and can be scaled for nightly or
manual validation:

```sh
LITTLEGRAPH_MVCC_STRESS_ROUNDS=2000 \
  cargo test -p littlegraph-core deterministic_mvcc_rebase_stress_long_running -- --ignored

LITTLEGRAPH_MVCC_STRESS_WORKERS=4 \
LITTLEGRAPH_MVCC_STRESS_INCREMENTS=500 \
  cargo test -p littlegraph-core threaded_mvcc_counter_stress_long_running -- --ignored
```
