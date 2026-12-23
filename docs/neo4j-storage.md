# Neo4j Storage

littlegraph reads and writes Neo4j Record Storage Engine files directly. It
does not provide an in-memory backend or a custom persistent format.

## Opening A Database

Use `Graph::open_neo4j` for read-only access:

```rust,no_run
use littlegraph_core::{Graph, Params};

# fn read() -> littlegraph_core::Result<()> {
let mut graph = Graph::open_neo4j(
    "/var/lib/neo4j/data/databases/example",
)?;
let result = graph.query(
    "MATCH (n)-[r]->(m) RETURN n, r, m",
    Params::new(),
)?;
println!("{} rows", result.rows.len());
# Ok(())
# }
```

Use `Graph::open_neo4j_writable` for offline writes. Writable graphs for the
same database in one process share an MVCC coordinator and one exclusive Neo4j
`database_lock`. Read-only graphs hold shared locks, so multiple littlegraph
readers may coexist, but read-only and writable openers cannot overlap.

Never open the same database in Neo4j and littlegraph at the same time.

## Command Line

The CLI always opens the database in writable offline mode:

```text
littlegraph repl <neo4j-database-dir>
littlegraph load <neo4j-database-dir> [<cypher-file|->]
```

`repl` starts an interactive console. `load` reads a script from the named
file, or from standard input when the file is omitted or is `-`:

```bash
littlegraph load ./data/example import.cyp
printf "CREATE (:Person {name: 'Alice'});" | littlegraph load ./data/example -
```

`load` executes every statement in the script in one transaction and commits
only after all statements succeed. A query error rolls back the entire script
and returns a failure status. Shell commands such as `:begin`, `:commit`,
`:rollback`, `:exit`, and `:quit` are interactive-only.

If the target database directory is missing or empty, the CLI initializes an
empty `aligned-1.1` store. A non-empty directory is never initialized or
overwritten. For a standard Neo4j home layout, transaction logs are resolved
under `data/transactions/<database>`; standalone stores use
`.littlegraph-transactions` inside the database directory.

## Format Compatibility

Supported record formats are:

- `standard-1.1`
- `aligned-1.1`

The loader reads nodes, labels, relationship types, sparse and dense
relationships, supported properties, and dynamic records. Enterprise
`high_limit` and `block` formats are not supported.

Read-only open requires a normally closed database and never performs Neo4j
transaction-log recovery. It also rejects a pending littlegraph journal;
opening the database writable performs littlegraph recovery first.

Writable open additionally requires:

- a valid shutdown checkpoint at the transaction-log tail, including the
  non-enveloped checkpoint format written by Neo4j Community 2026.11.0;
- a schema limited to non-unique range index rules;
- supported, internally consistent record stores and ID generators; and
- enough preallocated capacity, or a supported reusable ID, for every required
  record allocation.

Writable validation uses bounded metadata and selected-tree-page reads. It
checks store capacity, ID-generator state, counts-tree ordering, checkpoint
records, and record references before accepting mutations.

## Writable Surface

Subject to the store-layout checks above, writable mode supports:

- creating nodes with labels and properties;
- creating fixed-length relationships between matched endpoints;
- node and relationship `MERGE`, including `ON CREATE SET` and
  `ON MATCH SET`;
- setting, merging, replacing, and removing node or relationship properties;
- adding and removing node labels;
- deleting relationships and unattached nodes; and
- `DETACH DELETE` for nodes and their attached relationships.

Property-key, label, and relationship-type tokens can be created as needed.
Label and relationship counts are updated in the same transaction as their
records. Relationship writes maintain sparse chains and the supported subset
of dense relationship groups and external degree records.

Inline properties include Boolean, Integer, Float, and short UTF-8 strings.
Short homogeneous Boolean, Integer, and Float arrays are encoded inline when
their payload fits Neo4j's property blocks. Longer strings and homogeneous
Boolean, Integer, Float, and String arrays use dynamic stores. Empty arrays are
unsupported because littlegraph values do not retain an empty array's element
type.

Dynamic string, array, and node-label chains can be created, rewritten,
extended, shortened, reclaimed, and reused when the relevant ID-generator
layout is supported. Cross-kind dynamic replacement may still be rejected
when it would require a record-reclamation transition that the current update
path cannot represent safely. Unsupported property-record layouts are rejected
before commit.

## Transactions

`Graph::query` auto-commits each write. Use an explicit transaction to group
queries:

```rust,no_run
use littlegraph_core::{Graph, Params};

# fn update(mut graph: Graph) -> littlegraph_core::Result<()> {
let mut tx = graph.transaction()?;
let savepoint = tx.savepoint()?;
tx.query("CREATE (:Person {name: 'Alice'})", Params::new())?;

if tx.query(
    "MATCH (n:Person {name: 'Alice'}) SET n.active = true",
    Params::new(),
).is_err() {
    tx.rollback_to(savepoint)?;
}

tx.commit()?;
# Ok(())
# }
```

Queries see changes made earlier in the same transaction. A parse, planning,
execution, or storage error makes the transaction rollback-only. Rolling back
to a savepoint created before the error restores that state and permits further
queries; otherwise only rollback succeeds. Dropping an uncommitted transaction
rolls it back.

Multiple writable `Graph` values in one process may run transactions
concurrently. Each transaction reads the committed snapshot captured when it
begins. Commits are serialized through the existing durable journal. A stale
transaction containing only independently validated record patches may commit
after every current record still matches its captured before image; its patches
are then rebased and the session reloads the complete committed view. This
includes in-place dynamic string and array updates when every chain record and
the owner property record are staged without allocation, plus pure dynamic
record reclamation merged against the latest ID-tree root.
Overlapping records return `TransactionErrorKind::Conflict`. Before images are
captured lazily from the current store or from versioned record history retained
for active snapshots, so a transaction may first write after it becomes stale.
The coordinator removes history versions when the last snapshot that needs them
completes.

Node and relationship count deltas are recomputed from the latest counts root
under the commit lock after all entity records validate. This permits disjoint
existing-label updates to merge even when they increment the same count key.
Together with mergeable ID reclamation, this also permits concurrent deletion
of sparse relationships whose endpoint and relationship records are disjoint.
Relationship-group degree deltas are likewise applied to the latest degree-tree
root after every fixed relationship and group record validates. Dynamic chain
resize using high-water allocation and other high-water record allocations may
rebase after every allocated and owner record validates; concurrent transactions
selecting the same physical ID conflict through that record dependency. ID reuse
may also rebase when rerunning free-list selection against the latest ID-tree
root produces exactly the same ID sequence; a changed selection returns
`Conflict`. Token allocation may rebase after token and dynamic-name records
validate; reusable token IDs require the same exact selection check. Pure record
reclamation may rebase after its fixed records validate, including when an
earlier commit extended the same ID generator's high ID. Read-only transactions
never conflict and retain their original snapshot until completion.

Dynamic node-label chains use the same protocol. Disjoint dynamic-label updates
may merge shared label-count deltas, and dynamic-to-inline transitions may merge
their ID reclamation after every node and chain record validates.

For deterministic application logic, `Graph::run_transaction(max_retries,
closure)` replays the complete closure after a conflict. Use
`run_transaction_with_options` when each attempt also needs transaction
timeouts, cancellation, or workspace limits. The closure must be free of
external side effects because it may execute more than once.

`transaction_with_options` supports:

- relative timeouts and absolute deadlines;
- cooperative cancellation through `CancellationToken`;
- deterministic workspace and staged-record limits;
- spill-to-disk thresholds and spill-file limits; and
- an encoded commit-journal size limit.

The transaction handle exclusively borrows its `Graph`, is not `Send`, and
does not support nested transactions. Savepoints are available through the
Rust API; the interactive CLI exposes transaction boundaries.

See [Workspace Spill Benchmark](benchmarks/workspace-spill.md) for the
repeatable spill benchmark and its interpretation.

## Durability And Recovery

One explicit transaction produces one littlegraph before/after-image journal.
The journal is synchronized and atomically published before store files are
changed. Store patches are then applied in stable order, and the durable commit
marker is written last.

A crash before the marker is recovered as a rollback. A complete marker proves
commit even if later cleanup fails. Recovery is idempotent; a store is poisoned
and rejects further transactions if a committed or rolled-back state cannot be
verified. Writable open removes only validated littlegraph spill files and
recovers a published or temporary journal while holding the database lock.

The journal is private to littlegraph. It is not a Neo4j transaction log and
does not provide online sharing, replication, CDC, cluster integration, or
Neo4j backup integration. Journals are limited to 1 GiB and 1,000,000 file
patches; tighter per-transaction limits can be configured.

## Unsupported Storage Features

The current compatibility boundary excludes:

- Neo4j transaction-log replay and generation;
- writable coordination across processes or sharing with a running Neo4j process;
- schema index, constraint, and full-text index maintenance;
- Enterprise record formats;
- temporal, duration, and point property values;
- multi-level ID range trees and counts trees for mutations that require tree
  restructuring; and
- record layouts or dense relationship transitions that cannot be updated
  without violating Neo4j invariants.

Unsupported writes fail before the durable commit begins. Keep a backup before
using writable mode: littlegraph is still an early-stage implementation, and
its storage compatibility may change.
