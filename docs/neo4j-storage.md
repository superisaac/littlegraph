# Neo4j Storage

littlegraph only supports Neo4j record storage. There is no in-memory backend,
`Graph::default`, or `.cyp`-based `Graph::load` entry point. Applications must
choose an explicit read-only or writable Neo4j open mode.

`Graph::open_neo4j` opens a normally closed Neo4j record-store database as a
read-only littlegraph graph:

```rust,no_run
use littlegraph_core::{Graph, Params};

let mut graph = Graph::open_neo4j("/var/lib/neo4j/data/databases/example.db")?;
let result = graph.query("MATCH (n)-[r]->(m) RETURN n, r, m", Params::new())?;
# Ok::<(), littlegraph_core::Error>(())
```

The console opens a database in writable offline mode and accepts the Neo4j
database directory itself, not a graph directory containing `graph.cyp`:

```text
littlegraph /var/lib/neo4j/data/databases/example.db
```

Pipe a Cypher script to standard input to execute it and exit. When standard
input is a terminal, littlegraph starts the interactive REPL instead:

```text
littlegraph /var/lib/neo4j/data/databases/example.db < import.cyp
printf 'MATCH (n) RETURN n;' | littlegraph /var/lib/neo4j/data/databases/example.db
```

Scripts may put `:begin`, `:commit`, and `:rollback` on separate lines to
define explicit transaction boundaries. Statements outside those boundaries
remain auto-committed. A query error rolls back its active transaction and
terminates the script. Reaching end of input with an active transaction also
rolls it back and returns a failing process exit status. Exit commands such as
`:exit` are only valid in the interactive REPL.

If the database directory does not exist or is empty, the console initializes
an empty writable `aligned-1.1` record store before opening it. Standard Neo4j
paths use `data/transactions/<database>` for logs. Standalone paths such as
`friends` keep logs in `friends/.littlegraph-transactions`. A non-empty
directory is never modified by initialization.

Read-only graphs hold a shared Neo4j `database_lock`, while
`Graph::open_neo4j_writable` holds it exclusively for the graph's lifetime.
Multiple littlegraph readers may coexist, but readers and a writer cannot.
Writable access currently supports
replacing existing Boolean, Integer, Float, or short UTF-8 string node and
relationship properties when the containing property record has enough room.
Short strings are limited to 27 UTF-8 bytes. An inline property may also be
added, creating its property-key token when necessary. If existing property
records have no capacity, littlegraph may append a new record at the property
store's high ID and link it as the new chain head. Inline properties may be
removed when other properties remain in the same property record. If the
property is the record's only block,
littlegraph can keep the record in use by moving another block from a
multi-property record in the same chain. Removal is rejected when this
rebalancing is not possible.

When an existing inline value grows beyond its current record's capacity, it
is moved atomically to another record with room or to a newly allocated chain
head. The source record must retain at least one property; empty-record unlink
and reclamation remain unsupported.

Short homogeneous Boolean, Integer, or Float arrays are also encoded inline
using Neo4j's compact per-item bit width. Up to 63 items are supported when the
encoded payload fits four property blocks. Empty, mixed-type, string, and
larger arrays do not use this inline encoding.

Strings longer than the inline limit can be added through append-only records
in Neo4j's dynamic string store. A one-block inline value may also be replaced
by a dynamic string pointer. Existing dynamic strings can be rewritten in
place and extended with append-only records. Shrinking or removing a chain
remains unsupported because that requires ID reclamation.

Homogeneous Boolean, Integer, Float, and String arrays that do not fit inline
can be added through append-only dynamic array records. Empty arrays remain
unsupported because littlegraph's value model does not retain their component
type. Existing dynamic arrays can be rewritten in place or extended with
append-only records; shrinking and removal remain unsupported.

Writable open requires:

- a `data/databases/<database>` path with logs in
  `data/transactions/<database>`;
- a valid shutdown checkpoint at the exact transaction-log tail;
- no active schema indexes or constraints; and
- the `standard-1.1` or `aligned-1.1` record format.

Clean-shutdown validation checks the checkpoint log's logical record alignment,
then reads and verifies only its final 232-byte checkpoint record. Historical
checkpoint records, including sparse file regions, are not loaded into memory.
The final record must use a supported Neo4j 5.x kernel version and point at or
beyond the end of the transaction log's 128-byte header.

Read-only open never performs recovery. If a published or temporary
littlegraph journal exists, it rejects the store; opening it writable first
performs recovery while holding the database lock.

Writable open also validates the property store's indexed `.id` GB+Tree,
including its range-layout identifier, duplicated state pages, generation,
range size, high ID, physical record capacity, selected range root, and the
root's `lastId` allocation bound. Thus an
append-only write cannot bypass range-key or high-ID bitset validation merely
because it does not reuse or free an ID. Inspection reads only metadata, state
headers, and the selected root page, so a large or sparse `.id` file is not
loaded in full. The selected header's unused-ID count must equal the number of
persisted COMMIT bits. REUSE and RESERVED bits still determine whether each
unused ID is immediately allocatable. Append-only allocation updates both
embedded ID headers in the same journal transaction as the property, owner,
and old chain-head records.
Dynamic string allocation applies the same validation and atomic header update
to `neostore.propertystore.db.strings`; dynamic arrays use the equivalent
transaction for `neostore.propertystore.db.arrays`.

`SET` may create a missing property-key token. The fixed token record, UTF-8
dynamic name chain, property value, and both token-store ID generators are
committed in the same journal transaction. Relationship-type token creation
uses the equivalent token and dynamic-name stores when a supported relationship
write introduces a new type.

`CREATE` supports nodes whose labels already have tokens, including initial
properties covered by the writable property rules above. Labels use Neo4j's
inline label field when they fit and append-only dynamic node-label records
otherwise. The node and label records, property records and tokens, affected ID
headers, and total/per-label counts entries are committed atomically. The
counts update uses an append-only GB+Tree root-page copy and state-page switch;
multi-level counts trees are rejected for this operation. Counts lookup and
update preparation read only metadata, state records, and the selected 8 KiB
root page. The selected root must not exceed the state's last allocated page,
and persisted keys must be unique and strictly increasing under Neo4j's signed
byte/long/int counts comparator. Updates also validate the logical file length.
Missing label tokens
can be created with an append-only UTF-8 name chain. The token records, both ID
headers, and new per-label counts key are part of the node transaction.
`SET n:Label` and `REMOVE n:Label` can add or remove an existing label token
from inline label storage. An inline field can grow into a newly allocated
dynamic chain. Existing dynamic chains can be rewritten in place or extended
with append-only records; shrinking a chain or replacing it with inline labels
remains unsupported because that requires ID reclamation. The node record,
dynamic records, label-store ID header, and per-label count are updated in the
same transaction. Repeated additions and removals are no-ops.

Node-only `MERGE` uses these same restricted `CREATE`, property, and label
operations. `ON CREATE SET` and `ON MATCH SET` are supported when every action
fits the writable rules above. Relationship `MERGE` remains unsupported.

## Transactions

`Graph::query` uses automatic transactions for writes. Applications can group
multiple reads and writes with the Rust transaction API:

```rust,no_run
use littlegraph_core::{Graph, Params};

# fn update(mut graph: Graph) -> littlegraph_core::Result<()> {
let mut tx = graph.transaction()?;
let savepoint = tx.savepoint()?;
tx.query("CREATE (n:Person {name: 'Alice'})", Params::new())?;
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

Queries in a transaction see changes made by earlier queries in that
transaction. A parse, planning, execution, or storage error makes the
transaction rollback-only; subsequent queries and `commit` return
`TransactionErrorKind::RollbackOnly`. When the application created a
savepoint before the error, `rollback_to` restores that working state and
allows queries and commit to continue. Rolling back to a savepoint discards
newer savepoints; `release_savepoint` discards only the selected checkpoint.
Savepoint tokens cannot be used by another transaction or after release.
`rollback` remains available, and dropping an uncommitted transaction handle
restores the transaction's base snapshot. Transactions on a read-only graph
may execute reads but reject the first write and then become rollback-only.

`Graph::transaction_with_options` adds a relative timeout or absolute
deadline, cooperative cancellation, and deterministic workspace caps:

```rust,no_run
use std::time::Duration;
use littlegraph_core::{CancellationToken, Graph, Params, TransactionOptions};

# fn update(mut graph: Graph) -> littlegraph_core::Result<()> {
let cancellation = CancellationToken::new();
let options = TransactionOptions {
    timeout: Some(Duration::from_secs(5)),
    max_workspace_bytes: Some(8 * 1024 * 1024),
    max_records: Some(10_000),
    spill_threshold_bytes: Some(2 * 1024 * 1024),
    max_spill_bytes: Some(64 * 1024 * 1024),
    max_journal_bytes: Some(128 * 1024 * 1024),
    cancellation_token: Some(cancellation.clone()),
    ..TransactionOptions::default()
};
let mut tx = graph.transaction_with_options(options)?;
tx.query("CREATE (:Person {name: 'Alice'})", Params::new())?;
tx.commit()?;
# Ok(())
# }
```

The token may be cancelled from another thread; `Transaction::cancel` cancels
the handle directly. Deadlines and cancellation are checked before and after
each query and cooperatively during scans, relationship expansion, unwind,
expression/projection evaluation, DISTINCT materialization, aggregate grouping,
aggregate row scans, `WITH` row projection and filtering, ordering comparisons, UNION deduplication, path cycle detection, read/write-side
label/type matching and MERGE scans, membership scans, and bounded collection
generation (including SKIP/LIMIT expressions), path assembly, subquery row
merging, and write-result projection.
Workspace limits are checked at each writable storage mutation,
before copying a savepoint, and immediately before commit. Once durable commit
processing begins, a later deadline or cancellation cannot change its reported
outcome. A triggered control makes the transaction rollback-only with the
specific `TimedOut`, `Cancelled`, or `ResourceLimit` error. Rolling back to an
earlier savepoint can recover from a resource-limit failure after enough staged
state is discarded; it cannot clear a deadline or cancellation signal.

Workspace bytes are a deterministic estimate of staged record images, dynamic
payloads, chain IDs, lifecycle entries, count deltas, and retained savepoint
copies. A writable transaction validates and charges its copied base snapshot
before allocating it. Retained savepoints also include conservative estimates
for their transaction-handle entry in both storage modes and, for writable
storage, their fixed backend checkpoint state, current graph view, and copied
base snapshot. The estimate includes conservative per-entry overhead for
tree-backed collections, but not spare container capacity or allocator
bookkeeping. `max_records` counts staged entries rather than graph entities.

When `spill_threshold_bytes` is set, staged Neo4j record images are moved from
their in-memory maps to a checksum-protected file in the database's private
`.littlegraph-transactions` directory after a mutation crosses the threshold.
The ordered disk index preserves read-your-writes and savepoint behavior.
`max_workspace_bytes` continues to count spilled payload, while
`max_spill_bytes` independently caps physical spill-file growth, including
superseded entry versions. `max_journal_bytes` separately caps the exact
encoded commit journal, including its durable marker, and can only tighten the
internal 1 GiB recovery limit. The journal ledger checks every staged patch
before allocating its before-image buffer, rather than waiting until the full
change set has accumulated. A partial spill failure keeps the current and
unwritten entries in memory, so the logical workspace remains readable for
savepoint recovery. Commit still produces the normal single durable journal;
its before/after images are first staged in an anonymous same-directory backing
file, and its checksum-protected content is written incrementally through a
fixed-size buffer rather than materialized as another complete journal image.
After the temporary journal is synchronized, atomically published, and covered
by a directory sync, the change set is rebased to image offsets in that durable
journal. Store apply and verification then read at most one record/page image at
a time. Commit also consumes staged record maps in key order, moving resident
values directly into the backing file and releasing traversed spill-index
entries. Spill files are
never interpreted as committed state and are removed after the transaction and
any retained savepoint references are dropped. A writable reopen removes only
regular files with the strict workspace filename and a valid spill header.
Cleanup also verifies that the opened file and removal path still identify the
same regular file before unlinking it.

For a repeatable RSS and spill-size comparison, run the benchmark in separate
processes so allocator high-water marks do not cross-contaminate configurations:

```bash
cargo run --release -p littlegraph-core --example workspace-spill-benchmark -- \
  --nodes 40 --payload-bytes 24 --spill-threshold-bytes none
cargo run --release -p littlegraph-core --example workspace-spill-benchmark -- \
  --nodes 40 --payload-bytes 24 --spill-threshold-bytes 512
```

Each run creates and removes an isolated temporary database and prints one JSON
object containing baseline/peak RSS, RSS delta, peak spill bytes, mutation time,
commit time, and total time. RSS sampling currently requires Linux `/proc`;
other platforms report zero RSS while retaining timing and spill metrics.
The self-initialized store is only a small smoke workload with finite initial
record capacity and supports inline strings up to 27 bytes. For a large
transaction or dynamic records, pass a normally closed, capacity-bearing Neo4j database with
`--fixture <home>/data/databases/<name>`; the harness copies both the database
and its transaction-log directory before writing, so the fixture is unchanged.
Fixtures generated with retained `LittlegraphSpillCapacity` nodes can be tested
with `--update-existing`, avoiding dependence on immediately reusable dynamic
IDs while still accumulating distinct record patches in one transaction.

The transaction handle exclusively borrows its `Graph`, is not `Send`, and
does not support nesting. Savepoints are explicit working-state checkpoints;
queries do not create them automatically. In the interactive
console and stdin scripts, `:begin` starts an explicit transaction and
subsequent statements remain in it until `:commit` or `:rollback`. Savepoints
are currently available only through the Rust API. In the console, `:exit`
rolls back an open transaction before leaving. Statements entered without an
explicit transaction remain auto-committed.

One explicit transaction produces one littlegraph before/after-image journal.
The complete journal is first written and synchronized under a temporary name,
then atomically published and followed by a database-directory sync before any
store file is changed. Patch images use anonymous staging while that journal is
being encoded; after publication they are read back from the durable journal
itself. A crash with only the temporary journal is therefore a definite
rollback. Affected stores are applied and synchronized in stable path/offset
order, and the durable commit marker is written last. Failure
before that marker restores all before images and reports a definite rollback.
Once the marker is complete, cleanup failure is recovered as committed rather
than reported as an ambiguous error.
If committed or rolled-back recovery cannot be verified, the writable storage
is poisoned and rejects further transactions until it is closed and reopened.
When marker durability already proves the committed outcome, a later recovery
or final directory-sync failure still reports commit success and poisons the
storage rather than presenting the transaction as rolled back.
If the marker is durable but refreshing an in-memory ID cache fails, commit
still reports success and the writable storage is poisoned to prevent reuse.

Journal version 3 includes a transaction ID and remains recovery-compatible
with version 1 and 2 journals. Writable open recovers an unfinished local
journal before validating Neo4j's clean checkpoint. This journal is not a
Neo4j transaction log and does not provide online sharing, replication, CDC,
or backup integration.

A transaction is rejected before journal publication if its serialized journal,
including the durable commit marker, would exceed 1 GiB or contain more than
1,000,000 file patches. Recovery applies the same limits before allocating or
processing journal contents.

Unsupported writes fail before disk commit.

The loader currently supports Neo4j Record Storage Engine `standard-1.1` and
`aligned-1.1` stores, including nodes, labels, relationship types, supported
scalar/list properties, sparse and dense relationships, and dynamic records.
The database must be normally closed or provided as a consistent checkpointed
copy.

`Graph::open_neo4j` never modifies Neo4j files, and `CREATE`, `SET`, `REMOVE`,
`DELETE`, `MERGE`, and other write statements return a read-only error.
Property map merge/replacement is supported when every individual change fits
these same restrictions. A transaction may create and then delete nodes,
relationships, properties, or dynamic records, and may reuse and free IDs from
the same store. Writable open validates that the supported single-leaf ID range
has unique, strictly increasing,
nonnegative keys under Neo4j's signed-long comparator, and rejects range keys
or bitsets that reference IDs at or above the generator high ID. These checks
also require the selected header's unused-ID count to match the root's COMMIT
bits, and use bounded metadata/state reads plus one selected 8 KiB range page
rather than loading the complete ID-generator file. Writable access still rejects
cross-type dynamic property replacement, property-record
unlink/reclamation required by unsupported property layouts, and other
unsupported dynamic record reclamation.
Transaction-log replay, schema/index maintenance, Enterprise formats, and
temporal, duration, and point properties are outside the current compatibility
scope.
