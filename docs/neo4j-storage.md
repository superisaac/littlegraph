# Neo4j Storage

littlegraph only supports Neo4j record storage. There is no in-memory backend,
`Graph::default`, or `.cyp`-based `Graph::load` entry point. Applications must
choose an explicit read-only or writable Neo4j open mode.

`Graph::open_neo4j` opens a normally closed Neo4j record-store database as a
read-only littlegraph graph:

```rust,no_run
use littlegraph::{Graph, Params};

let mut graph = Graph::open_neo4j("/var/lib/neo4j/data/databases/example.db")?;
let result = graph.query("MATCH (n)-[r]->(m) RETURN n, r, m", Params::new())?;
# Ok::<(), littlegraph::Error>(())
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

If the database directory does not exist or is empty, the console initializes
an empty writable `aligned-1.1` record store before opening it. Standard Neo4j
paths use `data/transactions/<database>` for logs. Standalone paths such as
`friends` keep logs in `friends/.littlegraph-transactions`. A non-empty
directory is never modified by initialization.

`Graph::open_neo4j_writable` provides restricted offline writes. It acquires
Neo4j's `database_lock` for the lifetime of the graph and currently supports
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

Writable open also validates the property store's indexed `.id` GB+Tree,
including duplicated state pages, generation, range size, high ID, and physical
record capacity. Append-only allocation updates both embedded ID headers in the
same journal transaction as the property, owner, and old chain-head records.
Dynamic string allocation applies the same validation and atomic header update
to `neostore.propertystore.db.strings`; dynamic arrays use the equivalent
transaction for `neostore.propertystore.db.arrays`.

`SET` may create a missing property-key token. The fixed token record, UTF-8
dynamic name chain, property value, and both token-store ID generators are
committed in the same journal transaction. Relationship-type token creation
remains unsupported.

`CREATE` supports nodes whose labels already have tokens, including initial
properties covered by the writable property rules above. Labels use Neo4j's
inline label field when they fit and append-only dynamic node-label records
otherwise. The node and label records, property records and tokens, affected ID
headers, and total/per-label counts entries are committed atomically. The
counts update uses an append-only GB+Tree root-page copy and state-page switch;
multi-level counts trees are rejected for this operation. Missing label tokens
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

Unsupported writes fail before disk commit. Each supported Cypher write
statement is committed through a before-image journal and recovered on the
next writable open if the process exits during the commit.

The loader currently supports Neo4j Record Storage Engine `standard-1.1` and
`aligned-1.1` stores, including nodes, labels, relationship types, supported
scalar/list properties, sparse and dense relationships, and dynamic records.
The database must be normally closed or provided as a consistent checkpointed
copy.

`Graph::open_neo4j` never modifies Neo4j files, and `CREATE`, `SET`, `REMOVE`,
`DELETE`, `MERGE`, and other write statements return a read-only error.
Property map merge/replacement is supported when every individual change fits
these same restrictions. Writable access still rejects relationship creation,
entity deletion, relationship-type token creation, label changes requiring
dynamic-chain shrinking or reclamation,
property-record ID reuse, property-record unlink/reclamation, and dynamic record
reclamation.
Transaction-log replay, schema/index maintenance, Enterprise formats, and
temporal, duration, and point properties are outside the current compatibility
scope.
