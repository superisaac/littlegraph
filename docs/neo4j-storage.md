# Neo4j Read-Only Storage

`Graph::open_neo4j` opens a normally closed Neo4j record-store database as a
read-only littlegraph graph:

```rust,no_run
use littlegraph::{Graph, Params};

let mut graph = Graph::open_neo4j("/var/lib/neo4j/data/databases/example.db")?;
let result = graph.query("MATCH (n)-[r]->(m) RETURN n, r, m", Params::new())?;
# Ok::<(), littlegraph::Error>(())
```

The loader currently supports Neo4j Record Storage Engine `standard-1.1` and
`aligned-1.1` stores, including nodes, labels, relationship types, supported
scalar/list properties, sparse and dense relationships, and dynamic records.
The database must be normally closed or provided as a consistent checkpointed
copy.

Neo4j files are never modified. `CREATE`, `SET`, `REMOVE`, `DELETE`, `MERGE`,
and other write statements return a read-only error. Transaction-log replay,
schema/index statistics, Enterprise formats, and temporal, duration, and point
properties are outside the current compatibility scope.
