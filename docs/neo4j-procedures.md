# Neo4j Procedure Compatibility

littlegraph implements a bounded set of Neo4j Cypher 5 built-in procedures.
Procedure names are case-sensitive. Calls support arguments, parameters,
`YIELD`, aliases, `YIELD WHERE`, and downstream `UNWIND`, `MATCH`, `WITH`, or
`RETURN` clauses. READ and WRITE calls may appear initially or after either
supported `WITH` clause. A query may contain one WRITE procedure stage and may
not mix READ and WRITE procedures. See
[Unsupported openCypher Scenarios](opencypher-unsupported.md) for the remaining
composition limits.

The behavior reference is Neo4j revision
`eccd584a64d468af3daeab421478fe78567c518f`. A `partial` entry is executable but
still lacks some Neo4j golden-fixture coverage or type fidelity. A `deferred`
entry is recognized and returns an explicit error because its required service
does not exist in embedded littlegraph.

## Executable Procedures

| Procedure | Mode | State | Remaining compatibility work |
| --- | --- | --- | --- |
| `db.ping()` | READ | Supported | Exact Neo4j standard/aligned golden coverage |
| `db.info()` | READ | Supported | Persistent identity and UTC-default creation time match Neo4j; the directory name is the embedded mount name |
| `db.labels()` | READ | Supported | Data and schema usage match Neo4j token order |
| `db.relationshipTypes()` | READ | Supported | Data and schema usage match Neo4j token order |
| `db.propertyKeys()` | READ | Supported | Includes unused public tokens and hides internal tokens |
| `db.schema.nodeTypeProperties()` | READ | Supported | Physical scalar and array types match standard/aligned Neo4j goldens |
| `db.schema.relTypeProperties()` | READ | Supported | Physical scalar and array types match standard/aligned Neo4j goldens |
| `db.schema.visualization()` | READ | Supported | Data graph and schema metadata match normalized standard/aligned Neo4j goldens |
| `db.createLabel(name)` | WRITE | Supported | Transactional token creation verified by Neo4j reopen |
| `db.createRelationshipType(name)` | WRITE | Supported | Transactional token creation verified by Neo4j reopen |
| `db.createProperty(name)` | WRITE | Supported | Transactional token creation verified by Neo4j reopen |

Token writes are transactional and participate in savepoints, rollback,
conflict detection, crash recovery, and read-only rejection. Writable opening
of a store with active schema rules remains unsupported because littlegraph
does not maintain indexes or constraints.

WRITE calls execute once per row produced by preceding `UNWIND`, `MATCH`, or
`WITH` clauses, and their arguments may reference those row bindings. WRITE
procedures in more than one query stage are rejected before mutation.

Neo4j-process goldens also verify rejection of invalid READ calls with excess
arguments, unknown or duplicate yields, incorrect procedure-name case, and an
unknown procedure. Error text is not normalized or treated as a compatibility
contract; both engines must reject the same query shape.

Explicit transactions may set `TransactionOptions.max_query_memory_bytes` to
bound heap materialized by the property-schema and schema-visualization
procedures. This per-query boundary is independent of `max_workspace_bytes`,
which limits retained writable transaction state.

Neo4j obtains the `db.info` database name and timezone from its DBMS runtime,
not from the record store. In embedded littlegraph, the final database-directory
component is the mount name and creation time uses Neo4j's default UTC database
timezone. Persistent identity and creation time remain unchanged when a store
is copied to a differently named directory.

## Deferred Procedures

| Family | Procedures | Missing subsystem |
| --- | --- | --- |
| Index lifecycle | `db.awaitIndex`, `db.awaitIndexes` | Online index population and state service |
| Index sampling | `db.resampleIndex`, `db.resampleOutdatedIndexes`, `db.prepareForReplanning` | Index sampling and query plan cache |
| Full-text | `db.index.fulltext.*` | Full-text provider and eventual-consistency refresh service |
| Vector indexes | `db.index.vector.*` | Vector provider, population, and search service |
| Vector properties | `db.create.setNodeVectorProperty`, `db.create.setVectorProperty`, `db.create.setRelationshipVectorProperty` | Neo4j vector value and property encoding |
| DBMS information/configuration | `dbms.info`, `dbms.listConfig`, `dbms.clientConfig`, `dbms.listCapabilities`, `dbms.listAllCapabilities` | System database, configuration, and capabilities services |
| Transaction metadata | `tx.setMetaData`, `tx.getMetaData` | Public transaction metadata contract |
| Query cache | `db.clearQueryCaches` | Persistent query plan cache |
| Upgrade | `dbms.upgradeStatus`, `dbms.upgrade` | Neo4j system graph upgrade service |
| Connections | `dbms.listConnections`, `dbms.killConnection`, `dbms.killConnections` | Network server and connection tracker |
| Internal metrics | `internal.db.system.info` | Neo4j system metrics provider |

Deferred operations are not implemented as successful no-ops. Full-text,
vector, DBMS, security, clustering, and enterprise-only procedures not listed
here may remain unknown rather than deferred when they are outside the frozen
community built-in inventory.
