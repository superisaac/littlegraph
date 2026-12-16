# Neo4j Interoperability Fixture

This program uses the vendored Neo4j `2026.11.0` artifacts to create a normally
closed record-store database for interoperability testing.

Build and install `community/neo4j` from `vendors/neo4j` with Maven 3.9.11:

```bash
cd vendors/neo4j
mvn -pl community/neo4j -am install \
  -Dmaven.test.skip=true \
  -DskipITs \
  -Dlicense.skip=true \
  -Ddependency.analyze.skip=true
```

Then generate either format from this directory:

```bash
mvn compile exec:java \
  -Dexec.mainClass=GenerateFixture \
  -Dexec.args="/tmp/neo4j-aligned aligned"
```

Run the ignored Rust interoperability test against the generated database:

```bash
NEO4J_REAL_FIXTURE=/tmp/neo4j-aligned/data/databases/neo4j \
  cargo test --test neo4j_storage_interop -- --ignored
```

`reads_builtin_procedures_from_real_fixture` validates the exact fixture
results for `db.ping`, the three token readers, both property-schema readers,
and the data-derived schema visualization. It also validates the persistent
shape and formatting of `db.info`. The test normalizes only virtual schema IDs
and procedure row ordering where Neo4j does not define it. The fixture includes
every scalar and array width supported by littlegraph; narrow arrays are stored
in dynamic records to verify physical property type retention.

The generator executes those procedures in Neo4j before shutdown and writes a
versioned `procedure-golden.json` in the generated Neo4j home. The Rust test
requires this file and compares littlegraph's normalized results with the
captured Neo4j output. Version 2 also records READ calls that Neo4j rejects for
invalid arity, yield bindings, name case, or an unknown procedure; littlegraph
must reject every recorded query. The Rust reader still accepts version 1
fixtures, but only version 2 exercises rejection compatibility.

To verify token records created by the three WRITE procedures, preserve the
dedicated test output and reopen it through Neo4j:

```bash
NEO4J_REAL_FIXTURE=/tmp/neo4j-aligned/data/databases/neo4j \
NEO4J_TOKEN_OUTPUT=/tmp/littlegraph-procedure-token-output \
  cargo test --test neo4j_storage_interop \
  creates_procedure_tokens_for_neo4j_reopen -- --ignored

mvn compile exec:java \
  -Dexec.mainClass=VerifyProcedureTokens \
  -Dexec.args="/tmp/littlegraph-procedure-token-output"
```

An interoperability test can preserve its modified Neo4j home with
`NEO4J_INTEROP_OUTPUT`. Verify the explicit-transaction result by reopening it
through Neo4j:

```bash
mvn compile exec:java \
  -Dexec.mainClass=VerifyTransactions \
  -Dexec.args="/tmp/littlegraph-transaction-output"
```

To reopen the output from the dense MVCC deletion test through Neo4j, preserve
the test database with `NEO4J_INTEROP_OUTPUT` and run:

```bash
mvn compile exec:java \
  -Dexec.mainClass=VerifyMvccDense \
  -Dexec.args="/tmp/littlegraph-mvcc-output"
```

The generator drops Neo4j's default token lookup indexes because writable
littlegraph access deliberately rejects every active schema rule.

Pass a sixth `true` argument to retain composite range, text, point, and
full-text indexes for `Person`, single-property and composite uniqueness
constraints, and range indexes for the data-free `SchemaOnlyLabel` and
`SCHEMA_ONLY_REL` tokens. These rules cover read-only schema metadata and
schema-only token visibility. The fifth argument remains the spill-node
retention flag:

```bash
mvn compile exec:java \
  -Dexec.mainClass=GenerateFixture \
  -Dexec.args="/tmp/neo4j-schema-aligned aligned 0 4096 false true"

NEO4J_SCHEMA_FIXTURE=/tmp/neo4j-schema-aligned/data/databases/neo4j \
  cargo test --test neo4j_storage_interop reads_schema_rules_for_visualization -- --ignored
```

Use `standard` as both the output suffix and second generator argument to test
the standard record format.

To generate capacity for the workspace-spill benchmark, pass the number of
nodes and dynamic string bytes per node. By default the generator commits and
then deletes these nodes through Neo4j. A fifth `true` argument retains them so
the benchmark can update existing dynamic chains without depending on ID
reuse:

```bash
mvn compile exec:java \
  -Dexec.mainClass=GenerateFixture \
  -Dexec.args="/tmp/neo4j-spill-aligned aligned 200 4096 true"

cargo run --release -p littlegraph-core --example workspace-spill-benchmark -- \
  --fixture /tmp/neo4j-spill-aligned/data/databases/neo4j \
  --update-existing --nodes 200 --payload-bytes 4096 \
  --spill-threshold-bytes 262144
```
