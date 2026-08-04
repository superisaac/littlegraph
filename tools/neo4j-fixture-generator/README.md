# Neo4j Interoperability Fixture

This program uses the vendored Neo4j `2026.06.0` artifacts to create a normally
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
