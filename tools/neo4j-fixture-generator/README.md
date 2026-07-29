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

The generator drops Neo4j's default token lookup indexes because writable
littlegraph access deliberately rejects every active schema rule.

Use `standard` as both the output suffix and second generator argument to test
the standard record format.
