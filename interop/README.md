# Bolt driver interoperability

The smoke suites use pinned official Neo4j drivers against a running
littlegraph Bolt server. Run the complete matrix, including server startup,
graceful shutdown, and database lock-release verification, with:

```text
./interop/run.sh
```

The runner requires Cargo, Node.js and npm, Java and Maven, and Python with
pip. It installs driver dependencies into ignored build directories or a
temporary directory. It runs all three drivers over direct `bolt://`
connections and repeats the Python suite through single-server `neo4j://`
routing. The complete matrix runs once with no authentication and once with a
fixed Basic Auth credential set.

To run an individual suite, start the server with an empty database directory:

```text
cargo run -p littlegraph -- serve /tmp/littlegraph-neo4j --bolt 127.0.0.1:7687
```

Run the JavaScript suite:

```text
npm ci --prefix interop/javascript
npm run --prefix interop/javascript smoke
```

Run the Java suite:

```text
mvn -q -f interop/java/pom.xml compile exec:java
```

Run the Python suite in an isolated environment:

```text
python3 -m venv /tmp/littlegraph-python-driver
/tmp/littlegraph-python-driver/bin/pip install -r interop/python/requirements.txt
/tmp/littlegraph-python-driver/bin/python interop/python/smoke.py
```

Set `LITTLEGRAPH_BOLT_URI` to use a different address. Both direct
`bolt://127.0.0.1:7687` and single-server routing through
`neo4j://127.0.0.1:7687` are supported. Without additional environment
variables, an individual suite uses the driver's explicit `none`
authentication token; Python driver's `auth=None` sends an empty token and
does not satisfy littlegraph's explicit no-auth contract. Set
`LITTLEGRAPH_BOLT_USER` and `LITTLEGRAPH_BOLT_PASSWORD` to make an individual
suite use Basic Auth against a server started with matching
`--bolt-auth-file` credentials.

The pinned suites use Neo4j JavaScript driver 6.2.0, Java driver 6.0.1, and
Python driver 6.2.0. Each suite covers parameterized queries, result paging,
node and relationship decoding with element identities, managed and explicit
transactions, rollback, reset after failure, and concurrent sessions.
