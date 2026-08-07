# User Friends Example

`graph.cyp` creates four users and their `FRIEND` relationships.

From the repository root, import it into a new writable store:

```bash
cargo run -p littlegraph -- load examples/user-friends/friends examples/user-friends/graph.cyp
```

If `examples/user-friends/friends` does not exist or is empty, littlegraph
initializes it automatically. `load` runs every Cypher statement in one
transaction, so the import is committed atomically only after the entire file
succeeds.

Open the same store in the writable console:

```bash
cargo run -p littlegraph -- repl examples/user-friends/friends
```

Example query:

```cypher
MATCH (u:User)-[:FRIEND]->(friend:User)
RETURN u.name, friend.name
ORDER BY u.name, friend.name;
```

If any statement fails, `load` rolls back the entire import and returns a
failing process exit status.
