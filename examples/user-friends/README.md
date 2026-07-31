# User Friends Example

`graph.cyp` creates four users and their `FRIEND` relationships.

From the repository root, import it into a new writable store:

```bash
cargo run -p littlegraph -- load examples/user-friends/friends examples/user-friends/graph.cyp
```

If `examples/user-friends/friends` does not exist or is empty, littlegraph
initializes it automatically. The script wraps the import in `:begin` and
`:commit`, so every Cypher statement is committed atomically before the
process exits.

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

To discard an explicit script transaction, end it with `:rollback` instead of
`:commit`. Reaching end of input without either directive also rolls the
transaction back and returns a failing process exit status.
