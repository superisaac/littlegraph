# User Friends Example

`graph.cyp` creates four users and their `FRIEND` relationships.

From the repository root, import it into a new writable store:

```bash
cargo run -- examples/user-friends/friends -c examples/user-friends/graph.cyp
```

If `examples/user-friends/friends` does not exist or is empty, littlegraph
initializes it automatically. The command executes every Cypher statement and
then exits.

Open the same store in the writable console:

```bash
cargo run -- examples/user-friends/friends
```

Example query:

```cypher
MATCH (u:User)-[:FRIEND]->(friend:User)
RETURN u.name, friend.name
ORDER BY u.name, friend.name;
```

The script can also be provided through standard input:

```bash
cargo run -- examples/user-friends/friends -c - < examples/user-friends/graph.cyp
```
