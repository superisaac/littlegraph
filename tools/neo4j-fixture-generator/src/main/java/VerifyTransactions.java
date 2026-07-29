import java.nio.file.Path;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;

public final class VerifyTransactions {
    public static void main(String[] args) {
        var home = Path.of(args[0]);
        var management = new DatabaseManagementServiceBuilder(home).build();
        try {
            var database = management.database(GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
            try (var tx = database.beginTx()) {
                var alice = tx.findNode(Label.label("Person"), "name", "Alice");
                require(alice != null, "Alice node is missing");
                require(alice.getProperty("transaction_marker").equals(1L),
                        "committed marker is incorrect");
                require(alice.getProperty("transaction_second").equals(2L),
                        "second committed property is incorrect");
                require(alice.getProperty("bio").equals("b".repeat(500)),
                        "dynamic property is incorrect");

                var created = tx.findNode(Label.label("LittlegraphTransaction"), "step", 2L);
                require(created != null, "transaction-created node is missing");
                var relationship = alice.getRelationships(
                                Direction.OUTGOING, RelationshipType.withName("LITTLEGRAPH_TX"))
                        .stream()
                        .filter(candidate -> candidate.getEndNode().equals(created))
                        .findFirst()
                        .orElseThrow(() -> new IllegalStateException(
                                "transaction-created relationship is missing"));
                require(relationship.getProperty("stage").equals(2L),
                        "relationship property is incorrect");
                tx.commit();
            }
        } finally {
            management.shutdown();
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
