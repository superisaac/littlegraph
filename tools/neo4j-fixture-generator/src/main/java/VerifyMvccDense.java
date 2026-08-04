import java.nio.file.Path;
import java.util.Set;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;
import org.neo4j.graphdb.Direction;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;

public final class VerifyMvccDense {
    public static void main(String[] args) {
        var home = Path.of(args[0]);
        var management = new DatabaseManagementServiceBuilder(home).build();
        try {
            var database = management.database(GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
            try (var tx = database.beginTx()) {
                var alice = tx.findNode(Label.label("Person"), "name", "Alice");
                require(alice != null, "Alice node is missing");
                var deletedTargets = Set.of(5L, 40L);
                var remaining = 0;
                for (var relationship : alice.getRelationships(
                        Direction.OUTGOING, RelationshipType.withName("KNOWS"))) {
                    var targetIndex = ((Number)
                                    relationship.getEndNode().getProperty("index"))
                            .longValue();
                    require(
                            !deletedTargets.contains(targetIndex),
                            "deleted relationship to target " + targetIndex + " is still present");
                    remaining++;
                }
                require(
                        remaining == 58,
                        "expected 58 remaining KNOWS relationships, found " + remaining);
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
