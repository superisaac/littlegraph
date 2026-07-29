import java.nio.file.Path;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.schema.IndexDefinition;

public final class GenerateFixture {
    public static void main(String[] args) {
        var home = Path.of(args[0]);
        var format = args[1];
        var management = new DatabaseManagementServiceBuilder(home)
                .setConfig(GraphDatabaseSettings.db_format, format)
                .build();
        try {
            var database = management.database(GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
            try (var tx = database.beginTx()) {
                for (IndexDefinition index : tx.schema().getIndexes()) {
                    index.drop();
                }
                tx.commit();
            }
            try (var tx = database.beginTx()) {
                var alice = tx.createNode(Label.label("Person"), Label.label("Admin"));
                alice.setProperty("name", "Alice");
                alice.setProperty("age", 42L);
                alice.setProperty("active", true);
                alice.setProperty("score", 9.5d);
                alice.setProperty("bio", "dynamic-" + "x".repeat(300));
                alice.setProperty("numbers", new long[] {1, 2, 3, 1L << 40});
                alice.setProperty("tags", new String[] {"graph", "database", "neo4j"});

                var manyLabels = new Label[20];
                for (int i = 0; i < manyLabels.length; i++) {
                    manyLabels[i] = Label.label("Label" + i);
                }
                var labeled = tx.createNode(manyLabels);
                labeled.setProperty("name", "ManyLabels");

                for (int i = 0; i < 60; i++) {
                    var target = tx.createNode(Label.label("Target"));
                    target.setProperty("index", i);
                    var relationship = alice.createRelationshipTo(
                            target, RelationshipType.withName("KNOWS"));
                    relationship.setProperty("since", 2000 + i);
                }
                var self = alice.createRelationshipTo(alice, RelationshipType.withName("SELF"));
                self.setProperty("note", "loop");
                tx.commit();
            }
            try (var tx = database.beginTx()) {
                for (IndexDefinition index : tx.schema().getIndexes()) {
                    index.drop();
                }
                tx.commit();
            }
        } finally {
            management.shutdown();
        }
    }
}
