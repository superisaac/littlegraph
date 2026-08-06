import java.nio.file.Path;
import java.util.concurrent.TimeUnit;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;
import org.neo4j.graphdb.Label;
import org.neo4j.graphdb.RelationshipType;
import org.neo4j.graphdb.schema.IndexDefinition;
import org.neo4j.graphdb.schema.IndexType;

public final class GenerateFixture {
    public static void main(String[] args) {
        var home = Path.of(args[0]);
        var format = args[1];
        var spillCapacityNodes = args.length >= 3 ? Integer.parseInt(args[2]) : 0;
        var spillPayloadBytes = args.length >= 4 ? Integer.parseInt(args[3]) : 4096;
        var retainSpillCapacityNodes = args.length >= 5 && Boolean.parseBoolean(args[4]);
        var retainSchemaRules = args.length >= 6 && Boolean.parseBoolean(args[5]);
        if (spillCapacityNodes < 0 || spillPayloadBytes <= 27) {
            throw new IllegalArgumentException(
                    "spill capacity nodes must be non-negative and payload bytes must exceed 27");
        }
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
            if (spillCapacityNodes > 0) {
                var payload = "x".repeat(spillPayloadBytes);
                try (var tx = database.beginTx()) {
                    for (int i = 0; i < spillCapacityNodes; i++) {
                        var node = tx.createNode(Label.label("LittlegraphSpillCapacity"));
                        node.setProperty("ordinal", i);
                        node.setProperty("payload", payload);
                    }
                    tx.commit();
                }
                if (!retainSpillCapacityNodes) {
                    try (var tx = database.beginTx();
                            var nodes = tx.findNodes(Label.label("LittlegraphSpillCapacity"))) {
                        while (nodes.hasNext()) {
                            nodes.next().delete();
                        }
                        tx.commit();
                    }
                }
            }
            try (var tx = database.beginTx()) {
                var alice = tx.createNode(Label.label("Person"), Label.label("Admin"));
                alice.setProperty("name", "Alice");
                alice.setProperty("email", "alice@example.com");
                alice.setProperty("age", 42L);
                alice.setProperty("active", true);
                alice.setProperty("score", 9.5d);
                alice.setProperty("byteValue", (byte) 7);
                alice.setProperty("shortValue", (short) 300);
                alice.setProperty("integerValue", 70000);
                alice.setProperty("charValue", 'G');
                alice.setProperty("floatValue", 1.25f);
                alice.setProperty("bio", "dynamic-" + "x".repeat(300));
                alice.setProperty("emptyBooleans", new boolean[0]);
                alice.setProperty("emptyBytes", new byte[0]);
                alice.setProperty("emptyShorts", new short[0]);
                alice.setProperty("emptyIntegers", new int[0]);
                alice.setProperty("emptyLongs", new long[0]);
                alice.setProperty("emptyFloats", new float[0]);
                alice.setProperty("emptyDoubles", new double[0]);
                alice.setProperty("emptyChars", new char[0]);
                alice.setProperty("emptyStrings", new String[0]);
                alice.setProperty("booleans", new boolean[] {true, false});
                var bytes = new byte[100];
                java.util.Arrays.fill(bytes, (byte) 7);
                alice.setProperty("bytes", bytes);
                var shorts = new short[70];
                java.util.Arrays.fill(shorts, (short) 300);
                alice.setProperty("shorts", shorts);
                var integers = new int[70];
                java.util.Arrays.fill(integers, 70000);
                alice.setProperty("integers", integers);
                var chars = new char[70];
                java.util.Arrays.fill(chars, 'G');
                alice.setProperty("chars", chars);
                var floats = new float[20];
                java.util.Arrays.fill(floats, 1.25f);
                alice.setProperty("floats", floats);
                alice.setProperty("doubles", new double[] {1.25d, -2.5d});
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
                    target.setProperty("index", (long) i);
                    var relationship = alice.createRelationshipTo(
                            target, RelationshipType.withName("KNOWS"));
                    relationship.setProperty("since", 2000L + i);
                }
                var self = alice.createRelationshipTo(alice, RelationshipType.withName("SELF"));
                self.setProperty("note", "loop");
                self.setProperty("byteValue", (byte) 7);
                self.setProperty("floatValue", 1.25f);
                self.setProperty("integers", integers);
                tx.commit();
            }
            if (retainSchemaRules) {
                try (var tx = database.beginTx()) {
                    tx.schema()
                            .indexFor(Label.label("Person"))
                            .on("name")
                            .on("age")
                            .withName("person_name_age")
                            .create();
                    tx.schema()
                            .constraintFor(Label.label("Person"))
                            .assertPropertyIsUnique("email")
                            .withName("person_email")
                            .create();
                    tx.schema()
                            .constraintFor(Label.label("Person"))
                            .assertPropertyIsUnique("name")
                            .assertPropertyIsUnique("score")
                            .withName("person_name_score_unique")
                            .create();
                    tx.schema()
                            .indexFor(Label.label("Person"))
                            .on("bio")
                            .withIndexType(IndexType.TEXT)
                            .withName("person_bio_text")
                            .create();
                    tx.schema()
                            .indexFor(Label.label("Person"))
                            .on("score")
                            .withIndexType(IndexType.POINT)
                            .withName("person_score_point")
                            .create();
                    tx.schema()
                            .indexFor(Label.label("Person"))
                            .on("bio")
                            .withIndexType(IndexType.FULLTEXT)
                            .withName("person_bio_fulltext")
                            .create();
                    tx.schema()
                            .indexFor(Label.label("SchemaOnlyLabel"))
                            .on("schema_only_node_property")
                            .withName("schema_only_node")
                            .create();
                    tx.schema()
                            .indexFor(RelationshipType.withName("SCHEMA_ONLY_REL"))
                            .on("schema_only_relationship_property")
                            .withName("schema_only_relationship")
                            .create();
                    tx.commit();
                }
                try (var tx = database.beginTx()) {
                    tx.schema().awaitIndexesOnline(1, TimeUnit.MINUTES);
                    tx.commit();
                }
            } else {
                try (var tx = database.beginTx()) {
                    for (IndexDefinition index : tx.schema().getIndexes()) {
                        index.drop();
                    }
                    tx.commit();
                }
            }
            ProcedureGolden.write(database, home.resolve("procedure-golden.json"));
        } finally {
            management.shutdown();
        }
    }
}
