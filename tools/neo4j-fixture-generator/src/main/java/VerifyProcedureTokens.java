import java.nio.file.Path;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementServiceBuilder;

public final class VerifyProcedureTokens {
    private static final String LABEL = "LittlegraphProcedureLabel";
    private static final String RELATIONSHIP_TYPE = "LITTLEGRAPH_PROCEDURE_REL";
    private static final String PROPERTY_KEY = "littlegraphProcedureProperty";

    public static void main(String[] args) {
        var home = Path.of(args[0]);
        var management = new DatabaseManagementServiceBuilder(home).build();
        try {
            var database = management.database(GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
            try (var tx = database.beginTx()) {
                try (var result = tx.execute("CALL db.createLabel('" + LABEL + "')")) {
                    require(result.columns().isEmpty(), "void procedure unexpectedly returned columns");
                    require(!result.hasNext(), "void procedure unexpectedly returned a row");
                }
                try (var result = tx.execute(
                        "CALL db.createProperty('" + PROPERTY_KEY + "') RETURN 1 AS value")) {
                    require(
                            result.columns().equals(java.util.List.of("value")),
                            "projected columns are incorrect");
                    require(result.hasNext(), "void procedure did not preserve the input row for RETURN");
                    require(result.next().get("value").equals(1L), "projected value is incorrect");
                    require(!result.hasNext(), "void procedure projection returned multiple rows");
                }
                require(
                        contains(tx.getAllLabels(), label -> label.name().equals(LABEL)),
                        "littlegraph-created label token is missing");
                require(
                        contains(
                                tx.getAllRelationshipTypes(),
                                relationshipType -> relationshipType.name().equals(RELATIONSHIP_TYPE)),
                        "littlegraph-created relationship-type token is missing");
                require(
                        contains(tx.getAllPropertyKeys(), PROPERTY_KEY::equals),
                        "littlegraph-created property-key token is missing");
                tx.commit();
            }

            var labels = database.executeTransactionally(
                    "CALL db.labels() YIELD label RETURN collect(label) AS names",
                    java.util.Map.of(),
                    result -> (java.util.List<?>) result.next().get("names"));
            var relationshipTypes = database.executeTransactionally(
                    "CALL db.relationshipTypes() YIELD relationshipType RETURN collect(relationshipType) AS names",
                    java.util.Map.of(),
                    result -> (java.util.List<?>) result.next().get("names"));
            var propertyKeys = database.executeTransactionally(
                    "CALL db.propertyKeys() YIELD propertyKey RETURN collect(propertyKey) AS names",
                    java.util.Map.of(),
                    result -> (java.util.List<?>) result.next().get("names"));
            require(!labels.contains(LABEL), "unused label unexpectedly appears in db.labels");
            require(
                    !relationshipTypes.contains(RELATIONSHIP_TYPE),
                    "unused relationship type unexpectedly appears in db.relationshipTypes");
            require(propertyKeys.contains(PROPERTY_KEY), "property key is missing from db.propertyKeys");
        } finally {
            management.shutdown();
        }
    }

    private static <T> boolean contains(Iterable<T> values, java.util.function.Predicate<T> predicate) {
        for (var value : values) {
            if (predicate.test(value)) {
                return true;
            }
        }
        return false;
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
