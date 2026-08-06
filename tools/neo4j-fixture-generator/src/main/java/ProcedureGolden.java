import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.lang.reflect.Array;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Relationship;

final class ProcedureGolden {
    private static final List<String> PROCEDURES = List.of(
            "db.ping",
            "db.labels",
            "db.relationshipTypes",
            "db.propertyKeys",
            "db.schema.nodeTypeProperties",
            "db.schema.relTypeProperties",
            "db.info");
    private static final Map<String, String> REJECTED_QUERIES = rejectedQueries();

    private ProcedureGolden() {}

    static void write(GraphDatabaseService database, Path output) {
        var procedures = new LinkedHashMap<String, ProcedureResult>();
        for (var procedure : PROCEDURES) {
            procedures.put(procedure, execute(database, procedure));
        }
        procedures.put("db.schema.visualization", visualization(database));
        REJECTED_QUERIES.forEach((name, query) -> assertRejected(database, name, query));

        var mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);
        try {
            mapper.writeValue(output.toFile(), new GoldenFile(2, procedures, REJECTED_QUERIES));
        } catch (IOException error) {
            throw new IllegalStateException("failed to write procedure golden " + output, error);
        }
    }

    private static Map<String, String> rejectedQueries() {
        var queries = new LinkedHashMap<String, String>();
        queries.put("pingTooManyArguments", "CALL db.ping(1)");
        queries.put("labelsTooManyArguments", "CALL db.labels('unexpected')");
        queries.put("unknownYield", "CALL db.ping() YIELD missing RETURN missing");
        queries.put(
                "duplicateYieldBinding",
                "CALL db.ping() YIELD success AS value, success AS value RETURN value");
        queries.put("caseSensitiveName", "CALL DB.PING()");
        queries.put("unknownProcedure", "CALL db.littlegraphMissing()");
        return Collections.unmodifiableMap(queries);
    }

    private static void assertRejected(GraphDatabaseService database, String name, String query) {
        try {
            database.executeTransactionally(query);
        } catch (RuntimeException expected) {
            return;
        }
        throw new IllegalStateException("Neo4j accepted rejected procedure case " + name + ": " + query);
    }

    private static ProcedureResult execute(GraphDatabaseService database, String procedure) {
        var result = database.executeTransactionally(
                "CALL " + procedure + "()",
                Map.of(),
                queryResult -> {
                    var columns = List.copyOf(queryResult.columns());
                    var rows = new ArrayList<List<Object>>();
                    while (queryResult.hasNext()) {
                        var record = queryResult.next();
                        var row = new ArrayList<Object>(columns.size());
                        for (var column : columns) {
                            row.add(normalize(record.get(column)));
                        }
                        rows.add(row);
                    }
                    return new ProcedureResult(columns, rows);
                });
        if (procedure.equals("db.schema.nodeTypeProperties")) {
            result.rows().sort(rowComparator(0, 2));
        } else if (procedure.equals("db.schema.relTypeProperties")) {
            result.rows().sort(rowComparator(0, 1));
        }
        return result;
    }

    private static ProcedureResult visualization(GraphDatabaseService database) {
        return database.executeTransactionally(
                "CALL db.schema.visualization()",
                Map.of(),
                queryResult -> {
                    var columns = List.copyOf(queryResult.columns());
                    var record = queryResult.next();
                    var nodes = ((List<?>) record.get("nodes"))
                            .stream()
                                    .map(Node.class::cast)
                                    .map(ProcedureGolden::normalizeNode)
                                    .sorted(Comparator.comparing(node -> (String) node.get("name")))
                                    .toList();
                    var relationships = ((List<?>) record.get("relationships"))
                            .stream()
                                    .map(Relationship.class::cast)
                                    .map(ProcedureGolden::normalizeRelationship)
                                    .sorted(Comparator.comparing(ProcedureGolden::relationshipKey))
                                    .toList();
                    if (queryResult.hasNext()) {
                        throw new IllegalStateException("db.schema.visualization returned multiple rows");
                    }
                    return new ProcedureResult(columns, List.of(List.of(nodes, relationships)));
                });
    }

    private static Map<String, Object> normalizeNode(Node node) {
        var labels = new ArrayList<String>();
        node.getLabels().forEach(label -> labels.add(label.name()));
        labels.sort(String::compareTo);
        var result = new LinkedHashMap<String, Object>();
        result.put("name", nodeName(node));
        result.put("labels", labels);
        var properties = new TreeMap<String, Object>();
        node.getAllProperties().forEach((key, value) -> {
            var normalized = normalize(value);
            if ((key.equals("indexes") || key.equals("constraints")) && normalized instanceof List<?> list) {
                normalized = list.stream().map(Object::toString).sorted().toList();
            }
            properties.put(key, normalized);
        });
        result.put("properties", properties);
        return result;
    }

    private static Map<String, Object> normalizeRelationship(Relationship relationship) {
        var result = new LinkedHashMap<String, Object>();
        result.put("type", relationship.getType().name());
        result.put("start", nodeName(relationship.getStartNode()));
        result.put("end", nodeName(relationship.getEndNode()));
        result.put("properties", normalize(relationship.getAllProperties()));
        return result;
    }

    private static String nodeName(Node node) {
        var labels = node.getLabels().iterator();
        if (!labels.hasNext()) {
            throw new IllegalStateException("schema visualization node has no label");
        }
        var name = labels.next().name();
        if (labels.hasNext()) {
            throw new IllegalStateException("schema visualization node has multiple labels");
        }
        return name;
    }

    private static String relationshipKey(Map<String, Object> relationship) {
        return relationship.get("type") + "\0" + relationship.get("start") + "\0" + relationship.get("end");
    }

    private static Comparator<List<Object>> rowComparator(int entityIndex, int propertyIndex) {
        return Comparator.comparing((List<Object> row) -> row.get(entityIndex).toString())
                .thenComparing(row -> row.get(propertyIndex).toString());
    }

    private static Object normalize(Object value) {
        if (value == null || value instanceof String || value instanceof Number || value instanceof Boolean) {
            return value;
        }
        if (value instanceof Map<?, ?> map) {
            var normalized = new TreeMap<String, Object>();
            map.forEach((key, entry) -> normalized.put(key.toString(), normalize(entry)));
            return normalized;
        }
        if (value instanceof Iterable<?> values) {
            var normalized = new ArrayList<>();
            values.forEach(entry -> normalized.add(normalize(entry)));
            return normalized;
        }
        if (value.getClass().isArray()) {
            var normalized = new ArrayList<>();
            for (int index = 0; index < Array.getLength(value); index++) {
                normalized.add(normalize(Array.get(value, index)));
            }
            return normalized;
        }
        throw new IllegalArgumentException("unsupported procedure value " + value.getClass().getName());
    }

    private record GoldenFile(
            int version,
            Map<String, ProcedureResult> procedures,
            Map<String, String> rejectedQueries) {}

    private record ProcedureResult(List<String> columns, List<List<Object>> rows) {}
}
