package org.littlegraph.interop;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.neo4j.driver.AuthTokens;
import org.neo4j.driver.Config;
import org.neo4j.driver.Driver;
import org.neo4j.driver.GraphDatabase;
import org.neo4j.driver.Record;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Transaction;
import org.neo4j.driver.Values;

public final class Smoke {
    private Smoke() {}

    public static void main(String[] args) {
        var uri = System.getenv().getOrDefault(
                "LITTLEGRAPH_BOLT_URI", "bolt://127.0.0.1:7687");
        var config = Config.builder().withoutEncryption().build();
        var username = System.getenv("LITTLEGRAPH_BOLT_USER");
        var auth = username == null
                ? AuthTokens.none()
                : AuthTokens.basic(username, System.getenv("LITTLEGRAPH_BOLT_PASSWORD"));

        try (Driver driver = GraphDatabase.driver(uri, auth, config)) {
            driver.verifyConnectivity();
            runSessionChecks(driver);
            runConcurrentChecks(driver);
            verifyRollback(driver);
        }

        System.out.println("neo4j-java 6.0.1 interoperability passed");
    }

    private static void runSessionChecks(Driver driver) {
        var sessionConfig = SessionConfig.builder().withFetchSize(2).build();
        try (Session session = driver.session(sessionConfig)) {
            session.run(
                            "MATCH (:JavaGraph)-[r:JAVA_DRIVER_EDGE]->(:JavaGraph) DELETE r")
                    .consume();
            session.run("MATCH (n:JavaGraph) DELETE n").consume();
            session.run("MATCH (n:JavaDriver) DELETE n").consume();
            var parameter = session.run(
                            "RETURN $value AS value", Values.parameters("value", 42))
                    .single()
                    .get("value")
                    .asInt();
            require(parameter == 42, "parameter round trip failed");

            var values = session.run("UNWIND [1, 2, 3, 4, 5] AS value RETURN value").list(
                    record -> record.get("value").asInt());
            require(values.equals(List.of(1, 2, 3, 4, 5)), "paging failed: " + values);

            session.run("CREATE (:JavaGraph {name: 'start'})").consume();
            session.run("CREATE (:JavaGraph {name: 'end'})").consume();
            session.run(
                            "MATCH (a:JavaGraph {name: 'start'}), "
                                    + "(b:JavaGraph {name: 'end'}) "
                                    + "CREATE (a)-[:JAVA_DRIVER_EDGE {weight: 7}]->(b)")
                    .consume();
            var graphRecord = session.run(
                            "MATCH (a:JavaGraph {name: 'start'})-"
                                    + "[r:JAVA_DRIVER_EDGE]->"
                                    + "(b:JavaGraph {name: 'end'}) RETURN a, r, b")
                    .single();
            var start = graphRecord.get("a").asNode();
            var relationship = graphRecord.get("r").asRelationship();
            var end = graphRecord.get("b").asNode();
            require(start.hasLabel("JavaGraph"), "node label decoding failed");
            require(start.get("name").asString().equals("start"), "start node property failed");
            require(end.get("name").asString().equals("end"), "end node property failed");
            require(relationship.type().equals("JAVA_DRIVER_EDGE"), "relationship type failed");
            require(relationship.get("weight").asInt() == 7, "relationship property failed");
            require(!start.elementId().isEmpty(), "node element ID is empty");
            require(!relationship.elementId().isEmpty(), "relationship element ID is empty");
            require(
                    relationship.startNodeElementId().equals(start.elementId()),
                    "relationship start element ID failed");
            require(
                    relationship.endNodeElementId().equals(end.elementId()),
                    "relationship end element ID failed");

            var created = session.executeWrite(tx -> tx.run(
                            "CREATE (n:JavaDriver {name: $name}) RETURN n.name AS name",
                            Values.parameters("name", "committed"))
                    .single()
                    .get("name")
                    .asString());
            require(created.equals("committed"), "managed transaction failed");

            try (Transaction tx = session.beginTransaction()) {
                tx.run("CREATE (:JavaDriver {name: 'rolled-back'})").consume();
                tx.rollback();
            }

            try {
                session.run("definitely not Cypher").consume();
            } catch (RuntimeException ignored) {
                // The next RUN makes the driver RESET the failed connection.
            }
            var recovered = session.run("RETURN 7 AS value").single().get("value").asInt();
            require(recovered == 7, "reset recovery failed");
        }
    }

    private static void runConcurrentChecks(Driver driver) {
        var futures = new ArrayList<CompletableFuture<Integer>>();
        for (int value = 0; value < 8; value++) {
            int expected = value;
            futures.add(CompletableFuture.supplyAsync(() -> {
                try (Session session = driver.session()) {
                    return session.run(
                                    "RETURN $value AS value",
                                    Values.parameters("value", expected))
                            .single()
                            .get("value")
                            .asInt();
                }
            }));
        }
        for (int index = 0; index < futures.size(); index++) {
            require(futures.get(index).join() == index, "concurrent query failed");
        }
    }

    private static void verifyRollback(Driver driver) {
        try (Session session = driver.session()) {
            List<Record> records = session.run(
                            "MATCH (n:JavaDriver) RETURN n.name AS name ORDER BY name")
                    .list();
            var names = records.stream()
                    .map(record -> record.get("name").asString())
                    .toList();
            require(names.equals(List.of("committed")), "rollback verification failed: " + names);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new IllegalStateException(message);
        }
    }
}
