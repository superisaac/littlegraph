import neo4j from "neo4j-driver";

const uri = process.env.LITTLEGRAPH_BOLT_URI ?? "bolt://127.0.0.1:7687";
const auth = process.env.LITTLEGRAPH_BOLT_USER === undefined
  ? neo4j.auth.none()
  : neo4j.auth.basic(
      process.env.LITTLEGRAPH_BOLT_USER,
      process.env.LITTLEGRAPH_BOLT_PASSWORD,
    );
const driver = neo4j.driver(uri, auth, {
  encrypted: "ENCRYPTION_OFF",
});

try {
  await driver.verifyConnectivity();

  const session = driver.session({ fetchSize: 2 });
  try {
    await session.run(
      "MATCH (:JavaScriptGraph)-[r:JAVASCRIPT_DRIVER_EDGE]->(:JavaScriptGraph) DELETE r",
    );
    await session.run("MATCH (n:JavaScriptGraph) DELETE n");
    await session.run("MATCH (n:JavaScriptDriver) DELETE n");
    const parameterResult = await session.run(
      "RETURN $value AS value",
      { value: neo4j.int(42) },
    );
    if (parameterResult.records[0].get("value").toNumber() !== 42) {
      throw new Error("parameter round trip failed");
    }

    const pagedResult = await session.run(
      "UNWIND [1, 2, 3, 4, 5] AS value RETURN value",
    );
    const values = pagedResult.records.map((record) =>
      record.get("value").toNumber(),
    );
    if (values.join(",") !== "1,2,3,4,5") {
      throw new Error(`unexpected paged values: ${values}`);
    }

    await session.run("CREATE (:JavaScriptGraph {name: 'start'})");
    await session.run("CREATE (:JavaScriptGraph {name: 'end'})");
    await session.run(
      "MATCH (a:JavaScriptGraph {name: 'start'}), " +
        "(b:JavaScriptGraph {name: 'end'}) " +
        "CREATE (a)-[:JAVASCRIPT_DRIVER_EDGE {weight: 7}]->(b)",
    );
    const graphRecord = (
      await session.run(
        "MATCH (a:JavaScriptGraph {name: 'start'})-" +
          "[r:JAVASCRIPT_DRIVER_EDGE]->" +
          "(b:JavaScriptGraph {name: 'end'}) RETURN a, r, b",
      )
    ).records[0];
    const start = graphRecord.get("a");
    const relationship = graphRecord.get("r");
    const end = graphRecord.get("b");
    if (!neo4j.isNode(start) || !neo4j.isNode(end)) {
      throw new Error("node decoding failed");
    }
    if (!neo4j.isRelationship(relationship)) {
      throw new Error("relationship decoding failed");
    }
    if (
      !start.labels.includes("JavaScriptGraph") ||
      start.properties.name !== "start" ||
      end.properties.name !== "end" ||
      relationship.type !== "JAVASCRIPT_DRIVER_EDGE" ||
      relationship.properties.weight.toNumber() !== 7 ||
      !start.elementId ||
      !relationship.elementId ||
      relationship.startNodeElementId !== start.elementId ||
      relationship.endNodeElementId !== end.elementId
    ) {
      throw new Error("graph entity identity or properties failed");
    }

    const created = await session.executeWrite((tx) =>
      tx.run(
        "CREATE (n:JavaScriptDriver {name: $name}) RETURN n.name AS name",
        { name: "committed" },
      ),
    );
    if (created.records[0].get("name") !== "committed") {
      throw new Error("managed transaction failed");
    }

    const tx = session.beginTransaction();
    await tx.run("CREATE (:JavaScriptDriver {name: 'rolled-back'})");
    await tx.rollback();

    try {
      await session.run("definitely not Cypher");
    } catch {
      // The next RUN makes the driver issue RESET before reusing the connection.
    }
    const recovered = await session.run("RETURN 7 AS value");
    if (recovered.records[0].get("value").toNumber() !== 7) {
      throw new Error("reset recovery failed");
    }
  } finally {
    await session.close();
  }

  const concurrent = await Promise.all(
    Array.from({ length: 8 }, async (_, value) => {
      const session = driver.session();
      try {
        const result = await session.run("RETURN $value AS value", {
          value: neo4j.int(value),
        });
        return result.records[0].get("value").toNumber();
      } finally {
        await session.close();
      }
    }),
  );
  if (concurrent.some((value, index) => value !== index)) {
    throw new Error(`unexpected concurrent values: ${concurrent}`);
  }

  const verifySession = driver.session();
  try {
    const result = await verifySession.run(
      "MATCH (n:JavaScriptDriver) RETURN n.name AS name ORDER BY name",
    );
    const names = result.records.map((record) => record.get("name"));
    if (names.join(",") !== "committed") {
      throw new Error(`rollback verification failed: ${names}`);
    }
  } finally {
    await verifySession.close();
  }
} finally {
  await driver.close();
}

console.log("neo4j-javascript 6.2.0 interoperability passed");
