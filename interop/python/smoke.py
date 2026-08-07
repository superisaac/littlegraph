from concurrent.futures import ThreadPoolExecutor
import os

from neo4j import Auth, GraphDatabase
from neo4j.graph import Node, Relationship


uri = os.environ.get("LITTLEGRAPH_BOLT_URI", "bolt://127.0.0.1:7687")
username = os.environ.get("LITTLEGRAPH_BOLT_USER")
password = os.environ.get("LITTLEGRAPH_BOLT_PASSWORD")
auth = (username, password) if username is not None else Auth("none", None, None)
driver = GraphDatabase.driver(
    uri,
    auth=auth,
    encrypted=False,
)
driver.verify_connectivity()

with driver.session(fetch_size=2) as session:
    session.run(
        "MATCH (:PythonGraph)-[r:PYTHON_DRIVER_EDGE]->(:PythonGraph) "
        "DELETE r"
    ).consume()
    session.run("MATCH (n:PythonGraph) DELETE n").consume()
    session.run("MATCH (n:PythonDriver) DELETE n").consume()
    record = session.run("RETURN $value AS value", value=42).single(strict=True)
    assert record["value"] == 42

    values = [
        record["value"]
        for record in session.run(
            "UNWIND [1, 2, 3, 4, 5] AS value RETURN value"
        )
    ]
    assert values == [1, 2, 3, 4, 5]

    session.run("CREATE (:PythonGraph {name: 'start'})").consume()
    session.run("CREATE (:PythonGraph {name: 'end'})").consume()
    session.run(
        "MATCH (a:PythonGraph {name: 'start'}), "
        "(b:PythonGraph {name: 'end'}) "
        "CREATE (a)-[:PYTHON_DRIVER_EDGE {weight: 7}]->(b)"
    ).consume()
    graph_record = session.run(
        "MATCH (a:PythonGraph {name: 'start'})-"
        "[r:PYTHON_DRIVER_EDGE]->"
        "(b:PythonGraph {name: 'end'}) RETURN a, r, b"
    ).single(strict=True)
    start = graph_record["a"]
    relationship = graph_record["r"]
    end = graph_record["b"]
    assert isinstance(start, Node)
    assert isinstance(end, Node)
    assert isinstance(relationship, Relationship)
    assert "PythonGraph" in start.labels
    assert start["name"] == "start"
    assert end["name"] == "end"
    assert relationship.type == "PYTHON_DRIVER_EDGE"
    assert relationship["weight"] == 7
    assert start.element_id
    assert relationship.element_id
    assert relationship.start_node.element_id == start.element_id
    assert relationship.end_node.element_id == end.element_id

    def create(tx, name):
        return tx.run(
            "CREATE (n:PythonDriver {name: $name}) RETURN n.name",
            name=name,
        ).single()[0]

    assert session.execute_write(create, "committed") == "committed"

    tx = session.begin_transaction()
    tx.run("CREATE (:PythonDriver {name: 'rolled-back'})").consume()
    tx.rollback()

    try:
        session.run("definitely not Cypher").consume()
    except Exception:
        pass
    assert session.run("RETURN 7 AS value").single()["value"] == 7


def query(value):
    with driver.session() as session:
        return session.run(
            "RETURN $value AS value", value=value
        ).single()["value"]


with ThreadPoolExecutor(max_workers=4) as pool:
    assert list(pool.map(query, range(8))) == list(range(8))

with driver.session() as session:
    names = [
        record["name"]
        for record in session.run(
            "MATCH (n:PythonDriver) "
            "RETURN n.name AS name ORDER BY name"
        )
    ]
    assert names == ["committed"]

driver.close()
print("neo4j-python 6.2.0 interoperability passed")
