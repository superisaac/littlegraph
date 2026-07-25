use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use littlegraph::{Graph, NodeValue, Params, Record, RelationshipValue, Value};
use tempfile::TempDir;

#[test]
fn enabled_opencypher_compat_scenarios_pass() {
    let scenarios = [
        Scenario {
            name: "Match node by label and property",
            query: "MATCH (n:User {name: 'Alice'}) RETURN n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Traverse typed outgoing relationship",
            query: "MATCH (a:User {name: 'Alice'})-[:FRIEND]->(b:User) RETURN b.name",
            expected_columns: &["b.name"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "Match comma-separated patterns",
            query: "MATCH (a:User {name: 'Alice'}), (b:User {name: 'Bob'}) RETURN a.name, b.name",
            expected_columns: &["a.name", "b.name"],
            expected_rows: vec![vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ]],
        },
        Scenario {
            name: "Bind path with anonymous nodes and relationships",
            query: "MATCH p = (:User {name: 'Alice'})-[:FRIEND]->(:User) RETURN length(p)",
            expected_columns: &["length(p)"],
            expected_rows: vec![vec![Value::Integer(1)]],
        },
        Scenario {
            name: "Bind variable-length path",
            query: "MATCH p = (:User {name: 'Alice'})-[:FRIEND*1..2]->(:User {name: 'Carol'}) RETURN length(p)",
            expected_columns: &["length(p)"],
            expected_rows: vec![vec![Value::Integer(2)]],
        },
        Scenario {
            name: "Bind path with variable-length segment",
            query: "MATCH p = (:User {name: 'Alice'})-[:FRIEND]->(:User)-[:FRIEND*1..1]->(:User {name: 'Carol'}) RETURN length(p)",
            expected_columns: &["length(p)"],
            expected_rows: vec![vec![Value::Integer(2)]],
        },
        Scenario {
            name: "Shortest path without path binding",
            query: "MATCH shortestPath((a:User {name: 'Alice'})-[:FRIEND*]->(b:User {name: 'Carol'})) RETURN b.name",
            expected_columns: &["b.name"],
            expected_rows: vec![vec![Value::String("Carol".to_string())]],
        },
        Scenario {
            name: "Single-hop shortest path",
            query: "MATCH p = shortestPath((a:User {name: 'Alice'})-[:FRIEND]->(b:User {name: 'Bob'})) RETURN length(p)",
            expected_columns: &["length(p)"],
            expected_rows: vec![vec![Value::Integer(1)]],
        },
        Scenario {
            name: "Single-hop shortest path binds relationship variable",
            query: "MATCH p = shortestPath((a:User {name: 'Alice'})-[r:FRIEND]->(b:User {name: 'Bob'})) RETURN type(r) AS rel_type",
            expected_columns: &["rel_type"],
            expected_rows: vec![vec![Value::String("FRIEND".to_string())]],
        },
        Scenario {
            name: "Multi-segment shortest path",
            query: "MATCH p = shortestPath((:User {name: 'Alice'})-[:FRIEND]->(:User)-[:FRIEND]->(:User {name: 'Carol'})) RETURN length(p)",
            expected_columns: &["length(p)"],
            expected_rows: vec![vec![Value::Integer(2)]],
        },
        Scenario {
            name: "Multi-segment shortest path without path binding",
            query: "MATCH shortestPath((a:User {name: 'Alice'})-[:FRIEND]->(:User)-[:FRIEND]->(b:User {name: 'Carol'})) RETURN b.name",
            expected_columns: &["b.name"],
            expected_rows: vec![vec![Value::String("Carol".to_string())]],
        },
        Scenario {
            name: "Later MATCH property map references earlier property",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: a.name}) RETURN b.name",
            expected_columns: &["b.name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Match chained pattern with anonymous intermediate node",
            query: "MATCH (:User {name: 'Alice'})-[:FRIEND]->()-[:FRIEND]->(c:User) RETURN c.name",
            expected_columns: &["c.name"],
            expected_rows: vec![vec![Value::String("Carol".to_string())]],
        },
        Scenario {
            name: "Filter with bare boolean property",
            query: "MATCH (n:User) WHERE n.active RETURN n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Filter with bare boolean expression",
            query: "MATCH (n:User) WHERE isEmpty([]) RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Filter with XOR predicate",
            query: "MATCH (n:User) WHERE n.name = 'Alice' XOR n.active = false RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
            ],
        },
        Scenario {
            name: "Filter IN with list expression",
            query: "MATCH (n:User) WHERE size(n.name) IN range(3, 5) RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Filter with expression comparison",
            query: "MATCH (n:User) WHERE size(n.name) + 1 >= 6 RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Filter with string expression predicate",
            query: "MATCH (n:User) WHERE toLower(n.name) STARTS WITH 'a' RETURN n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Filter with null expression predicate",
            query: "MATCH (n:User) WHERE head([]) IS NULL RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Order by unprojected scalar literal",
            query: "MATCH (n:User) RETURN n.name ORDER BY 1",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Order by unprojected graph function",
            query: "MATCH (n:User) RETURN n.name ORDER BY elementId(n) DESC",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Carol".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Alice".to_string())],
            ],
        },
        Scenario {
            name: "Distinct order by unprojected graph function",
            query: "MATCH (n:User) RETURN DISTINCT n.name ORDER BY elementId(n) DESC",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Carol".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Alice".to_string())],
            ],
        },
        Scenario {
            name: "Return XOR expression with bare boolean operands",
            query: "MATCH (n:User {name: 'Alice'}) RETURN true XOR true AND false XOR false AS value",
            expected_columns: &["value"],
            expected_rows: vec![vec![Value::Boolean(true)]],
        },
        Scenario {
            name: "Return unary arithmetic expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN -size(n.name) AS negative_size, +size(n.name) AS positive_size",
            expected_columns: &["negative_size", "positive_size"],
            expected_rows: vec![vec![Value::Integer(-5), Value::Integer(5)]],
        },
        Scenario {
            name: "Filter with relationship pattern predicate",
            query: "MATCH (a:User), (b:User) WHERE (a)-[:FRIEND]->(b) RETURN a.name, b.name",
            expected_columns: &["a.name", "b.name"],
            expected_rows: vec![
                vec![
                    Value::String("Alice".to_string()),
                    Value::String("Bob".to_string()),
                ],
                vec![
                    Value::String("Bob".to_string()),
                    Value::String("Carol".to_string()),
                ],
            ],
        },
        Scenario {
            name: "Filter with relationship pattern predicate properties",
            query: "MATCH (a:User), (b:User) WHERE (a)-[:FRIEND {since: 2020}]->(b) RETURN a.name, b.name",
            expected_columns: &["a.name", "b.name"],
            expected_rows: vec![vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ]],
        },
        Scenario {
            name: "Filter with relationship pattern predicate bound relationship variable",
            query: "MATCH (a:User)-[r:FRIEND]->(b:User) WHERE (a)-[r]->(b) RETURN a.name, b.name",
            expected_columns: &["a.name", "b.name"],
            expected_rows: vec![
                vec![
                    Value::String("Alice".to_string()),
                    Value::String("Bob".to_string()),
                ],
                vec![
                    Value::String("Bob".to_string()),
                    Value::String("Carol".to_string()),
                ],
            ],
        },
        Scenario {
            name: "Filter with relationship pattern predicate anonymous endpoint",
            query: "MATCH (a:User) WHERE (a)-[:FRIEND]->(:User {name: 'Bob'}) RETURN a.name",
            expected_columns: &["a.name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Return exists predicate",
            query: "MATCH (n:User {name: 'Alice'}) RETURN exists(n.active) AS has_active, exists(n.nickname) AS has_nickname",
            expected_columns: &["has_active", "has_nickname"],
            expected_rows: vec![vec![Value::Boolean(true), Value::Boolean(false)]],
        },
        Scenario {
            name: "Filter with EXISTS MATCH subquery",
            query: "MATCH (n:User) WHERE EXISTS { MATCH (n)-[:FRIEND]->(:User) } RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
            ],
        },
        Scenario {
            name: "Filter with EXISTS pattern subquery",
            query: "MATCH (n:User) WHERE EXISTS { (n)-[:FRIEND]->(:User) } RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
            ],
        },
        Scenario {
            name: "Aggregate matched rows",
            query: "MATCH (n:User) RETURN count(*) AS total",
            expected_columns: &["total"],
            expected_rows: vec![vec![Value::Integer(3)]],
        },
        Scenario {
            name: "Count expression values",
            query: "MATCH (n:User) RETURN count(size(n.name) + 1) AS named_users",
            expected_columns: &["named_users"],
            expected_rows: vec![vec![Value::Integer(3)]],
        },
        Scenario {
            name: "Count distinct expression values",
            query: "MATCH (n:User) RETURN count(DISTINCT size(n.name) % 3) AS name_length_remainders",
            expected_columns: &["name_length_remainders"],
            expected_rows: vec![vec![Value::Integer(2)]],
        },
        Scenario {
            name: "Aggregate numeric expression values",
            query: "MATCH (n:User) RETURN sum(size(n.name) + 1) AS total, avg(size(n.name) + 1) AS average",
            expected_columns: &["total", "average"],
            expected_rows: vec![vec![Value::Integer(16), Value::Float(16.0 / 3.0)]],
        },
        Scenario {
            name: "Aggregate distinct numeric expression values",
            query: "MATCH (n:User), (m:User) RETURN sum(DISTINCT size(n.name) % 3) AS total, avg(DISTINCT size(n.name) % 3) AS average",
            expected_columns: &["total", "average"],
            expected_rows: vec![vec![Value::Integer(2), Value::Float(1.0)]],
        },
        Scenario {
            name: "Aggregate min and max expression values",
            query: "MATCH (n:User) RETURN min(n.name + '!') AS first, max(size(n.name) + 1) AS longest",
            expected_columns: &["first", "longest"],
            expected_rows: vec![vec![Value::String("Alice!".to_string()), Value::Integer(6)]],
        },
        Scenario {
            name: "Aggregate distinct min and max expression values",
            query: "MATCH (n:User), (m:User) RETURN min(DISTINCT n.name + '!') AS first, max(DISTINCT size(n.name) % 3) AS largest_remainder",
            expected_columns: &["first", "largest_remainder"],
            expected_rows: vec![vec![Value::String("Alice!".to_string()), Value::Integer(2)]],
        },
        Scenario {
            name: "Collect distinct property values",
            query: "MATCH (n:User) RETURN collect(DISTINCT n.active) AS active_values",
            expected_columns: &["active_values"],
            expected_rows: vec![vec![Value::List(vec![
                Value::Boolean(true),
                Value::Boolean(false),
            ])]],
        },
        Scenario {
            name: "Collect distinct node values",
            query: "MATCH (n:User), (m:User) RETURN collect(DISTINCT n) AS users",
            expected_columns: &["users"],
            expected_rows: vec![vec![Value::List(vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(false)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "carol".to_string(),
                    vec!["User".to_string()],
                    props([("name", Value::String("Carol".to_string()))]),
                )),
            ])]],
        },
        Scenario {
            name: "Collect expression values",
            query: "MATCH (n:User) RETURN collect(n.name + '!') AS names",
            expected_columns: &["names"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("Alice!".to_string()),
                Value::String("Bob!".to_string()),
                Value::String("Carol!".to_string()),
            ])]],
        },
        Scenario {
            name: "Collect distinct expression values",
            query: "MATCH (n:User), (m:User) RETURN collect(DISTINCT n.name + '') AS names",
            expected_columns: &["names"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ])]],
        },
        Scenario {
            name: "Merge creates missing node",
            query: "MERGE (n:User {name: 'Dave'}) RETURN n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![vec![Value::String("Dave".to_string())]],
        },
        Scenario {
            name: "Create node returns graph functions",
            query: "CREATE (n:User:Employee {name: 'Dave', score: 5}) RETURN labels(n) AS labels, properties(n) AS props, keys(n) AS keys, elementId(n) AS id",
            expected_columns: &["labels", "props", "keys", "id"],
            expected_rows: vec![vec![
                Value::List(vec![
                    Value::String("User".to_string()),
                    Value::String("Employee".to_string()),
                ]),
                Value::Map(props([
                    ("name", Value::String("Dave".to_string())),
                    ("score", Value::Integer(5)),
                ])),
                Value::List(vec![
                    Value::String("name".to_string()),
                    Value::String("score".to_string()),
                ]),
                Value::String("node-3".to_string()),
            ]],
        },
        Scenario {
            name: "Return id and relationship endpoint functions",
            query: "MATCH (a:User {name: 'Alice'})-[r:FRIEND]->(b:User {name: 'Bob'}) RETURN id(a) AS node_id, id(r) AS rel_id, startNode(r) AS start, endNode(r) AS end",
            expected_columns: &["node_id", "rel_id", "start", "end"],
            expected_rows: vec![vec![
                Value::Integer(0),
                Value::Integer(0),
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(false)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
            ]],
        },
        Scenario {
            name: "Create node returns scalar expression",
            query: "CREATE (n:User {name: 'Dave'}) RETURN 1 + 2 AS total",
            expected_columns: &["total"],
            expected_rows: vec![vec![Value::Integer(3)]],
        },
        Scenario {
            name: "Return modulo expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN 10 % 4 AS remainder",
            expected_columns: &["remainder"],
            expected_rows: vec![vec![Value::Integer(2)]],
        },
        Scenario {
            name: "Return string and list concatenation",
            query: "MATCH (n:User {name: 'Alice'}) RETURN 'Hi ' + n.name AS greeting, ['a'] + ['b'] AS letters",
            expected_columns: &["greeting", "letters"],
            expected_rows: vec![vec![
                Value::String("Hi Alice".to_string()),
                Value::List(vec![
                    Value::String("a".to_string()),
                    Value::String("b".to_string()),
                ]),
            ]],
        },
        Scenario {
            name: "Unwind CASE expression",
            query: "MATCH (n:User {name: 'Alice'}) UNWIND CASE WHEN n.active THEN [n.name] ELSE [] END AS value RETURN value",
            expected_columns: &["value"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Write list property value",
            query: "CREATE (n:User {name: 'Dave', tags: ['new', 'remote']}) RETURN n.tags",
            expected_columns: &["n.tags"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("new".to_string()),
                Value::String("remote".to_string()),
            ])]],
        },
        Scenario {
            name: "Write arithmetic property value",
            query: "CREATE (n:User {name: 'Dave', score: 2 * 3 + 1}) RETURN n.score",
            expected_columns: &["n.score"],
            expected_rows: vec![vec![Value::Integer(7)]],
        },
        Scenario {
            name: "Create node property from CASE expression",
            query: "CREATE (n:User {name: 'Dave', kind: CASE WHEN true THEN 'enabled' ELSE 'disabled' END}) RETURN n.kind",
            expected_columns: &["n.kind"],
            expected_rows: vec![vec![Value::String("enabled".to_string())]],
        },
        Scenario {
            name: "Return CASE expression without ELSE",
            query: "MATCH (n:User {name: 'Alice'}) RETURN CASE WHEN false THEN 'matched' END AS value",
            expected_columns: &["value"],
            expected_rows: vec![vec![Value::Null]],
        },
        Scenario {
            name: "Return CASE expression with nested CASE result",
            query: "MATCH (n:User {name: 'Alice'}) RETURN CASE WHEN n.active THEN CASE WHEN n.name = 'Alice' THEN 'owner' ELSE 'member' END ELSE 'inactive' END AS status",
            expected_columns: &["status"],
            expected_rows: vec![vec![Value::String("owner".to_string())]],
        },
        Scenario {
            name: "Return parenthesized CASE expression in arithmetic",
            query: "MATCH (n:User {name: 'Alice'}) RETURN (CASE WHEN n.active THEN size(n.name) ELSE 0 END) + 1 AS score",
            expected_columns: &["score"],
            expected_rows: vec![vec![Value::Integer(6)]],
        },
        Scenario {
            name: "Return simple CASE expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN CASE n.name WHEN 'Alice' THEN 'owner' ELSE 'member' END AS role",
            expected_columns: &["role"],
            expected_rows: vec![vec![Value::String("owner".to_string())]],
        },
        Scenario {
            name: "Return simple CASE expression without ELSE",
            query: "MATCH (n:User {name: 'Alice'}) RETURN CASE n.name WHEN 'Bob' THEN 'member' END AS role",
            expected_columns: &["role"],
            expected_rows: vec![vec![Value::Null]],
        },
        Scenario {
            name: "Return coalesce expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN coalesce(n.nickname, n.name, 'unknown') AS display_name",
            expected_columns: &["display_name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Return string case functions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN toLower(n.name) AS lower_name, toUpper(n.name) AS upper_name",
            expected_columns: &["lower_name", "upper_name"],
            expected_rows: vec![vec![
                Value::String("alice".to_string()),
                Value::String("ALICE".to_string()),
            ]],
        },
        Scenario {
            name: "Filter with regex predicate",
            query: "MATCH (n:User) WHERE n.name =~ 'A.*|B.*' RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
            ],
        },
        Scenario {
            name: "Return toString expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN toString(n.name) AS name_text, toString(30) AS age_text, toString(true) AS bool_text",
            expected_columns: &["name_text", "age_text", "bool_text"],
            expected_rows: vec![vec![
                Value::String("Alice".to_string()),
                Value::String("30".to_string()),
                Value::String("true".to_string()),
            ]],
        },
        Scenario {
            name: "Return toInteger expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN toInteger('42') AS string_integer, toInteger(2.9) AS float_integer, toInteger(true) AS bool_integer",
            expected_columns: &["string_integer", "float_integer", "bool_integer"],
            expected_rows: vec![vec![
                Value::Integer(42),
                Value::Integer(2),
                Value::Integer(1),
            ]],
        },
        Scenario {
            name: "Return toFloat expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN toFloat('42.5') AS string_float, toFloat(7) AS integer_float, toFloat(true) AS bool_float",
            expected_columns: &["string_float", "integer_float", "bool_float"],
            expected_rows: vec![vec![
                Value::Float(42.5),
                Value::Float(7.0),
                Value::Float(1.0),
            ]],
        },
        Scenario {
            name: "Return toBoolean expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN toBoolean('true') AS string_true, toBoolean('false') AS string_false, toBoolean(1) AS integer_true, toBoolean(0) AS integer_false",
            expected_columns: &["string_true", "string_false", "integer_true", "integer_false"],
            expected_rows: vec![vec![
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::Boolean(false),
            ]],
        },
        Scenario {
            name: "Return OrNull conversion expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN toStringOrNull(n.name) AS name_text, toIntegerOrNull('42') AS string_integer, toIntegerOrNull('bad') AS bad_integer, toFloatOrNull('42.5') AS string_float, toBooleanOrNull('true') AS string_bool, toBooleanOrNull('maybe') AS bad_bool",
            expected_columns: &[
                "name_text",
                "string_integer",
                "bad_integer",
                "string_float",
                "string_bool",
                "bad_bool",
            ],
            expected_rows: vec![vec![
                Value::String("Alice".to_string()),
                Value::Integer(42),
                Value::Null,
                Value::Float(42.5),
                Value::Boolean(true),
                Value::Null,
            ]],
        },
        Scenario {
            name: "Return size expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN size(n.name) AS name_size, size(['a', 'b']) AS list_size",
            expected_columns: &["name_size", "list_size"],
            expected_rows: vec![vec![Value::Integer(5), Value::Integer(2)]],
        },
        Scenario {
            name: "Return isEmpty expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN isEmpty('') AS empty_string, isEmpty(n.name) AS name_empty, isEmpty([]) AS empty_list, isEmpty({}) AS empty_map",
            expected_columns: &["empty_string", "name_empty", "empty_list", "empty_map"],
            expected_rows: vec![vec![
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::Boolean(true),
            ]],
        },
        Scenario {
            name: "Return list accessor expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN head(['a', 'b']) AS first, last(['a', 'b']) AS final, tail(['a', 'b', 'c']) AS rest",
            expected_columns: &["first", "final", "rest"],
            expected_rows: vec![vec![
                Value::String("a".to_string()),
                Value::String("b".to_string()),
                Value::List(vec![
                    Value::String("b".to_string()),
                    Value::String("c".to_string()),
                ]),
            ]],
        },
        Scenario {
            name: "Return list literal with CASE element",
            query: "MATCH (n:User {name: 'Alice'}) RETURN [CASE WHEN n.active THEN n.name ELSE 'inactive' END] AS values",
            expected_columns: &["values"],
            expected_rows: vec![vec![Value::List(vec![Value::String(
                "Alice".to_string(),
            )])]],
        },
        Scenario {
            name: "Return range expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN range(1, 4) AS ascending, range(2, 8, 3) AS stepped",
            expected_columns: &["ascending", "stepped"],
            expected_rows: vec![vec![
                Value::List(vec![
                    Value::Integer(1),
                    Value::Integer(2),
                    Value::Integer(3),
                    Value::Integer(4),
                ]),
                Value::List(vec![
                    Value::Integer(2),
                    Value::Integer(5),
                    Value::Integer(8),
                ]),
            ]],
        },
        Scenario {
            name: "Return list index expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN ['a', 'b', 'c'][0] AS first, ['a', 'b', 'c'][-1] AS last, ['a'][5] AS missing, range(2, 6, 2)[1] AS range_item",
            expected_columns: &["first", "last", "missing", "range_item"],
            expected_rows: vec![vec![
                Value::String("a".to_string()),
                Value::String("c".to_string()),
                Value::Null,
                Value::Integer(4),
            ]],
        },
        Scenario {
            name: "Return function result list index expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN split(n.name, 'i')[0] AS prefix",
            expected_columns: &["prefix"],
            expected_rows: vec![vec![Value::String("Al".to_string())]],
        },
        Scenario {
            name: "Return list slice expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN ['a', 'b', 'c', 'd'][1..3] AS middle, ['a', 'b', 'c'][..2] AS prefix, ['a', 'b', 'c'][1..] AS suffix, ['a', 'b', 'c'][-2..-1] AS negative_slice",
            expected_columns: &["middle", "prefix", "suffix", "negative_slice"],
            expected_rows: vec![vec![
                Value::List(vec![
                    Value::String("b".to_string()),
                    Value::String("c".to_string()),
                ]),
                Value::List(vec![
                    Value::String("a".to_string()),
                    Value::String("b".to_string()),
                ]),
                Value::List(vec![
                    Value::String("b".to_string()),
                    Value::String("c".to_string()),
                ]),
                Value::List(vec![Value::String("b".to_string())]),
            ]],
        },
        Scenario {
            name: "Return list predicate expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN any(x IN [1, 2, 3] WHERE x > 2) AS any_large, all(x IN [1, 2, 3] WHERE x > 0) AS all_positive, none(x IN [1, 2, 3] WHERE x < 0) AS none_negative, single(x IN [1, 2, 3] WHERE x = 2) AS single_two",
            expected_columns: &["any_large", "all_positive", "none_negative", "single_two"],
            expected_rows: vec![vec![
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(true),
            ]],
        },
        Scenario {
            name: "Return list predicate with EXISTS subquery",
            query: "MATCH (n:User {name: 'Alice'}) RETURN any(name IN ['Bob', 'Carol'] WHERE EXISTS { MATCH (n)-[:FRIEND]->(friend:User {name: name}) }) AS has_named_friend",
            expected_columns: &["has_named_friend"],
            expected_rows: vec![vec![Value::Boolean(true)]],
        },
        Scenario {
            name: "Return list comprehension expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN [x IN [1, 2, 3, 4] WHERE x > 2 | x * 10] AS filtered_mapped, [x IN [1, 2, 3] | x + 1] AS mapped",
            expected_columns: &["filtered_mapped", "mapped"],
            expected_rows: vec![vec![
                Value::List(vec![Value::Integer(30), Value::Integer(40)]),
                Value::List(vec![
                    Value::Integer(2),
                    Value::Integer(3),
                    Value::Integer(4),
                ]),
            ]],
        },
        Scenario {
            name: "Return reduce expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN reduce(total = 0, x IN [1, 2, 3] | total + x) AS sum",
            expected_columns: &["sum"],
            expected_rows: vec![vec![Value::Integer(6)]],
        },
        Scenario {
            name: "Return substring expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN substring(n.name, 1, 3) AS middle, substring(n.name, 2) AS suffix",
            expected_columns: &["middle", "suffix"],
            expected_rows: vec![vec![
                Value::String("lic".to_string()),
                Value::String("ice".to_string()),
            ]],
        },
        Scenario {
            name: "Return replace expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN replace(n.name, 'li', 'LI') AS replaced",
            expected_columns: &["replaced"],
            expected_rows: vec![vec![Value::String("ALIce".to_string())]],
        },
        Scenario {
            name: "Return trim expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN trim('  Alice  ') AS trimmed, lTrim('  Alice  ') AS left_trimmed, rTrim('  Alice  ') AS right_trimmed",
            expected_columns: &["trimmed", "left_trimmed", "right_trimmed"],
            expected_rows: vec![vec![
                Value::String("Alice".to_string()),
                Value::String("Alice  ".to_string()),
                Value::String("  Alice".to_string()),
            ]],
        },
        Scenario {
            name: "Return split expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN split(n.name, 'i') AS parts",
            expected_columns: &["parts"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("Al".to_string()),
                Value::String("ce".to_string()),
            ])]],
        },
        Scenario {
            name: "Return left and right expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN left(n.name, 2) AS prefix, right(n.name, 3) AS suffix",
            expected_columns: &["prefix", "suffix"],
            expected_rows: vec![vec![
                Value::String("Al".to_string()),
                Value::String("ice".to_string()),
            ]],
        },
        Scenario {
            name: "Return reverse expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN reverse(n.name) AS reversed",
            expected_columns: &["reversed"],
            expected_rows: vec![vec![Value::String("ecilA".to_string())]],
        },
        Scenario {
            name: "Return abs expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN abs(-7) AS positive_integer, abs(-2.5) AS positive_float",
            expected_columns: &["positive_integer", "positive_float"],
            expected_rows: vec![vec![Value::Integer(7), Value::Float(2.5)]],
        },
        Scenario {
            name: "Return ceil and floor expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN ceil(2.1) AS rounded_up, floor(2.9) AS rounded_down",
            expected_columns: &["rounded_up", "rounded_down"],
            expected_rows: vec![vec![Value::Float(3.0), Value::Float(2.0)]],
        },
        Scenario {
            name: "Return sign expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN sign(-7) AS negative, sign(0) AS zero, sign(2.5) AS positive",
            expected_columns: &["negative", "zero", "positive"],
            expected_rows: vec![vec![
                Value::Integer(-1),
                Value::Integer(0),
                Value::Integer(1),
            ]],
        },
        Scenario {
            name: "Return sqrt expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN sqrt(9) AS integer_root, sqrt(2.25) AS float_root",
            expected_columns: &["integer_root", "float_root"],
            expected_rows: vec![vec![Value::Float(3.0), Value::Float(1.5)]],
        },
        Scenario {
            name: "Return round expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN round(2.4) AS rounded_down, round(2.6) AS rounded_up",
            expected_columns: &["rounded_down", "rounded_up"],
            expected_rows: vec![vec![Value::Float(2.0), Value::Float(3.0)]],
        },
        Scenario {
            name: "Return log expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN log(1) AS zero, log(2.718281828459045) AS one",
            expected_columns: &["zero", "one"],
            expected_rows: vec![vec![Value::Float(0.0), Value::Float(1.0)]],
        },
        Scenario {
            name: "Return log10 expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN log10(1) AS zero, log10(100) AS two",
            expected_columns: &["zero", "two"],
            expected_rows: vec![vec![Value::Float(0.0), Value::Float(2.0)]],
        },
        Scenario {
            name: "Return exp expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN exp(0) AS one, exp(1) AS e",
            expected_columns: &["one", "e"],
            expected_rows: vec![vec![
                Value::Float(1.0),
                Value::Float(std::f64::consts::E),
            ]],
        },
        Scenario {
            name: "Return e expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN e() AS e",
            expected_columns: &["e"],
            expected_rows: vec![vec![Value::Float(std::f64::consts::E)]],
        },
        Scenario {
            name: "Return degrees and radians expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN degrees(pi()) AS degrees, radians(180) AS radians",
            expected_columns: &["degrees", "radians"],
            expected_rows: vec![vec![
                Value::Float(180.0),
                Value::Float(std::f64::consts::PI),
            ]],
        },
        Scenario {
            name: "Return trigonometric expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN sin(pi() / 2) AS sine, cos(0) AS cosine, tan(0) AS tangent, cot(pi() / 4) AS cotangent",
            expected_columns: &["sine", "cosine", "tangent", "cotangent"],
            expected_rows: vec![vec![
                Value::Float(1.0),
                Value::Float(1.0),
                Value::Float(0.0),
                Value::Float(1.0000000000000002),
            ]],
        },
        Scenario {
            name: "Return inverse trigonometric expressions",
            query: "MATCH (n:User {name: 'Alice'}) RETURN acos(1) AS arccosine, asin(1) AS arcsine, atan(1) AS arctangent",
            expected_columns: &["arccosine", "arcsine", "arctangent"],
            expected_rows: vec![vec![
                Value::Float(0.0),
                Value::Float(std::f64::consts::FRAC_PI_2),
                Value::Float(std::f64::consts::FRAC_PI_4),
            ]],
        },
        Scenario {
            name: "Return atan2 expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN atan2(1, 1) AS angle",
            expected_columns: &["angle"],
            expected_rows: vec![vec![Value::Float(std::f64::consts::FRAC_PI_4)]],
        },
        Scenario {
            name: "Return haversin expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN haversin(pi()) AS haversine",
            expected_columns: &["haversine"],
            expected_rows: vec![vec![Value::Float(1.0)]],
        },
        Scenario {
            name: "Return pi expression",
            query: "MATCH (n:User {name: 'Alice'}) RETURN pi() AS pi",
            expected_columns: &["pi"],
            expected_rows: vec![vec![Value::Float(std::f64::consts::PI)]],
        },
        Scenario {
            name: "Set property from matched property expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.copy = n.name RETURN n.copy",
            expected_columns: &["n.copy"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Set property from CASE expression",
            query: "MATCH (n:User {name: 'Bob'}) SET n.kind = CASE WHEN n.active THEN 'active' ELSE 'inactive' END RETURN n.kind",
            expected_columns: &["n.kind"],
            expected_rows: vec![vec![Value::String("inactive".to_string())]],
        },
        Scenario {
            name: "Set property from list comprehension expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.tags = [name IN ['alice', 'bob'] WHERE name STARTS WITH 'a' | toUpper(name)] RETURN n.tags",
            expected_columns: &["n.tags"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("ALICE".to_string()),
            ])]],
        },
        Scenario {
            name: "Set property from list predicate expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.has_large_score = any(score IN [1, 2, 3] WHERE score > 2) RETURN n.has_large_score",
            expected_columns: &["n.has_large_score"],
            expected_rows: vec![vec![Value::Boolean(true)]],
        },
        Scenario {
            name: "Set property from reduce expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.total_score = reduce(total = 0, score IN [1, 2, 3] | total + score) RETURN n.total_score",
            expected_columns: &["n.total_score"],
            expected_rows: vec![vec![Value::Integer(6)]],
        },
        Scenario {
            name: "Set property from pattern predicate expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.has_friend = CASE WHEN (n)-[:FRIEND]->(:User) THEN true ELSE false END RETURN n.has_friend",
            expected_columns: &["n.has_friend"],
            expected_rows: vec![vec![Value::Boolean(true)]],
        },
        Scenario {
            name: "Set property from EXISTS subquery expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.has_friend = CASE WHEN EXISTS { MATCH (n)-[:FRIEND]->(:User) } THEN true ELSE false END RETURN n.has_friend",
            expected_columns: &["n.has_friend"],
            expected_rows: vec![vec![Value::Boolean(true)]],
        },
        Scenario {
            name: "Set property from pattern comprehension expression",
            query: "MATCH (n:User {name: 'Alice'}) SET n.friend_names = [(n)-[:FRIEND]->(friend) | friend.name] RETURN n.friend_names",
            expected_columns: &["n.friend_names"],
            expected_rows: vec![vec![Value::List(vec![Value::String(
                "Bob".to_string(),
            )])]],
        },
        Scenario {
            name: "Merge creates missing relationship",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Carol'}) MERGE (a)-[r:FRIEND {since: 2026}]->(b) RETURN r.since",
            expected_columns: &["r.since"],
            expected_rows: vec![vec![Value::Integer(2026)]],
        },
        Scenario {
            name: "Merge matches relationship with multiple type choices",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Bob'}) MERGE (a)-[r:LIKES|FRIEND]->(b) RETURN type(r) AS rel_type",
            expected_columns: &["rel_type"],
            expected_rows: vec![vec![Value::String("FRIEND".to_string())]],
        },
        Scenario {
            name: "Create relationship returns properties and keys",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Carol'}) CREATE (a)-[r:FRIEND {since: 2027}]->(b) RETURN properties(r) AS props, keys(r) AS keys",
            expected_columns: &["props", "keys"],
            expected_rows: vec![vec![
                Value::Map(props([("since", Value::Integer(2027))])),
                Value::List(vec![Value::String("since".to_string())]),
            ]],
        },
        Scenario {
            name: "Create relationship with multiple type choices",
            query: "MATCH (a:User {name: 'Bob'}) MATCH (b:User {name: 'Alice'}) CREATE (a)-[r:LIKES|FRIEND]->(b) RETURN type(r) AS rel_type",
            expected_columns: &["rel_type"],
            expected_rows: vec![vec![Value::String("LIKES".to_string())]],
        },
        Scenario {
            name: "Create chained relationship pattern",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Bob'}) MATCH (c:User {name: 'Carol'}) CREATE (a)-[r1:LIKES]->(b)-[r2:KNOWS]->(c) RETURN type(r1) AS first_type, type(r2) AS second_type",
            expected_columns: &["first_type", "second_type"],
            expected_rows: vec![vec![
                Value::String("LIKES".to_string()),
                Value::String("KNOWS".to_string()),
            ]],
        },
        Scenario {
            name: "Create relationship binds path variable",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Carol'}) CREATE p = (a)-[r:LIKES]->(b) RETURN length(p) AS length, type(r) AS rel_type",
            expected_columns: &["length", "rel_type"],
            expected_rows: vec![vec![
                Value::Integer(1),
                Value::String("LIKES".to_string()),
            ]],
        },
        Scenario {
            name: "Create relationship returns path functions",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Carol'}) CREATE p = (a)-[r:LIKES]->(b) RETURN nodes(p) AS nodes, relationships(p) AS rels",
            expected_columns: &["nodes", "rels"],
            expected_rows: vec![vec![
                Value::List(vec![
                    Value::Node(NodeValue::new(
                        "alice".to_string(),
                        vec!["User".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    )),
                    Value::Node(NodeValue::new(
                        "carol".to_string(),
                        vec!["User".to_string()],
                        props([("name", Value::String("Carol".to_string()))]),
                    )),
                ]),
                Value::List(vec![Value::Relationship(RelationshipValue::new(
                    "relationship-2".to_string(),
                    "alice".to_string(),
                    "carol".to_string(),
                    "LIKES".to_string(),
                    props([]),
                ))]),
            ]],
        },
        Scenario {
            name: "Create relationship RETURN star includes path variable",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Carol'}) CREATE p = (a)-[r:LIKES]->(b) RETURN *",
            expected_columns: &["p", "r"],
            expected_rows: vec![vec![
                Value::Path(littlegraph::PathValue {
                    nodes: vec![
                        NodeValue::new(
                            "alice".to_string(),
                            vec!["User".to_string()],
                            props([
                                ("active", Value::Boolean(true)),
                                ("name", Value::String("Alice".to_string())),
                            ]),
                        ),
                        NodeValue::new(
                            "carol".to_string(),
                            vec!["User".to_string()],
                            props([("name", Value::String("Carol".to_string()))]),
                        ),
                    ],
                    relationships: vec![RelationshipValue::new(
                        "relationship-2".to_string(),
                        "alice".to_string(),
                        "carol".to_string(),
                        "LIKES".to_string(),
                        props([]),
                    )],
                }),
                Value::Relationship(RelationshipValue::new(
                    "relationship-2".to_string(),
                    "alice".to_string(),
                    "carol".to_string(),
                    "LIKES".to_string(),
                    props([]),
                )),
            ]],
        },
        Scenario {
            name: "Create relationship property from matched property expression",
            query: "MATCH (a:User {name: 'Alice'}) MATCH (b:User {name: 'Carol'}) CREATE (a)-[r:FRIEND {source: a.name}]->(b) RETURN r.source",
            expected_columns: &["r.source"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Merge matches existing undirected relationship",
            query: "MATCH (a:User {name: 'Bob'}) MATCH (b:User {name: 'Alice'}) MERGE (a)-[r:FRIEND]-(b) RETURN type(r) AS rel_type",
            expected_columns: &["rel_type"],
            expected_rows: vec![vec![Value::String("FRIEND".to_string())]],
        },
        Scenario {
            name: "Set node label",
            query: "MATCH (n:User {name: 'Alice'}) SET n:Employee RETURN labels(n) AS labels",
            expected_columns: &["labels"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("User".to_string()),
                Value::String("Employee".to_string()),
            ])]],
        },
        Scenario {
            name: "Set multiple node labels",
            query: "MATCH (n:User {name: 'Alice'}) SET n:Employee:Manager RETURN labels(n) AS labels",
            expected_columns: &["labels"],
            expected_rows: vec![vec![Value::List(vec![
                Value::String("User".to_string()),
                Value::String("Employee".to_string()),
                Value::String("Manager".to_string()),
            ])]],
        },
        Scenario {
            name: "Merge node properties with SET +=",
            query: "MATCH (n:User {name: 'Alice'}) SET n += {score: 7, active: null} RETURN n.score, n.active",
            expected_columns: &["n.score", "n.active"],
            expected_rows: vec![vec![Value::Integer(7), Value::Null]],
        },
        Scenario {
            name: "Merge node properties with map projection",
            query: "MATCH (n:User {name: 'Alice'}) SET n += n{.name} RETURN properties(n) AS props",
            expected_columns: &["props"],
            expected_rows: vec![vec![Value::Map(props([
                ("active", Value::Boolean(true)),
                ("name", Value::String("Alice".to_string())),
            ]))]],
        },
        Scenario {
            name: "Replace node properties with SET =",
            query: "MATCH (n:User {name: 'Alice'}) SET n = {name: 'Alice', score: 8} RETURN n.name, n.score, n.active",
            expected_columns: &["n.name", "n.score", "n.active"],
            expected_rows: vec![vec![
                Value::String("Alice".to_string()),
                Value::Integer(8),
                Value::Null,
            ]],
        },
        Scenario {
            name: "Set property to null removes property",
            query: "MATCH (n:User {name: 'Alice'}) SET n.active = null RETURN keys(n) AS keys",
            expected_columns: &["keys"],
            expected_rows: vec![vec![Value::List(vec![Value::String(
                "name".to_string(),
            )])]],
        },
        Scenario {
            name: "Set returns graph functions",
            query: "MATCH (n:User {name: 'Alice'}) SET n.score = 9 RETURN properties(n) AS props, elementId(n) AS id",
            expected_columns: &["props", "id"],
            expected_rows: vec![vec![
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("name", Value::String("Alice".to_string())),
                    ("score", Value::Integer(9)),
                ])),
                Value::String("alice".to_string()),
            ]],
        },
        Scenario {
            name: "Set returns scalar expression from updated property",
            query: "MATCH (n:User {name: 'Alice'}) SET n.score = 9 RETURN n.score + 1 AS next_score",
            expected_columns: &["next_score"],
            expected_rows: vec![vec![Value::Integer(10)]],
        },
        Scenario {
            name: "Merge runs ON MATCH branch",
            query: "MERGE (n:User {name: 'Alice'}) ON MATCH SET n.seen = true ON CREATE SET n.created = true RETURN n.seen, n.created",
            expected_columns: &["n.seen", "n.created"],
            expected_rows: vec![vec![Value::Boolean(true), Value::Null]],
        },
        Scenario {
            name: "Merge runs ON CREATE branch",
            query: "MERGE (n:User {name: 'Dave'}) ON MATCH SET n.seen = true ON CREATE SET n.created = true RETURN n.seen, n.created",
            expected_columns: &["n.seen", "n.created"],
            expected_rows: vec![vec![Value::Null, Value::Boolean(true)]],
        },
        Scenario {
            name: "Call correlated subquery",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN n.name AS name } RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Call correlated subquery returns graph function",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN labels(n) AS labels } RETURN labels",
            expected_columns: &["labels"],
            expected_rows: vec![vec![Value::List(vec![Value::String(
                "User".to_string(),
            )])]],
        },
        Scenario {
            name: "Call correlated subquery returns unaliased graph function",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN labels(n) } RETURN *",
            expected_columns: &["n", "labels(n)"],
            expected_rows: vec![vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::List(vec![Value::String("User".to_string())]),
            ]],
        },
        Scenario {
            name: "Call correlated subquery returns unaliased property",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN n.name } RETURN *",
            expected_columns: &["n", "n.name"],
            expected_rows: vec![vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::String("Alice".to_string()),
            ]],
        },
        Scenario {
            name: "Call correlated subquery returns unaliased property wildcard",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN n.* } RETURN *",
            expected_columns: &["n", "n.*"],
            expected_rows: vec![vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["User".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("name", Value::String("Alice".to_string())),
                ])),
            ]],
        },
        Scenario {
            name: "Call correlated subquery with MATCH",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) RETURN friend.name AS friend } RETURN friend",
            expected_columns: &["friend"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "Call subquery orders and limits returned rows",
            query: "MATCH (n:User) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) RETURN friend.name AS friend ORDER BY friend DESC LIMIT 1 } RETURN friend ORDER BY friend",
            expected_columns: &["friend"],
            expected_rows: vec![
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Call subquery filters imported rows",
            query: "MATCH (n:User) CALL { WITH n WHERE n.active RETURN n.name AS name } RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Call subquery with UNWIND",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n UNWIND [n.name, 'Carol'] AS name RETURN name } RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Call subquery with UNWIND after MATCH",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) UNWIND [n.name, friend.name] AS name RETURN name } RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
            ],
        },
        Scenario {
            name: "Call subquery with inner WITH projection",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) WITH friend.name AS name RETURN name } RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "Call subquery with inner WITH WHERE",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) WITH friend.name AS name WHERE name = 'Bob' RETURN name } RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "Call subquery with UNWIND after inner WITH",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n WITH [n.name, 'Carol'] AS names UNWIND names AS name RETURN name } RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Call subquery with MATCH after inner WITH",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n WITH n.name AS name MATCH (user:User {name: name}) RETURN user.name AS name } RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Call subquery with consecutive inner WITH clauses",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n WITH n.name AS name WITH [name, 'Carol'] AS names UNWIND names AS name RETURN name } RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "MATCH after CALL subquery",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) RETURN friend.name AS friendName } MATCH (friend:User {name: friendName}) RETURN friend.name",
            expected_columns: &["friend.name"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "UNWIND after CALL subquery",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN [n.name, 'Carol'] AS names } UNWIND names AS name RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "WITH after CALL subquery",
            query: "MATCH (n:User) CALL { WITH n RETURN n.name AS name } WITH name WHERE name <> 'Bob' RETURN name ORDER BY name DESC LIMIT 1",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Carol".to_string())]],
        },
        Scenario {
            name: "MATCH after WITH after CALL subquery",
            query: "MATCH (n:User {name: 'Alice'}) CALL { WITH n RETURN n.name AS name } WITH name MATCH (friend:User {name: name}) RETURN friend.name",
            expected_columns: &["friend.name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Count distinct star after WITH projection",
            query: "MATCH (n:User), (m:User) WITH n RETURN count(DISTINCT *) AS total",
            expected_columns: &["total"],
            expected_rows: vec![vec![Value::Integer(3)]],
        },
        Scenario {
            name: "UNWIND after WITH projection",
            query: "MATCH (n:User) WITH collect(n.name) AS names UNWIND names AS name RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Bob".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Consecutive WITH clauses",
            query: "MATCH (n:User {name: 'Alice'}) WITH n.name AS name WITH [name, 'Carol'] AS names UNWIND names AS name RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "CALL after WITH projection",
            query: "MATCH (n:User {name: 'Alice'}) WITH n CALL { WITH n RETURN n.name AS name } RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "CALL after consecutive WITH clauses",
            query: "MATCH (n:User {name: 'Alice'}) WITH n.name AS name WITH name CALL { WITH name RETURN [name, 'Carol'] AS names } UNWIND names AS name RETURN name ORDER BY name",
            expected_columns: &["name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "MATCH after UNWIND",
            query: "UNWIND ['Alice', 'Carol'] AS name MATCH (n:User {name: name}) RETURN n.name ORDER BY n.name",
            expected_columns: &["n.name"],
            expected_rows: vec![
                vec![Value::String("Alice".to_string())],
                vec![Value::String("Carol".to_string())],
            ],
        },
        Scenario {
            name: "Call correlated subquery with aggregate return without alias",
            query: "MATCH (n:User) CALL { WITH n MATCH (n)-[:FRIEND]->(friend:User) RETURN count(*) } RETURN * ORDER BY n.name",
            expected_columns: &["n", "count(*)"],
            expected_rows: vec![
                vec![
                    Value::Node(NodeValue::new(
                        "alice".to_string(),
                        vec!["User".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    )),
                    Value::Integer(1),
                ],
                vec![
                    Value::Node(NodeValue::new(
                        "bob".to_string(),
                        vec!["User".to_string()],
                        props([
                            ("active", Value::Boolean(false)),
                            ("name", Value::String("Bob".to_string())),
                        ]),
                    )),
                    Value::Integer(1),
                ],
                vec![
                    Value::Node(NodeValue::new(
                        "carol".to_string(),
                        vec!["User".to_string()],
                        props([("name", Value::String("Carol".to_string()))]),
                    )),
                    Value::Integer(0),
                ],
            ],
        },
        Scenario {
            name: "Foreach sets property from list values",
            query: "MATCH (n:User {name: 'Alice'}) FOREACH (tag IN ['first', 'second'] | SET n.tag = tag) RETURN n.tag",
            expected_columns: &["n.tag"],
            expected_rows: vec![vec![Value::String("second".to_string())]],
        },
        Scenario {
            name: "Project graph function through WITH",
            query: "MATCH (n:User {name: 'Alice'}) WITH labels(n) AS labels RETURN labels",
            expected_columns: &["labels"],
            expected_rows: vec![vec![Value::List(vec![Value::String(
                "User".to_string(),
            )])]],
        },
        Scenario {
            name: "Filter projected alias through WITH",
            query: "MATCH (n:User) WITH n.name AS name WHERE name = 'Alice' RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Alice".to_string())]],
        },
        Scenario {
            name: "Skip and limit projected rows through WITH",
            query: "MATCH (n:User) WITH n.name AS name SKIP 1 LIMIT 1 RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "Order and limit projected rows through WITH",
            query: "MATCH (n:User) WITH n.name AS name ORDER BY name DESC LIMIT 1 RETURN name",
            expected_columns: &["name"],
            expected_rows: vec![vec![Value::String("Carol".to_string())]],
        },
        Scenario {
            name: "Skip and limit with CASE expressions",
            query: "MATCH (n:User) RETURN n.name ORDER BY n.name SKIP CASE WHEN true THEN 1 ELSE 0 END LIMIT CASE WHEN true THEN 1 ELSE 2 END",
            expected_columns: &["n.name"],
            expected_rows: vec![vec![Value::String("Bob".to_string())]],
        },
        Scenario {
            name: "Order by non-projected item",
            query: "MATCH (n:User) RETURN n.active ORDER BY n.name",
            expected_columns: &["n.active"],
            expected_rows: vec![
                vec![Value::Boolean(true)],
                vec![Value::Boolean(false)],
                vec![Value::Null],
            ],
        },
        Scenario {
            name: "Group by graph function through WITH",
            query: "MATCH (n:User) WITH labels(n) AS labels, count(*) AS total RETURN labels, total",
            expected_columns: &["labels", "total"],
            expected_rows: vec![vec![
                Value::List(vec![Value::String("User".to_string())]),
                Value::Integer(3),
            ]],
        },
    ];

    for scenario in scenarios {
        let fixture = Fixture::new();
        let mut graph = fixture.graph();

        scenario.run(&mut graph);
    }
}

#[test]
fn unsupported_opencypher_compat_scenarios_are_tracked() {
    let unsupported: [UnsupportedScenario; 0] = [];
    let doc = fs::read_to_string("docs/opencypher-unsupported.md")
        .expect("unsupported scenario tracking doc should exist");

    for scenario in unsupported {
        assert!(
            doc.contains(scenario.name),
            "unsupported scenario {:?} should be listed",
            scenario.name
        );
        assert!(
            doc.contains(scenario.reason),
            "unsupported scenario {:?} should include its reason",
            scenario.name
        );
    }
}

struct Scenario {
    name: &'static str,
    query: &'static str,
    expected_columns: &'static [&'static str],
    expected_rows: Vec<Vec<Value>>,
}

impl Scenario {
    fn run(self, graph: &mut Graph) {
        let result = graph
            .query(self.query, Params::new())
            .unwrap_or_else(|error| panic!("scenario {:?} failed: {error}", self.name));

        assert_eq!(
            result.columns,
            self.expected_columns
                .iter()
                .map(|column| column.to_string())
                .collect::<Vec<_>>(),
            "scenario {:?} columns",
            self.name
        );
        assert_eq!(
            result.rows,
            self.expected_rows
                .into_iter()
                .map(|values| Record { values })
                .collect::<Vec<_>>(),
            "scenario {:?} rows",
            self.name
        );
    }
}

struct UnsupportedScenario {
    name: &'static str,
    reason: &'static str,
}

struct Fixture {
    _dir: TempDir,
    nodes_path: std::path::PathBuf,
    relationships_path: std::path::PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("create temp dir");
        let nodes_path = dir.path().join("nodes.jsonl");
        let relationships_path = dir.path().join("relationships.jsonl");

        write(
            &nodes_path,
            [
                r#"{"id":"alice","labels":["User"],"properties":{"name":"Alice","active":true}}"#,
                r#"{"id":"bob","labels":["User"],"properties":{"name":"Bob","active":false}}"#,
                r#"{"id":"carol","labels":["User"],"properties":{"name":"Carol"}}"#,
            ],
        );
        write(
            &relationships_path,
            [
                r#"{"id":"friend-1","start":"alice","end":"bob","type":"FRIEND","properties":{"since":2020}}"#,
                r#"{"id":"friend-2","start":"bob","end":"carol","type":"FRIEND","properties":{"since":2021}}"#,
            ],
        );

        Self {
            _dir: dir,
            nodes_path,
            relationships_path,
        }
    }

    fn graph(&self) -> Graph {
        Graph::load(&self.nodes_path, &self.relationships_path).expect("load graph")
    }
}

fn write(path: &Path, lines: impl IntoIterator<Item = &'static str>) {
    fs::write(path, lines.into_iter().collect::<Vec<_>>().join("\n")).expect("write fixture");
}

fn props(values: impl IntoIterator<Item = (&'static str, Value)>) -> BTreeMap<String, Value> {
    values
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}
