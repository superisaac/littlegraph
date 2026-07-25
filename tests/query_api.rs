use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use littlegraph::{Error, Graph, NodeValue, Params, Record, RelationshipValue, Value};
use tempfile::TempDir;

#[test]
fn query_returns_static_values_without_match() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "RETURN 1 AS one, [1, 2] AS xs, $name AS name",
            Params::from([("name".to_string(), Value::String("Alice".to_string()))]),
        )
        .expect("query should succeed");

    assert_eq!(
        result.columns,
        vec!["one".to_string(), "xs".to_string(), "name".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Integer(1),
                Value::List(vec![Value::Integer(1), Value::Integer(2)]),
                Value::String("Alice".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_static_values_without_match_with_order_skip_limit() {
    let fixture = Fixture::new();
    let result = fixture
        .graph()
        .query(
            "UNWIND [3, 1, 2] AS value RETURN value ORDER BY value SKIP 1 LIMIT 1",
            Params::new(),
        )
        .expect("query should succeed");

    assert_eq!(result.columns, vec!["value".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_supports_backtick_escaped_identifiers() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (`match`:`Person` {`name`: 'Alice'})-[`rel var`:`KNOWS`]->(`return`) \
             RETURN `match`.`name` AS `user name`, type(`rel var`) AS `rel type`, `return`.`name` AS `friend name`",
            Params::new(),
        )
        .expect("query should succeed");

    assert_eq!(
        result.columns,
        vec![
            "user name".to_string(),
            "rel type".to_string(),
            "friend name".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("KNOWS".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_matches_with_params_and_projects_properties() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

    let result = graph
        .query(
            "MATCH (a:Person {name: $name})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN b.name, r.since, b.missing",
            params,
        )
        .expect("query should succeed");

    assert_eq!(
        result.columns,
        vec![
            "b.name".to_string(),
            "r.since".to_string(),
            "b.missing".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Bob".to_string()),
                Value::Integer(2020),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_star_for_named_bindings() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) RETURN *",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["a".to_string(), "r".to_string(), "b".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Relationship(RelationshipValue::new(
                    "knows-1".to_string(),
                    "alice".to_string(),
                    "bob".to_string(),
                    "KNOWS".to_string(),
                    props([("since", Value::Integer(2020))]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
            ],
        }]
    );
}

#[test]
fn query_returns_star_with_distinct_order_skip_and_limit() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT * ORDER BY n SKIP 1 LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Node(NodeValue::new(
                "bob".to_string(),
                vec!["Person".to_string()],
                props([
                    ("active", Value::Boolean(true)),
                    ("age", Value::Integer(17)),
                    ("name", Value::String("Bob".to_string())),
                ]),
            ))],
        }]
    );
}

#[test]
fn query_returns_mixed_star_and_items() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) RETURN *, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "a".to_string(),
            "r".to_string(),
            "b".to_string(),
            "b.name".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Relationship(RelationshipValue::new(
                    "knows-1".to_string(),
                    "alice".to_string(),
                    "bob".to_string(),
                    "KNOWS".to_string(),
                    props([("since", Value::Integer(2020))]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_mixed_star_with_distinct_order_skip_and_limit() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT *, n.active AS active ORDER BY n SKIP 1 LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n".to_string(), "active".to_string()]);
    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values[1], Value::Boolean(true));
}

#[test]
fn query_executes_with_star_pass_through() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH * RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n.name".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_executes_where_before_with_star_and_return_star() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.active = true WITH * RETURN * ORDER BY n SKIP 1 LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Node(NodeValue::new(
                "bob".to_string(),
                vec!["Person".to_string()],
                props([
                    ("active", Value::Boolean(true)),
                    ("age", Value::Integer(17)),
                    ("name", Value::String("Bob".to_string())),
                ]),
            ))],
        }]
    );
}

#[test]
fn query_chains_multiple_match_clauses() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (a)-[:KNOWS]->(b:Person) \
             RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_combines_independent_match_clauses() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Bob'}) \
             RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_matches_comma_separated_patterns() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'}) RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_allows_later_match_where_to_reference_earlier_variables() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person) WHERE b.age > a.age \
             RETURN b.name ORDER BY b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_allows_later_match_property_map_to_reference_earlier_properties() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: a.name}) \
             RETURN b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_projects_entity_alias_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) WITH a AS user RETURN user.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_projects_scalar_alias_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) WITH a.name AS name RETURN name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_filters_with_projected_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH n.name AS name WHERE name = 'Alice' RETURN name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_skips_and_limits_with_projected_rows() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH n.name AS name SKIP 1 LIMIT 1 RETURN name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_orders_and_limits_with_projected_rows() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH n.name AS name ORDER BY name DESC LIMIT 1 RETURN name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_projects_count_alias_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH count(*) AS total RETURN total",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_groups_count_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH n.active AS active, count(*) AS total \
             RETURN active, total ORDER BY active",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::Null, Value::Integer(1)],
            },
            Record {
                values: vec![Value::Boolean(true), Value::Integer(2)],
            },
        ]
    );
}

#[test]
fn query_groups_count_by_graph_function_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH labels(n) AS labels, count(*) AS total \
             RETURN labels, total",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["labels".to_string(), "total".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::List(vec![Value::String("Person".to_string())]),
                Value::Integer(3),
            ],
        }]
    );
}

#[test]
fn query_uses_with_alias_in_later_match() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             WITH a AS user \
             MATCH (user)-[:KNOWS]->(friend:Person) \
             RETURN friend.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_projects_graph_function_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             WITH labels(n) AS labels \
             RETURN labels",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["labels".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Person".to_string())])],
        }]
    );
}

#[test]
fn query_calls_correlated_subquery_with_importing_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             CALL { WITH n RETURN n.name AS name } \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_calls_correlated_subquery_with_match() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) RETURN friend.name AS friend } \
             RETURN friend",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["friend".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_calls_correlated_subquery_with_aggregate_return() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) RETURN count(friend) AS friend_count } \
             RETURN n.name, friend_count ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n.name".to_string(), "friend_count".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string()), Value::Integer(1)],
            },
            Record {
                values: vec![Value::String("Bob".to_string()), Value::Integer(0)],
            },
            Record {
                values: vec![Value::String("Carol".to_string()), Value::Integer(0)],
            },
        ]
    );
}

#[test]
fn query_calls_correlated_subquery_with_aggregate_return_without_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) RETURN count(*) } \
             RETURN * ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n".to_string(), "count(*)".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![
                    Value::Node(NodeValue::new(
                        "alice".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(30)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    )),
                    Value::Integer(1),
                ],
            },
            Record {
                values: vec![
                    Value::Node(NodeValue::new(
                        "bob".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(17)),
                            ("name", Value::String("Bob".to_string())),
                        ]),
                    )),
                    Value::Integer(0),
                ],
            },
            Record {
                values: vec![
                    Value::Node(NodeValue::new(
                        "carol".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("age", Value::Integer(41)),
                            ("name", Value::String("Carol".to_string())),
                        ]),
                    )),
                    Value::Integer(0),
                ],
            },
        ]
    );
}

#[test]
fn query_calls_correlated_subquery_with_graph_function_return_without_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN labels(n) } \
             RETURN *",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n".to_string(), "labels(n)".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::List(vec![Value::String("Person".to_string())]),
            ],
        }]
    );
}

#[test]
fn query_calls_correlated_subquery_with_property_return_without_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN n.name } \
             RETURN *",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n".to_string(), "n.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::String("Alice".to_string()),
            ],
        }]
    );
}

#[test]
fn query_calls_correlated_subquery_with_scalar_expression_return() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN n.age + 1 AS next_age } \
             RETURN next_age",
            Params::new(),
        )
        .expect("call subquery with scalar expression return");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );
}

#[test]
fn query_calls_correlated_subquery_with_mixed_star_return() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN *, n.name AS name } \
             RETURN name",
            Params::new(),
        )
        .expect("call subquery with mixed star return");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_calls_correlated_subquery_with_property_wildcard_return_without_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN n.* } \
             RETURN *",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n".to_string(), "n.*".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("age", Value::Integer(30)),
                    ("name", Value::String("Alice".to_string())),
                ])),
            ],
        }]
    );
}

#[test]
fn query_calls_subquery_with_order_by_and_limit() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) MATCH (c:Person {name: 'Carol'}) \
             CREATE (a)-[:KNOWS]->(c)",
            Params::new(),
        )
        .expect("create second friend");

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) RETURN friend.name AS friend ORDER BY friend DESC LIMIT 1 } \
             RETURN friend",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["friend".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_matches_after_call_subquery() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) RETURN friend.name AS friendName } \
             MATCH (friend:Person {name: friendName}) \
             RETURN friend.name",
            Params::new(),
        )
        .expect("match after CALL subquery");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_unwinds_after_call_subquery() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN [n.name, 'Carol'] AS names } \
             UNWIND names AS name \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("unwind after CALL subquery");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_projects_with_after_call_subquery() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             CALL { WITH n RETURN n.name AS name } \
             WITH name WHERE name <> 'Bob' \
             RETURN name ORDER BY name DESC LIMIT 1",
            Params::new(),
        )
        .expect("WITH after CALL subquery");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_matches_after_with_after_call_subquery() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN n.name AS name } \
             WITH name \
             MATCH (friend:Person {name: name}) \
             RETURN friend.name",
            Params::new(),
        )
        .expect("MATCH after WITH after CALL subquery");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_calls_subquery_with_import_where() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             CALL { WITH n WHERE n.active RETURN n.name AS name } \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
        ]
    );
}

#[test]
fn query_returns_count_star() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN count(*)", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["count(*)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_count_variable_with_where_and_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.active = true RETURN count(n) AS active",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["active".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_variable_with_default_column() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (a)-[r]->(b) RETURN count(DISTINCT b)", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["count(DISTINCT b)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_variable_with_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(DISTINCT n) AS total",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["total".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_count_property_with_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(n.active) AS active",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["active".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_count_property_with_default_column() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN count(n.name)", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["count(n.name)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_property_with_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(DISTINCT n.active) AS active_values",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["active_values".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_property_with_default_column() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(DISTINCT n.name)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["count(DISTINCT n.name)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_count_zero_for_no_matches() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Missing) RETURN count(*)", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["count(*)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(0)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_star() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person), (m:Person) WITH n RETURN count(DISTINCT *) AS total",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["total".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_zero_for_no_matches() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Missing) RETURN count(DISTINCT n)", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["count(DISTINCT n)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(0)],
        }]
    );
}

#[test]
fn query_returns_count_property_zero_for_no_matches() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Missing) RETURN count(n.name)", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["count(n.name)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(0)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_property_zero_for_no_matches() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Missing) RETURN count(DISTINCT n.name)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["count(DISTINCT n.name)".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(0)],
        }]
    );
}

#[test]
fn query_orders_by_returned_count_expressions() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let star = graph
        .query(
            "MATCH (n:Person) RETURN count(*) ORDER BY count(*)",
            Params::new(),
        )
        .expect("query");
    let variable = graph
        .query(
            "MATCH (n:Person) RETURN count(n) AS total ORDER BY count(n)",
            Params::new(),
        )
        .expect("query");
    let distinct = graph
        .query(
            "MATCH (n:Person) RETURN count(DISTINCT n) AS total ORDER BY count(DISTINCT n)",
            Params::new(),
        )
        .expect("query");
    let property = graph
        .query(
            "MATCH (n:Person) RETURN count(n.name) AS total ORDER BY count(n.name)",
            Params::new(),
        )
        .expect("query");
    let distinct_property = graph
        .query(
            "MATCH (n:Person) RETURN count(DISTINCT n.name) AS total ORDER BY count(DISTINCT n.name)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(star.columns, vec!["count(*)".to_string()]);
    assert_eq!(
        star.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
    assert_eq!(variable.columns, vec!["total".to_string()]);
    assert_eq!(
        variable.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
    assert_eq!(distinct.columns, vec!["total".to_string()]);
    assert_eq!(
        distinct.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
    assert_eq!(property.columns, vec!["total".to_string()]);
    assert_eq!(
        property.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
    assert_eq!(distinct_property.columns, vec!["total".to_string()]);
    assert_eq!(
        distinct_property.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_orders_by_non_projected_count_expression_for_aggregate_return() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(n) AS total ORDER BY count(*)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["total".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_groups_count_by_property_value() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.active, count(n) AS total ORDER BY n.active",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n.active".to_string(), "total".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::Null, Value::Integer(1)],
            },
            Record {
                values: vec![Value::Boolean(true), Value::Integer(2)],
            },
        ]
    );
}

#[test]
fn query_calls_subquery_with_unwind() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n UNWIND [n.name, 'Carol'] AS name RETURN name } \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("call subquery with unwind");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_calls_subquery_with_unwind_after_match() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) UNWIND [n.name, friend.name] AS name RETURN name } \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("call subquery with unwind after match");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
        ]
    );
}

#[test]
fn query_calls_subquery_with_inner_with_projection() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) WITH friend.name AS name RETURN name } \
             RETURN name",
            Params::new(),
        )
        .expect("call subquery with inner WITH projection");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_calls_subquery_with_inner_with_where() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) WITH friend.name AS name WHERE name = 'Bob' RETURN name } \
             RETURN name",
            Params::new(),
        )
        .expect("call subquery with inner WITH WHERE");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_calls_subquery_with_inner_with_order_and_limit() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) MATCH (c:Person {name: 'Carol'}) \
             CREATE (a)-[:KNOWS]->(c)",
            Params::new(),
        )
        .expect("create second friend");

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n MATCH (n)-[:KNOWS]->(friend:Person) WITH friend.name AS name ORDER BY name DESC LIMIT 1 RETURN name } \
             RETURN name",
            Params::new(),
        )
        .expect("call subquery with inner WITH ORDER BY and LIMIT");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_calls_subquery_with_unwind_after_inner_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n WITH [n.name, 'Carol'] AS names UNWIND names AS name RETURN name } \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("call subquery with UNWIND after inner WITH");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_calls_subquery_with_match_after_inner_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n WITH n.name AS name MATCH (user:Person {name: name}) RETURN user.name AS name } \
             RETURN name",
            Params::new(),
        )
        .expect("call subquery with MATCH after inner WITH");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_calls_subquery_with_consecutive_inner_with_clauses() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n WITH n.name AS name WITH [name, 'Carol'] AS names UNWIND names AS name RETURN name } \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("call subquery with consecutive inner WITH clauses");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_groups_count_by_node_entity() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN count(n), n", Params::new())
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["count(n)".to_string(), "n".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![
                    Value::Integer(1),
                    Value::Node(NodeValue::new(
                        "alice".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(30)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    )),
                ],
            },
            Record {
                values: vec![
                    Value::Integer(1),
                    Value::Node(NodeValue::new(
                        "bob".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(17)),
                            ("name", Value::String("Bob".to_string())),
                        ]),
                    )),
                ],
            },
            Record {
                values: vec![
                    Value::Integer(1),
                    Value::Node(NodeValue::new(
                        "carol".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("age", Value::Integer(41)),
                            ("name", Value::String("Carol".to_string())),
                        ]),
                    )),
                ],
            },
        ]
    );
}

#[test]
fn query_matches_variable_length_relationship_endpoints() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Carol'})-[*]->(b:Person) RETURN b.name ORDER BY b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["b.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
        ]
    );
}

#[test]
fn query_matches_typed_variable_length_relationships() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[:KNOWS*]->(b:Person) RETURN b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["b.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_matches_chained_pattern_with_anonymous_intermediate_node() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (a:Person {name: 'Bob'}) MATCH (c:Person {name: 'Carol'}) \
             CREATE (a)-[:KNOWS]->(c)",
            Params::new(),
        )
        .expect("create second hop");

    let result = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->()-[:KNOWS]->(c:Person) \
             RETURN c.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_matches_zero_length_variable_length_range() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[*0..1]->(b:Person) RETURN b.name ORDER BY b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["b.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
        ]
    );
}

#[test]
fn query_respects_variable_length_range_bounds() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Carol'})-[*1..1]->(b:Person) RETURN b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["b.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_respects_variable_length_range_lower_bound() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Carol'})-[*2..]->(b:Person) RETURN b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["b.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_optional_match_returns_null_for_missing_node() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("OPTIONAL MATCH (n:Missing) RETURN n, n.name", Params::new())
        .expect("query");

    assert_eq!(result.columns, vec!["n".to_string(), "n.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Null, Value::Null],
        }]
    );
}

#[test]
fn query_optional_match_returns_nulls_for_missing_relationship_pattern() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "OPTIONAL MATCH (a:Person {name: 'Alice'})-[r:LIKES]->(b) RETURN a, r, b",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["a".to_string(), "r".to_string(), "b".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Null, Value::Null, Value::Null],
        }]
    );
}

#[test]
fn query_optional_match_counts_null_binding_rows() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "OPTIONAL MATCH (n:Missing) RETURN count(n), count(*)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["count(n)".to_string(), "count(*)".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(0), Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_multiple_count_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(*), count(n), count(n.active), count(DISTINCT n.active)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "count(*)".to_string(),
            "count(n)".to_string(),
            "count(n.active)".to_string(),
            "count(DISTINCT n.active)".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Integer(3),
                Value::Integer(3),
                Value::Integer(2),
                Value::Integer(1),
            ],
        }]
    );
}

#[test]
fn query_returns_count_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(n.age + 1) AS adjusted_ages",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_count_distinct_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN count(DISTINCT n.age % 2) AS parity_count",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_sum_property() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN sum(n.age) AS total_age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["total_age".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(88)],
        }]
    );
}

#[test]
fn query_returns_avg_property() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN avg(n.age) AS avg_age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["avg_age".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(88.0 / 3.0)],
        }]
    );
}

#[test]
fn query_returns_sum_and_avg_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN sum(n.age + 1) AS total, avg(n.age + 1) AS avg_age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(91), Value::Float(91.0 / 3.0)],
        }]
    );
}

#[test]
fn query_returns_sum_and_avg_distinct_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person), (m:Person) RETURN sum(DISTINCT n.age % 2) AS parity_sum, avg(DISTINCT n.age % 2) AS parity_avg",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(1), Value::Float(0.5)],
        }]
    );
}

#[test]
fn query_returns_min_and_max_property() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN min(n.age) AS youngest, max(n.age) AS oldest",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(17), Value::Integer(41)],
        }]
    );
}

#[test]
fn query_returns_min_and_max_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN min(n.name + '!') AS first, max(n.age + 1) AS oldest",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice!".to_string()), Value::Integer(42)],
        }]
    );
}

#[test]
fn query_returns_min_and_max_distinct_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person), (m:Person) RETURN min(DISTINCT n.name + '!') AS first, max(DISTINCT n.age % 2) AS parity",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice!".to_string()), Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_collect_property() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN collect(n.name) AS names",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
                Value::String("Carol".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_returns_collect_variable() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN collect(n) AS people",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "carol".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("age", Value::Integer(41)),
                        ("name", Value::String("Carol".to_string())),
                    ]),
                )),
            ])],
        }]
    );
}

#[test]
fn query_returns_collect_distinct_property() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "CREATE (n:Tag {color: 'red'}) RETURN n.color",
            Params::new(),
        )
        .expect("create red tag");
    graph
        .query(
            "CREATE (n:Tag {color: 'red'}) RETURN n.color",
            Params::new(),
        )
        .expect("create duplicate red tag");
    graph
        .query(
            "CREATE (n:Tag {color: 'blue'}) RETURN n.color",
            Params::new(),
        )
        .expect("create blue tag");

    let result = graph
        .query(
            "MATCH (n:Tag) RETURN collect(DISTINCT n.color) AS colors",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("red".to_string()),
                Value::String("blue".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_returns_collect_distinct_variable() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person), (m:Person) RETURN collect(DISTINCT n) AS people",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "carol".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("age", Value::Integer(41)),
                        ("name", Value::String("Carol".to_string())),
                    ]),
                )),
            ])],
        }]
    );
}

#[test]
fn query_returns_collect_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN collect(n.name + '!') AS names",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("Alice!".to_string()),
                Value::String("Bob!".to_string()),
                Value::String("Carol!".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_returns_collect_distinct_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person), (m:Person) RETURN collect(DISTINCT n.age % 2) AS parity",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::Integer(0), Value::Integer(1)])],
        }]
    );
}

#[test]
fn query_returns_scalar_literals() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, 1 AS one, true AS ok ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n.name".to_string(), "one".to_string(), "ok".to_string()]
    );
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values.clone())
            .collect::<Vec<_>>(),
        vec![
            vec![
                Value::String("Alice".to_string()),
                Value::Integer(1),
                Value::Boolean(true),
            ],
            vec![
                Value::String("Bob".to_string()),
                Value::Integer(1),
                Value::Boolean(true),
            ],
            vec![
                Value::String("Carol".to_string()),
                Value::Integer(1),
                Value::Boolean(true),
            ],
        ]
    );
}

#[test]
fn query_returns_scalar_parameter_with_alias() {
    let fixture = Fixture::new();
    let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, $tag AS tag ORDER BY n.name",
            params,
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n.name".to_string(), "tag".to_string()]
    );
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[1].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("person".to_string()),
            Value::String("person".to_string()),
            Value::String("person".to_string()),
        ]
    );
}

#[test]
fn query_returns_addition_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age + 1 AS next_age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );
}

#[test]
fn query_returns_string_and_list_concatenation() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN 'Hello, ' + n.name AS greeting, ['a'] + ['b', 'c'] AS letters",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Hello, Alice".to_string()),
                Value::List(vec![
                    Value::String("a".to_string()),
                    Value::String("b".to_string()),
                    Value::String("c".to_string()),
                ]),
            ],
        }]
    );
}

#[test]
fn query_returns_arithmetic_expression_with_precedence() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age - 10 * 2 AS score",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(10)],
        }]
    );
}

#[test]
fn query_returns_unary_arithmetic_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN -n.age AS negative_age, +n.age AS positive_age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(-30), Value::Integer(30)],
        }]
    );
}

#[test]
fn query_returns_modulo_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age % 7 AS remainder, 7.5 % 2 AS float_remainder, 10 + 8 % 3 * 2 AS precedence",
            Params::new(),
        )
        .expect("query");
    let zero_error = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age % 0",
            Params::new(),
        )
        .expect_err("modulo by zero");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2), Value::Float(1.5), Value::Integer(14)],
        }]
    );
    assert!(matches!(zero_error, Error::Validation(message) if message.contains("modulo by zero")));
}

#[test]
fn query_returns_parenthesized_arithmetic_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN (n.age - 10) * 2 AS score",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(40)],
        }]
    );
}

#[test]
fn query_returns_parenthesized_case_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN (CASE WHEN n.active THEN n.age ELSE 0 END) + 1 AS value",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["value".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );
}

#[test]
fn query_returns_case_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, CASE WHEN n.age >= 18 THEN 'adult' ELSE 'minor' END AS kind ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![
                    Value::String("Alice".to_string()),
                    Value::String("adult".to_string()),
                ],
            },
            Record {
                values: vec![
                    Value::String("Bob".to_string()),
                    Value::String("minor".to_string()),
                ],
            },
            Record {
                values: vec![
                    Value::String("Carol".to_string()),
                    Value::String("adult".to_string()),
                ],
            },
        ]
    );
}

#[test]
fn query_returns_case_expression_without_else_as_null() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, CASE WHEN n.age < 18 THEN 'minor' END AS kind ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string()), Value::Null],
            },
            Record {
                values: vec![
                    Value::String("Bob".to_string()),
                    Value::String("minor".to_string()),
                ],
            },
            Record {
                values: vec![Value::String("Carol".to_string()), Value::Null],
            },
        ]
    );
}

#[test]
fn query_returns_case_expression_with_nested_case_result() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN CASE WHEN n.active THEN CASE WHEN n.age >= 18 THEN 'adult' ELSE 'minor' END ELSE 'inactive' END AS status",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["status".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("adult".to_string())],
        }]
    );
}

#[test]
fn query_returns_boolean_scalar_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             RETURN n.name, n.age >= 18 AND n.active = true AS adult \
             ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n.name".to_string(), "adult".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string()), Value::Boolean(true)],
            },
            Record {
                values: vec![Value::String("Bob".to_string()), Value::Boolean(false)],
            },
            Record {
                values: vec![Value::String("Carol".to_string()), Value::Boolean(false)],
            },
        ]
    );
}

#[test]
fn query_returns_xor_boolean_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN true XOR true AND false XOR false AS value",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Boolean(true)],
        }]
    );
}

#[test]
fn query_orders_by_unprojected_scalar_literal() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name ORDER BY 1", Params::new())
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_returns_and_filters_with_exists_predicate() {
    let fixture = Fixture::new();

    let projected = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN exists(n.age) AS has_age, exists(n.nickname) AS has_nickname",
            Params::new(),
        )
        .expect("project exists predicate");
    let filtered = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE exists(n.age) AND NOT exists(n.nickname) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("filter exists predicate");

    assert_eq!(
        projected.rows,
        vec![Record {
            values: vec![Value::Boolean(true), Value::Boolean(false)],
        }]
    );
    assert_eq!(
        filtered.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_filters_with_exists_match_subquery() {
    let fixture = Fixture::new();

    let has_friend = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE EXISTS { MATCH (n)-[:KNOWS]->(:Person) } RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("filter with EXISTS subquery");
    let has_no_friend = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE NOT EXISTS { MATCH (n)-[:KNOWS]->(:Person) } RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("filter with negated EXISTS subquery");

    assert_eq!(
        has_friend.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
    assert_eq!(
        has_no_friend.rows,
        vec![
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_filters_with_exists_pattern_subquery() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE EXISTS { (n)-[:KNOWS]->(:Person) } RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("filter with EXISTS pattern subquery");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_filters_with_exists_pattern_subquery_where() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE EXISTS { (n)-[:KNOWS]->(friend:Person) WHERE friend.name = 'Bob' } RETURN n.name",
            Params::new(),
        )
        .expect("filter with EXISTS pattern subquery WHERE");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_projects_boolean_scalar_expression_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             WITH n.name AS name, n.age >= 18 AND n.active = true AS adult \
             RETURN name, adult ORDER BY name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["name".to_string(), "adult".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string()), Value::Boolean(true)],
            },
            Record {
                values: vec![Value::String("Bob".to_string()), Value::Boolean(false)],
            },
            Record {
                values: vec![Value::String("Carol".to_string()), Value::Boolean(false)],
            },
        ]
    );
}

#[test]
fn query_orders_by_boolean_scalar_expression_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) \
             RETURN n.name, n.age >= 18 AND n.active = true AS adult \
             ORDER BY adult, n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .into_iter()
            .map(|row| row.values)
            .collect::<Vec<_>>(),
        vec![
            vec![Value::String("Bob".to_string()), Value::Boolean(false)],
            vec![Value::String("Carol".to_string()), Value::Boolean(false)],
            vec![Value::String("Alice".to_string()), Value::Boolean(true)],
        ]
    );
}

#[test]
fn query_returns_simple_case_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, CASE n.name WHEN 'Alice' THEN 'owner' ELSE 'member' END AS role ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![
                    Value::String("Alice".to_string()),
                    Value::String("owner".to_string()),
                ],
            },
            Record {
                values: vec![
                    Value::String("Bob".to_string()),
                    Value::String("member".to_string()),
                ],
            },
            Record {
                values: vec![
                    Value::String("Carol".to_string()),
                    Value::String("member".to_string()),
                ],
            },
        ]
    );
}

#[test]
fn query_returns_simple_case_expression_without_else_as_null() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, CASE n.name WHEN 'Alice' THEN 'owner' END AS role ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![
                    Value::String("Alice".to_string()),
                    Value::String("owner".to_string()),
                ],
            },
            Record {
                values: vec![Value::String("Bob".to_string()), Value::Null],
            },
            Record {
                values: vec![Value::String("Carol".to_string()), Value::Null],
            },
        ]
    );
}

#[test]
fn query_returns_coalesce_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN coalesce(n.nickname, n.name, 'unknown') AS display_name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["display_name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_returns_string_case_function_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN toLower(n.name) AS lower_name, toUpper(n.name) AS upper_name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["lower_name".to_string(), "upper_name".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("alice".to_string()),
                Value::String("ALICE".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_to_string_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN toString(n.name) AS name_text, toString(n.age) AS age_text, toString(2.5) AS float_text, toString(true) AS bool_text",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "name_text".to_string(),
            "age_text".to_string(),
            "float_text".to_string(),
            "bool_text".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("30".to_string()),
                Value::String("2.5".to_string()),
                Value::String("true".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_to_integer_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN toInteger('42') AS string_integer, toInteger(2.9) AS float_integer, toInteger(true) AS bool_integer, toInteger(7) AS integer",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "string_integer".to_string(),
            "float_integer".to_string(),
            "bool_integer".to_string(),
            "integer".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Integer(42),
                Value::Integer(2),
                Value::Integer(1),
                Value::Integer(7),
            ],
        }]
    );
}

#[test]
fn query_returns_to_float_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN toFloat('42.5') AS string_float, toFloat(7) AS integer_float, toFloat(2.5) AS float, toFloat(true) AS bool_float",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "string_float".to_string(),
            "integer_float".to_string(),
            "float".to_string(),
            "bool_float".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Float(42.5),
                Value::Float(7.0),
                Value::Float(2.5),
                Value::Float(1.0),
            ],
        }]
    );
}

#[test]
fn query_returns_to_boolean_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN toBoolean('true') AS string_true, toBoolean('false') AS string_false, toBoolean(1) AS integer_true, toBoolean(0) AS integer_false, toBoolean(true) AS boolean",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "string_true".to_string(),
            "string_false".to_string(),
            "integer_true".to_string(),
            "integer_false".to_string(),
            "boolean".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true),
            ],
        }]
    );
}

#[test]
fn query_returns_or_null_conversion_expressions() {
    let fixture = Fixture::new();
    let params = Params::from([(
        "items".to_string(),
        Value::List(vec![Value::String("x".to_string())]),
    )]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN toStringOrNull(n.name) AS name_text, toStringOrNull($items) AS list_text, toIntegerOrNull('42') AS string_integer, toIntegerOrNull('bad') AS bad_integer, toFloatOrNull('42.5') AS string_float, toFloatOrNull($items) AS list_float, toBooleanOrNull('true') AS string_bool, toBooleanOrNull('maybe') AS bad_bool",
            params,
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "name_text".to_string(),
            "list_text".to_string(),
            "string_integer".to_string(),
            "bad_integer".to_string(),
            "string_float".to_string(),
            "list_float".to_string(),
            "string_bool".to_string(),
            "bad_bool".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::Null,
                Value::Integer(42),
                Value::Null,
                Value::Float(42.5),
                Value::Null,
                Value::Boolean(true),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_list_predicate_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN any(x IN [1, 2, 3] WHERE x > 2) AS any_large, all(x IN [1, 2, 3] WHERE x > 0) AS all_positive, none(x IN [1, 2, 3] WHERE x < 0) AS none_negative, single(x IN [1, 2, 3] WHERE x = 2) AS single_two, any(x IN [] WHERE x > 0) AS empty_any, all(x IN [] WHERE x > 0) AS empty_all, any(x IN n.missing WHERE x > 0) AS null_any",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "any_large".to_string(),
            "all_positive".to_string(),
            "none_negative".to_string(),
            "single_two".to_string(),
            "empty_any".to_string(),
            "empty_all".to_string(),
            "null_any".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_list_predicate_with_exists_subquery() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'})
             RETURN any(name IN ['Bob', 'Carol'] WHERE EXISTS {
                 MATCH (n)-[:KNOWS]->(friend:Person {name: name})
             }) AS has_named_friend",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["has_named_friend".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Boolean(true)],
        }]
    );
}

#[test]
fn query_returns_list_comprehension_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN [x IN [1, 2, 3, 4] WHERE x > 2 | x * 10] AS filtered_mapped, [x IN [1, 2, 3] | x + 1] AS mapped, [x IN [] WHERE x > 0 | x] AS empty_list, [x IN n.missing WHERE x > 0 | x] AS null_list",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "filtered_mapped".to_string(),
            "mapped".to_string(),
            "empty_list".to_string(),
            "null_list".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::List(vec![Value::Integer(30), Value::Integer(40)]),
                Value::List(vec![
                    Value::Integer(2),
                    Value::Integer(3),
                    Value::Integer(4),
                ]),
                Value::List(vec![]),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_is_empty_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN isEmpty('') AS empty_string, isEmpty(n.name) AS name_empty, isEmpty([]) AS empty_list, isEmpty({}) AS empty_map, isEmpty(n.nickname) AS missing_empty",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "empty_string".to_string(),
            "name_empty".to_string(),
            "empty_list".to_string(),
            "empty_map".to_string(),
            "missing_empty".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_list_accessor_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN head(['a', 'b']) AS first, last(['a', 'b']) AS final, tail(['a', 'b', 'c']) AS rest, head([]) AS empty_first, last([]) AS empty_last, tail([]) AS empty_tail, head(n.nickname) AS missing_first",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "first".to_string(),
            "final".to_string(),
            "rest".to_string(),
            "empty_first".to_string(),
            "empty_last".to_string(),
            "empty_tail".to_string(),
            "missing_first".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("a".to_string()),
                Value::String("b".to_string()),
                Value::List(vec![
                    Value::String("b".to_string()),
                    Value::String("c".to_string()),
                ]),
                Value::Null,
                Value::Null,
                Value::List(vec![]),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_range_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN range(1, 4) AS ascending, range(2, 8, 3) AS stepped, range(5, 1, -2) AS descending, range(1, 5, -1) AS empty_range, range(n.nickname, 4) AS missing_range",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "ascending".to_string(),
            "stepped".to_string(),
            "descending".to_string(),
            "empty_range".to_string(),
            "missing_range".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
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
                Value::List(vec![
                    Value::Integer(5),
                    Value::Integer(3),
                    Value::Integer(1),
                ]),
                Value::List(vec![]),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_returns_list_index_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let params = Params::from([
        (
            "items".to_string(),
            Value::List(vec![Value::Integer(10), Value::Integer(20)]),
        ),
        (
            "tags".to_string(),
            Value::List(vec![
                Value::String("new".to_string()),
                Value::String("remote".to_string()),
            ]),
        ),
    ]);

    let result = graph
        .query(
            "CREATE (n:Person {name: 'Dave', tags: $tags}) RETURN ['a', 'b', 'c'][0] AS first, ['a', 'b', 'c'][-1] AS last, ['a'][5] AS missing, $items[1] AS param_item, range(2, 6, 2)[1] AS range_item, n.tags[1] AS tag",
            params,
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "first".to_string(),
            "last".to_string(),
            "missing".to_string(),
            "param_item".to_string(),
            "range_item".to_string(),
            "tag".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("a".to_string()),
                Value::String("c".to_string()),
                Value::Null,
                Value::Integer(20),
                Value::Integer(4),
                Value::String("remote".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_function_result_list_index_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN split(n.name, 'i')[0] AS prefix",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Al".to_string())],
        }]
    );
}

#[test]
fn query_returns_list_slice_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();
    let params = Params::from([
        (
            "items".to_string(),
            Value::List(vec![
                Value::Integer(10),
                Value::Integer(20),
                Value::Integer(30),
                Value::Integer(40),
            ]),
        ),
        (
            "tags".to_string(),
            Value::List(vec![
                Value::String("new".to_string()),
                Value::String("remote".to_string()),
                Value::String("contract".to_string()),
            ]),
        ),
    ]);

    let result = graph
        .query(
            "CREATE (n:Person {name: 'Dave', tags: $tags}) RETURN ['a', 'b', 'c', 'd'][1..3] AS middle, ['a', 'b', 'c'][..2] AS prefix, ['a', 'b', 'c'][1..] AS suffix, ['a', 'b', 'c'][-2..-1] AS negative_slice, ['a'][2..5] AS empty_slice, $items[1..3] AS param_slice, n.tags[1..] AS tag_slice",
            params,
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "middle".to_string(),
            "prefix".to_string(),
            "suffix".to_string(),
            "negative_slice".to_string(),
            "empty_slice".to_string(),
            "param_slice".to_string(),
            "tag_slice".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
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
                Value::List(vec![]),
                Value::List(vec![Value::Integer(20), Value::Integer(30)]),
                Value::List(vec![
                    Value::String("remote".to_string()),
                    Value::String("contract".to_string()),
                ]),
            ],
        }]
    );
}

#[test]
fn query_returns_size_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN size(n.name) AS name_size, size(['a', 'b', 'c']) AS list_size",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["name_size".to_string(), "list_size".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(5), Value::Integer(3)],
        }]
    );
}

#[test]
fn query_returns_substring_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN substring(n.name, 1, 3) AS middle, substring(n.name, 2) AS suffix",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["middle".to_string(), "suffix".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("lic".to_string()),
                Value::String("ice".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_replace_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN replace(n.name, 'li', 'LI') AS replaced",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["replaced".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("ALIce".to_string())],
        }]
    );
}

#[test]
fn query_returns_trim_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN trim('  Alice  ') AS trimmed, lTrim('  Alice  ') AS left_trimmed, rTrim('  Alice  ') AS right_trimmed",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "trimmed".to_string(),
            "left_trimmed".to_string(),
            "right_trimmed".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Alice  ".to_string()),
                Value::String("  Alice".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_split_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN split(n.name, 'i') AS parts",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["parts".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("Al".to_string()),
                Value::String("ce".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_returns_left_and_right_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN left(n.name, 2) AS prefix, right(n.name, 3) AS suffix",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["prefix".to_string(), "suffix".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Al".to_string()),
                Value::String("ice".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_reverse_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN reverse(n.name) AS reversed",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["reversed".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("ecilA".to_string())],
        }]
    );
}

#[test]
fn query_returns_abs_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN abs(-7) AS positive_integer, abs(-2.5) AS positive_float",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["positive_integer".to_string(), "positive_float".to_string(),]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(7), Value::Float(2.5)],
        }]
    );
}

#[test]
fn query_returns_ceil_and_floor_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN ceil(2.1) AS rounded_up, floor(2.9) AS rounded_down",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["rounded_up".to_string(), "rounded_down".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(3.0), Value::Float(2.0)],
        }]
    );
}

#[test]
fn query_returns_sign_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN sign(-7) AS negative, sign(0) AS zero, sign(2.5) AS positive",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "negative".to_string(),
            "zero".to_string(),
            "positive".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(-1), Value::Integer(0), Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_sqrt_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN sqrt(9) AS integer_root, sqrt(2.25) AS float_root",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["integer_root".to_string(), "float_root".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(3.0), Value::Float(1.5)],
        }]
    );
}

#[test]
fn query_returns_round_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN round(2.4) AS rounded_down, round(2.6) AS rounded_up",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["rounded_down".to_string(), "rounded_up".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(2.0), Value::Float(3.0)],
        }]
    );
}

#[test]
fn query_returns_log_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN log(1) AS zero, log(2.718281828459045) AS one",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["zero".to_string(), "one".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(0.0), Value::Float(1.0)],
        }]
    );
}

#[test]
fn query_returns_log10_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN log10(1) AS zero, log10(100) AS two",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["zero".to_string(), "two".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(0.0), Value::Float(2.0)],
        }]
    );
}

#[test]
fn query_returns_exp_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN exp(0) AS one, exp(1) AS e",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["one".to_string(), "e".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(1.0), Value::Float(std::f64::consts::E)],
        }]
    );
}

#[test]
fn query_returns_pi_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN pi() AS pi",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["pi".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(std::f64::consts::PI)],
        }]
    );
}

#[test]
fn query_returns_e_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN e() AS e",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["e".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(std::f64::consts::E)],
        }]
    );
}

#[test]
fn query_returns_degrees_and_radians_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN degrees(pi()) AS degrees, radians(180) AS radians",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["degrees".to_string(), "radians".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(180.0), Value::Float(std::f64::consts::PI),],
        }]
    );
}

#[test]
fn query_returns_trigonometric_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN sin(pi() / 2) AS sine, cos(0) AS cosine, tan(0) AS tangent, cot(pi() / 4) AS cotangent",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "sine".to_string(),
            "cosine".to_string(),
            "tangent".to_string(),
            "cotangent".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Float(1.0),
                Value::Float(1.0),
                Value::Float(0.0),
                Value::Float(1.0000000000000002),
            ],
        }]
    );
}

#[test]
fn query_returns_inverse_trigonometric_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN acos(1) AS arccosine, asin(1) AS arcsine, atan(1) AS arctangent",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "arccosine".to_string(),
            "arcsine".to_string(),
            "arctangent".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Float(0.0),
                Value::Float(std::f64::consts::FRAC_PI_2),
                Value::Float(std::f64::consts::FRAC_PI_4),
            ],
        }]
    );
}

#[test]
fn query_returns_atan2_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN atan2(1, 1) AS angle",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["angle".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(std::f64::consts::FRAC_PI_4)],
        }]
    );
}

#[test]
fn query_returns_haversin_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN haversin(pi()) AS haversine",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["haversine".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Float(1.0)],
        }]
    );
}

#[test]
fn query_returns_list_expression() {
    let fixture = Fixture::new();
    let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN [n.name, n.age, $tag] AS profile",
            params,
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("Alice".to_string()),
                Value::Integer(30),
                Value::String("person".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_returns_list_expression_with_case_element() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN [CASE WHEN n.active THEN n.name ELSE 'inactive' END] AS values",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["values".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Alice".to_string())])],
        }]
    );
}

#[test]
fn query_returns_pattern_comprehension() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             RETURN [(a)-[:KNOWS]->(b) | b.name] AS friends",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["friends".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Bob".to_string())])],
        }]
    );
}

#[test]
fn query_returns_pattern_comprehension_with_where() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             RETURN [(a)-[:KNOWS]->(b) WHERE b.age >= 18 | b.name] AS adult_friends",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![])],
        }]
    );
}

#[test]
fn query_returns_list_comprehension_case_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN [x IN [1, 2, 3] | CASE WHEN x > 1 THEN x * 10 ELSE 0 END] AS mapped",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::Integer(0),
                Value::Integer(20),
                Value::Integer(30),
            ])],
        }]
    );
}

#[test]
fn query_returns_reduce_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN reduce(total = 0, x IN [1, 2, 3] | total + x) AS sum",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["sum".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(6)],
        }]
    );
}

#[test]
fn query_returns_map_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN {name: n.name, age: n.age} AS profile",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Map(props([
                ("age", Value::Integer(30)),
                ("name", Value::String("Alice".to_string())),
            ]))],
        }]
    );
}

#[test]
fn query_returns_map_projection() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) \
             RETURN a { .name, agePlusOne: a.age + 1 } AS user, r { .since } AS rel",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["user".to_string(), "rel".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Map(props([
                    ("agePlusOne", Value::Integer(31)),
                    ("name", Value::String("Alice".to_string())),
                ])),
                Value::Map(props([("since", Value::Integer(2020))])),
            ],
        }]
    );
}

#[test]
fn query_returns_map_projection_with_all_properties() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n { .*, active: false } AS user",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Map(props([
                ("active", Value::Boolean(false)),
                ("age", Value::Integer(30)),
                ("name", Value::String("Alice".to_string())),
            ]))],
        }]
    );
}

#[test]
fn query_returns_map_projection_variable_selector() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) WITH n, n.name AS displayName \
             RETURN n { displayName } AS user",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Map(props([(
                "displayName",
                Value::String("Alice".to_string()),
            )]))],
        }]
    );
}

#[test]
fn query_returns_map_projection_entity_variable_selector() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'})-[r:KNOWS]->(friend:Person) \
             RETURN n { friend } AS user",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    match &result.rows[0].values[0] {
        Value::Map(values) => {
            assert!(matches!(values.get("friend"), Some(Value::Node(node)) if node.id == "bob"));
        }
        value => panic!("expected map projection, got {value:?}"),
    }
}

#[test]
fn query_returns_dynamic_property_expression() {
    let fixture = Fixture::new();
    let params = Params::from([("key".to_string(), Value::String("name".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n[$key] AS value",
            params,
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_matches_property_map_expression_values() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {age: 20 + 10})-[r:KNOWS {since: 2000 + 20}]->(m) \
             RETURN n.name, m.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_skips_and_limits_with_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 1 + 0 LIMIT 1 + 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_skips_and_limits_with_case_expressions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP CASE WHEN true THEN 1 ELSE 0 END LIMIT CASE WHEN true THEN 1 ELSE 2 END",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_unwinds_list_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) UNWIND [n.name, n.age] AS value RETURN value",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::Integer(30)],
            },
        ]
    );
}

#[test]
fn query_matches_after_unwind() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "UNWIND ['Alice', 'Carol'] AS name MATCH (n:Person {name: name}) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("match after unwind");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_unwinds_after_with_projection() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH collect(n.name) AS names UNWIND names AS name RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("unwind after WITH projection");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_projects_through_consecutive_with_clauses() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             WITH n.name AS name \
             WITH [name, 'Carol'] AS names \
             UNWIND names AS name \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("consecutive WITH clauses");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_calls_subquery_after_with_projection() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             WITH n \
             CALL { WITH n RETURN n.name AS name } \
             RETURN name",
            Params::new(),
        )
        .expect("CALL after WITH projection");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_calls_subquery_after_consecutive_with_clauses() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             WITH n.name AS name \
             WITH name \
             CALL { WITH name RETURN [name, 'Carol'] AS names } \
             UNWIND names AS name \
             RETURN name ORDER BY name",
            Params::new(),
        )
        .expect("CALL after consecutive WITH clauses");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_unwinds_case_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) UNWIND CASE WHEN n.active THEN [n.name] ELSE [] END AS value RETURN value",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_unions_distinct_results() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age < 40 RETURN n.name AS name \
             UNION \
             MATCH (n:Person) WHERE n.age > 20 RETURN n.name AS name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_union_all_preserves_duplicates() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.name AS name \
             UNION ALL \
             MATCH (n:Person {name: 'Alice'}) RETURN n.name AS name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
        ]
    );
}

#[test]
fn query_rejects_union_column_mismatch() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.name AS name \
             UNION \
             MATCH (n:Person {name: 'Bob'}) RETURN n.age AS age",
            Params::new(),
        )
        .expect_err("column mismatch should be rejected");

    assert!(matches!(
        error,
        Error::Validation(message) if message.contains("UNION query columns must match")
    ));
}

#[test]
fn query_returns_path_binding() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) RETURN p",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Path(littlegraph::PathValue {
                nodes: vec![
                    NodeValue::new(
                        "alice".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(30)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    ),
                    NodeValue::new(
                        "bob".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(17)),
                            ("name", Value::String("Bob".to_string())),
                        ]),
                    ),
                ],
                relationships: vec![RelationshipValue::new(
                    "knows-1".to_string(),
                    "alice".to_string(),
                    "bob".to_string(),
                    "KNOWS".to_string(),
                    props([("since", Value::Integer(2020))]),
                )],
            })],
        }]
    );
}

#[test]
fn query_returns_path_functions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person) \
             RETURN nodes(p) AS nodes, relationships(p) AS rels, length(p) AS length",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows[0].values,
        vec![
            Value::List(vec![
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
            ]),
            Value::List(vec![Value::Relationship(RelationshipValue::new(
                "knows-1".to_string(),
                "alice".to_string(),
                "bob".to_string(),
                "KNOWS".to_string(),
                props([("since", Value::Integer(2020))]),
            ))]),
            Value::Integer(1),
        ]
    );
}

#[test]
fn query_returns_path_binding_with_anonymous_elements() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = (:Person {name: 'Alice'})-[:KNOWS]->(:Person) RETURN length(p)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_variable_length_path_binding() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = (a:Person {name: 'Alice'})-[:KNOWS*1..2]->(b:Person) RETURN length(p)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_path_binding_with_variable_length_segment() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = (c:Person {name: 'Carol'})-[:LIKES]->(a:Person)-[:KNOWS*1..1]->(b:Person) \
             RETURN length(p)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_shortest_path() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = shortestPath((a:Person {name: 'Carol'})-[*]->(b:Person {name: 'Bob'})) \
             RETURN length(p) AS length",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_multi_segment_shortest_path() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = shortestPath((:Person {name: 'Carol'})-[:LIKES]->(:Person)-[:KNOWS]->(:Person {name: 'Bob'})) \
             RETURN length(p) AS length",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_returns_multi_segment_shortest_path_without_path_binding() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH shortestPath((a:Person {name: 'Carol'})-[:LIKES]->(:Person)-[:KNOWS]->(b:Person {name: 'Bob'})) \
             RETURN b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["b.name".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_returns_single_hop_shortest_path() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = shortestPath((a:Person {name: 'Alice'})-[:KNOWS]->(b:Person {name: 'Bob'})) \
             RETURN length(p) AS length",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );
}

#[test]
fn query_returns_single_hop_shortest_path_relationship_variable() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = shortestPath((a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'})) \
             RETURN type(r) AS rel_type",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("KNOWS".to_string())],
        }]
    );
}

#[test]
fn query_returns_shortest_path_without_path_binding() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH shortestPath((a:Person {name: 'Carol'})-[*]->(b:Person {name: 'Bob'})) \
             RETURN b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Bob".to_string())],
        }]
    );
}

#[test]
fn query_returns_all_shortest_paths() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH p = allShortestPaths((a:Person {name: 'Carol'})-[*]->(b:Person {name: 'Bob'})) \
             RETURN length(p) AS length",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(2)],
        }]
    );
}

#[test]
fn query_projects_addition_expression_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) WITH n.age + 1 AS next_age RETURN next_age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );
}

#[test]
fn query_returns_default_scalar_column_names() {
    let fixture = Fixture::new();
    let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN 'Alice\\'s', $tag",
            params,
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["'Alice\\'s'".to_string(), "$tag".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice's".to_string()),
                Value::String("person".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_graph_function_metadata() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN labels(a), type(r) AS rel_type",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["labels(a)".to_string(), "rel_type".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::List(vec![Value::String("Person".to_string())]),
                Value::String("KNOWS".to_string()),
            ],
        }]
    );
}

#[test]
fn query_rejects_graph_function_wrong_binding_kind() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let labels_error = graph
        .query("MATCH (a)-[r:KNOWS]->(b) RETURN labels(r)", Params::new())
        .expect_err("labels relationship");
    let type_error = graph
        .query("MATCH (n:Person) RETURN type(n)", Params::new())
        .expect_err("type node");

    assert!(matches!(labels_error, Error::Validation(message) if message.contains("labels")));
    assert!(matches!(type_error, Error::Validation(message) if message.contains("type")));
}

#[test]
fn query_returns_properties_function_maps() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN properties(a) AS node_props, properties(r)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["node_props".to_string(), "properties(r)".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("age", Value::Integer(30)),
                    ("name", Value::String("Alice".to_string())),
                ])),
                Value::Map(props([("since", Value::Integer(2020))])),
            ],
        }]
    );
}

#[test]
fn query_returns_property_wildcard_maps() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN a.*, r.* AS rel_props",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["a.*".to_string(), "rel_props".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("age", Value::Integer(30)),
                    ("name", Value::String("Alice".to_string())),
                ])),
                Value::Map(props([("since", Value::Integer(2020))])),
            ],
        }]
    );
}

#[test]
fn query_returns_keys_function_lists() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN keys(a) AS node_keys, keys(r)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["node_keys".to_string(), "keys(r)".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::List(vec![
                    Value::String("active".to_string()),
                    Value::String("age".to_string()),
                    Value::String("name".to_string()),
                ]),
                Value::List(vec![Value::String("since".to_string())]),
            ],
        }]
    );
}

#[test]
fn query_returns_element_id_function_values() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN elementId(a) AS node_id, elementId(r)",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["node_id".to_string(), "elementId(r)".to_string()]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("alice".to_string()),
                Value::String("knows-1".to_string()),
            ],
        }]
    );
}

#[test]
fn query_returns_id_start_node_and_end_node_functions() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS {since: 2020}]->(b:Person) \
             RETURN id(a) AS node_id, id(r) AS rel_id, startNode(r) AS start, endNode(r) AS end",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.columns,
        vec![
            "node_id".to_string(),
            "rel_id".to_string(),
            "start".to_string(),
            "end".to_string(),
        ]
    );
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::Integer(0),
                Value::Integer(0),
                Value::Node(NodeValue::new(
                    "alice".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(30)),
                        ("name", Value::String("Alice".to_string())),
                    ]),
                )),
                Value::Node(NodeValue::new(
                    "bob".to_string(),
                    vec!["Person".to_string()],
                    props([
                        ("active", Value::Boolean(true)),
                        ("age", Value::Integer(17)),
                        ("name", Value::String("Bob".to_string())),
                    ]),
                )),
            ],
        }]
    );
}

#[test]
fn query_rejects_missing_return_parameter_without_matching_rows() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n:Missing) RETURN $tag AS tag", Params::new())
        .expect_err("missing return parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("tag")));
}

#[test]
fn unsupported_write_statement_is_rejected_and_subsequent_read_still_works() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let error = graph
        .query("FOREACH (n IN [] | SET n.seen = true)", Params::new())
        .expect_err("write statement should be rejected");

    assert!(matches!(error, Error::UnsupportedWriteQuery(_)));

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.name",
            Params::new(),
        )
        .expect("read should still work");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_foreach_sets_property_from_list_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             FOREACH (tag IN ['first', 'second'] | SET n.tag = tag) \
             RETURN n.tag",
            Params::new(),
        )
        .expect("foreach update");

    assert_eq!(result.columns, vec!["n.tag".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("second".to_string())],
        }]
    );
}

#[test]
fn query_creates_node_and_reads_it_back() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "CREATE (n:Person {name: 'Dave', age: 22}) RETURN n.name",
            Params::new(),
        )
        .expect("create node");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("Dave".to_string())],
        }]
    );

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) RETURN n.age",
            Params::new(),
        )
        .expect("read created node");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(22)],
        }]
    );
}

#[test]
fn query_creates_node_property_from_case_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "CREATE (n:Person {name: 'Eve', status: CASE WHEN true THEN 'active' ELSE 'inactive' END}) \
             RETURN n.status",
            Params::new(),
        )
        .expect("create node property from case expression");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("active".to_string())],
        }]
    );
}

#[test]
fn query_create_node_returns_graph_functions() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "CREATE (n:Person:Employee {name: 'Dave', age: 22}) \
             RETURN labels(n) AS labels, properties(n) AS props, keys(n) AS keys, elementId(n) AS id",
            Params::new(),
        )
        .expect("create node and return graph functions");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![
                Value::List(vec![
                    Value::String("Person".to_string()),
                    Value::String("Employee".to_string()),
                ]),
                Value::Map(props([
                    ("age", Value::Integer(22)),
                    ("name", Value::String("Dave".to_string())),
                ])),
                Value::List(vec![
                    Value::String("age".to_string()),
                    Value::String("name".to_string()),
                ]),
                Value::String("node-3".to_string()),
            ],
        }]
    );
}

#[test]
fn query_create_node_returns_scalar_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "CREATE (n:Person {name: 'Eve'}) RETURN 1 + 2 AS total",
            Params::new(),
        )
        .expect("create node and return scalar expression");

    assert_eq!(created.columns, vec!["total".to_string()]);
    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::Integer(3)],
        }]
    );
}

#[test]
fn query_writes_list_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "CREATE (n:Person {name: 'Dave', tags: ['new', 'remote']}) RETURN n.name",
            Params::new(),
        )
        .expect("create node with list property");
    graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) SET n.scores = [1, 2, 3]",
            Params::new(),
        )
        .expect("set list property");

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) RETURN n.tags, n.scores",
            Params::new(),
        )
        .expect("read list properties");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![
                Value::List(vec![
                    Value::String("new".to_string()),
                    Value::String("remote".to_string()),
                ]),
                Value::List(vec![
                    Value::Integer(1),
                    Value::Integer(2),
                    Value::Integer(3),
                ]),
            ],
        }]
    );
}

#[test]
fn query_writes_list_comprehension_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.tags = [name IN ['alice', 'bob'] WHERE name STARTS WITH 'a' | toUpper(name)] \
             RETURN n.tags",
            Params::new(),
        )
        .expect("set list comprehension property");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("ALICE".to_string()),])],
        }]
    );
}

#[test]
fn query_writes_list_predicate_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.has_large_score = any(score IN [1, 2, 3] WHERE score > 2) \
             RETURN n.has_large_score",
            Params::new(),
        )
        .expect("set list predicate property");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Boolean(true)],
        }]
    );
}

#[test]
fn query_writes_reduce_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.total_score = reduce(total = 0, score IN [1, 2, 3] | total + score) \
             RETURN n.total_score",
            Params::new(),
        )
        .expect("set reduce property");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(6)],
        }]
    );
}

#[test]
fn query_writes_pattern_predicate_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.has_friend = CASE WHEN (n)-[:KNOWS]->(:Person) THEN true ELSE false END \
             RETURN n.has_friend",
            Params::new(),
        )
        .expect("set pattern predicate property");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Boolean(true)],
        }]
    );
}

#[test]
fn query_writes_exists_subquery_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.has_friend = CASE WHEN EXISTS { MATCH (n)-[:KNOWS]->(:Person) } THEN true ELSE false END \
             RETURN n.has_friend",
            Params::new(),
        )
        .expect("set EXISTS subquery property");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Boolean(true)],
        }]
    );
}

#[test]
fn query_writes_pattern_comprehension_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.friend_names = [(n)-[:KNOWS]->(friend) | friend.name] \
             RETURN n.friend_names",
            Params::new(),
        )
        .expect("set pattern comprehension property");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Bob".to_string())])],
        }]
    );
}

#[test]
fn query_writes_arithmetic_property_values() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "CREATE (n:Person {name: 'Dave', age: 20 + 2}) RETURN n.name",
            Params::new(),
        )
        .expect("create node with arithmetic property");
    graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) SET n.score = 10 * 2 + 1",
            Params::new(),
        )
        .expect("set arithmetic property");

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) RETURN n.age, n.score",
            Params::new(),
        )
        .expect("read arithmetic properties");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(22), Value::Integer(21)],
        }]
    );
}

#[test]
fn query_sets_property_from_matched_property_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n.age = n.age + 1 RETURN n.age",
            Params::new(),
        )
        .expect("set property from matched property expression");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );
}

#[test]
fn query_sets_property_from_case_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Bob'}) \
             SET n.status = CASE WHEN n.age >= 18 THEN 'adult' ELSE 'minor' END \
             RETURN n.status",
            Params::new(),
        )
        .expect("set property from case expression");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("minor".to_string())],
        }]
    );
}

#[test]
fn query_set_returns_scalar_expression_from_updated_property() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let result = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n.age = 31 RETURN n.age + 1 AS next_age",
            Params::new(),
        )
        .expect("set return scalar expression from updated property");

    assert_eq!(result.columns, vec!["next_age".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::Integer(32)],
        }]
    );
}

#[test]
fn query_creates_relationship_and_reads_it_back() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE (a)-[r:LIKES {since: 2024}]->(b) \
             RETURN type(r), r.since",
            Params::new(),
        )
        .expect("create relationship");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("LIKES".to_string()), Value::Integer(2024)],
        }]
    );

    let read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:LIKES]->(b:Person {name: 'Carol'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read created relationship");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(2024)],
        }]
    );
}

#[test]
fn query_creates_relationship_with_multiple_type_choices() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Bob'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE (a)-[r:LIKES|KNOWS {since: 2026}]->(b) \
             RETURN type(r) AS rel_type, r.since",
            Params::new(),
        )
        .expect("create relationship with multiple type choices");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("LIKES".to_string()), Value::Integer(2026)],
        }]
    );
}

#[test]
fn query_creates_chained_relationship_pattern() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Bob'}) \
             MATCH (c:Person {name: 'Carol'}) \
             CREATE (a)-[r1:LIKES {since: 2026}]->(b)-[r2:KNOWS {since: 2027}]->(c) \
             RETURN type(r1) AS first_type, type(r2) AS second_type",
            Params::new(),
        )
        .expect("create chained relationship pattern");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![
                Value::String("LIKES".to_string()),
                Value::String("KNOWS".to_string()),
            ],
        }]
    );
}

#[test]
fn query_create_relationship_binds_path_variable() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE p = (a)-[r:LIKES {since: 2026}]->(b) \
             RETURN length(p) AS length, type(r) AS rel_type",
            Params::new(),
        )
        .expect("create relationship and bind path variable");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::Integer(1), Value::String("LIKES".to_string())],
        }]
    );
}

#[test]
fn query_create_relationship_returns_path_functions() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE p = (a)-[r:LIKES {since: 2026}]->(b) \
             RETURN nodes(p) AS nodes, relationships(p) AS rels",
            Params::new(),
        )
        .expect("create relationship and return path functions");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![
                Value::List(vec![
                    Value::Node(NodeValue::new(
                        "alice".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("active", Value::Boolean(true)),
                            ("age", Value::Integer(30)),
                            ("name", Value::String("Alice".to_string())),
                        ]),
                    )),
                    Value::Node(NodeValue::new(
                        "carol".to_string(),
                        vec!["Person".to_string()],
                        props([
                            ("age", Value::Integer(41)),
                            ("name", Value::String("Carol".to_string())),
                        ]),
                    )),
                ]),
                Value::List(vec![Value::Relationship(RelationshipValue::new(
                    "relationship-2".to_string(),
                    "alice".to_string(),
                    "carol".to_string(),
                    "LIKES".to_string(),
                    props([("since", Value::Integer(2026))]),
                ))]),
            ],
        }]
    );
}

#[test]
fn query_create_relationship_return_star_includes_path_variable() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Bob'}) \
             CREATE p = (a)-[r:LIKES]->(b) \
             RETURN *",
            Params::new(),
        )
        .expect("create relationship and return star");

    assert_eq!(created.columns, vec!["p".to_string(), "r".to_string()]);
    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![
                Value::Path(littlegraph::PathValue {
                    nodes: vec![
                        NodeValue::new(
                            "alice".to_string(),
                            vec!["Person".to_string()],
                            props([
                                ("active", Value::Boolean(true)),
                                ("age", Value::Integer(30)),
                                ("name", Value::String("Alice".to_string())),
                            ]),
                        ),
                        NodeValue::new(
                            "bob".to_string(),
                            vec!["Person".to_string()],
                            props([
                                ("active", Value::Boolean(true)),
                                ("age", Value::Integer(17)),
                                ("name", Value::String("Bob".to_string())),
                            ]),
                        ),
                    ],
                    relationships: vec![RelationshipValue::new(
                        "relationship-2".to_string(),
                        "alice".to_string(),
                        "bob".to_string(),
                        "LIKES".to_string(),
                        props([]),
                    )],
                }),
                Value::Relationship(RelationshipValue::new(
                    "relationship-2".to_string(),
                    "alice".to_string(),
                    "bob".to_string(),
                    "LIKES".to_string(),
                    props([]),
                )),
            ],
        }]
    );
}

#[test]
fn query_create_relationship_returns_properties_and_keys() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE (a)-[r:LIKES {since: 2024, reason: 'review'}]->(b) \
             RETURN properties(r) AS props, keys(r) AS keys",
            Params::new(),
        )
        .expect("create relationship and return graph functions");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![
                Value::Map(props([
                    ("reason", Value::String("review".to_string())),
                    ("since", Value::Integer(2024)),
                ])),
                Value::List(vec![
                    Value::String("reason".to_string()),
                    Value::String("since".to_string()),
                ]),
            ],
        }]
    );
}

#[test]
fn query_creates_relationship_property_from_matched_property_expression() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE (a)-[r:LIKES {reason: a.name}]->(b) \
             RETURN r.reason",
            Params::new(),
        )
        .expect("create relationship property from matched property expression");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_creates_undirected_relationship_left_to_right() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) \
             MATCH (b:Person {name: 'Carol'}) \
             CREATE (a)-[r:LIKES {since: 2025}]-(b) \
             RETURN type(r), r.since",
            Params::new(),
        )
        .expect("create undirected relationship");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("LIKES".to_string()), Value::Integer(2025)],
        }]
    );

    let read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:LIKES]->(b:Person {name: 'Carol'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read created undirected relationship left-to-right");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(2025)],
        }]
    );
}

#[test]
fn query_sets_node_property_and_reads_it_back() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let updated = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n.age = 31 RETURN n.age",
            Params::new(),
        )
        .expect("set node property");

    assert_eq!(
        updated.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age",
            Params::new(),
        )
        .expect("read updated node");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(31)],
        }]
    );
}

#[test]
fn query_set_returns_node_properties_and_element_id() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let updated = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             SET n.age = 31 \
             RETURN properties(n) AS props, elementId(n) AS id",
            Params::new(),
        )
        .expect("set node property and return graph functions");

    assert_eq!(
        updated.rows,
        vec![Record {
            values: vec![
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("age", Value::Integer(31)),
                    ("name", Value::String("Alice".to_string())),
                ])),
                Value::String("alice".to_string()),
            ],
        }]
    );
}

#[test]
fn query_setting_node_property_to_null_removes_property() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n.age = null",
            Params::new(),
        )
        .expect("set node property to null");

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN properties(n), keys(n)",
            Params::new(),
        )
        .expect("read node properties");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![
                Value::Map(props([
                    ("active", Value::Boolean(true)),
                    ("name", Value::String("Alice".to_string())),
                ])),
                Value::List(vec![
                    Value::String("active".to_string()),
                    Value::String("name".to_string()),
                ]),
            ],
        }]
    );
}

#[test]
fn query_sets_node_label_and_matches_by_label() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n:Employee",
            Params::new(),
        )
        .expect("set node label");

    let read = graph
        .query(
            "MATCH (n:Employee {name: 'Alice'}) RETURN labels(n)",
            Params::new(),
        )
        .expect("read added label");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("Person".to_string()),
                Value::String("Employee".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_sets_multiple_node_labels_in_one_item() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n:Employee:Manager",
            Params::new(),
        )
        .expect("set multiple node labels");

    let read = graph
        .query(
            "MATCH (n:Employee:Manager {name: 'Alice'}) RETURN labels(n)",
            Params::new(),
        )
        .expect("read added labels");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::List(vec![
                Value::String("Person".to_string()),
                Value::String("Employee".to_string()),
                Value::String("Manager".to_string()),
            ])],
        }]
    );
}

#[test]
fn query_merges_node_properties_with_set_plus_equals() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n += {age: 31, city: 'Paris', active: null}",
            Params::new(),
        )
        .expect("merge node properties");

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age, n.city, n.active",
            Params::new(),
        )
        .expect("read merged node properties");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![
                Value::Integer(31),
                Value::String("Paris".to_string()),
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_merges_node_properties_with_map_projection() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let updated = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n += n{.name} RETURN properties(n) AS props",
            Params::new(),
        )
        .expect("merge node properties with map projection");

    assert_eq!(
        updated.rows,
        vec![Record {
            values: vec![Value::Map(props([
                ("active", Value::Boolean(true)),
                ("age", Value::Integer(30)),
                ("name", Value::String("Alice".to_string())),
            ]))],
        }]
    );
}

#[test]
fn query_replaces_node_properties_with_set_equals_map() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n = {name: 'Alice', city: 'Rome'}",
            Params::new(),
        )
        .expect("replace node properties");

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.name, n.city, n.age, n.active",
            Params::new(),
        )
        .expect("read replaced node properties");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Rome".to_string()),
                Value::Null,
                Value::Null,
            ],
        }]
    );
}

#[test]
fn query_sets_relationship_property_and_reads_it_back() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let updated = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             SET r.since = 2025 \
             RETURN r.since",
            Params::new(),
        )
        .expect("set relationship property");

    assert_eq!(
        updated.rows,
        vec![Record {
            values: vec![Value::Integer(2025)],
        }]
    );

    let read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read updated relationship");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(2025)],
        }]
    );
}

#[test]
fn query_set_returns_relationship_properties_and_element_id() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let updated = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             SET r.since = 2025 \
             RETURN properties(r) AS props, elementId(r) AS id",
            Params::new(),
        )
        .expect("set relationship property and return graph functions");

    assert_eq!(
        updated.rows,
        vec![Record {
            values: vec![
                Value::Map(props([("since", Value::Integer(2025))])),
                Value::String("knows-1".to_string()),
            ],
        }]
    );
}

#[test]
fn query_setting_relationship_property_to_null_removes_property() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             SET r.since = null",
            Params::new(),
        )
        .expect("set relationship property to null");

    let read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             RETURN properties(r), keys(r)",
            Params::new(),
        )
        .expect("read relationship properties");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Map(props([])), Value::List(vec![])],
        }]
    );
}

#[test]
fn query_deletes_relationship_and_no_longer_matches_it() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             DELETE r",
            Params::new(),
        )
        .expect("delete relationship");

    let read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read deleted relationship");

    assert!(read.rows.is_empty());
}

#[test]
fn query_deletes_isolated_node_and_no_longer_matches_it() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "CREATE (n:Person {name: 'Eve', age: 29}) RETURN n.name",
            Params::new(),
        )
        .expect("create isolated node");

    graph
        .query("MATCH (n:Person {name: 'Eve'}) DELETE n", Params::new())
        .expect("delete isolated node");

    let read = graph
        .query("MATCH (n:Person {name: 'Eve'}) RETURN n.age", Params::new())
        .expect("read deleted node");

    assert!(read.rows.is_empty());
}

#[test]
fn query_detach_deletes_node_and_attached_relationships() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) DETACH DELETE n",
            Params::new(),
        )
        .expect("detach delete node");

    let node_read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.name",
            Params::new(),
        )
        .expect("read deleted node");
    let outgoing_read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read outgoing deleted relationship");
    let incoming_read = graph
        .query(
            "MATCH (c:Person {name: 'Carol'})-[r:LIKES]->(a:Person {name: 'Alice'}) \
             RETURN r.reason",
            Params::new(),
        )
        .expect("read incoming deleted relationship");

    assert!(node_read.rows.is_empty());
    assert!(outgoing_read.rows.is_empty());
    assert!(incoming_read.rows.is_empty());
}

#[test]
fn query_removes_node_property_and_reads_null() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) REMOVE n.age",
            Params::new(),
        )
        .expect("remove node property");

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN n.age",
            Params::new(),
        )
        .expect("read removed node property");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Null],
        }]
    );
}

#[test]
fn query_removes_node_label_and_stops_matching_by_label() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n:Employee",
            Params::new(),
        )
        .expect("set node label");
    graph
        .query(
            "MATCH (n:Employee {name: 'Alice'}) REMOVE n:Employee",
            Params::new(),
        )
        .expect("remove node label");

    let employee_read = graph
        .query(
            "MATCH (n:Employee {name: 'Alice'}) RETURN n.name",
            Params::new(),
        )
        .expect("read removed label");
    let person_read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN labels(n)",
            Params::new(),
        )
        .expect("read retained original label");

    assert!(employee_read.rows.is_empty());
    assert_eq!(
        person_read.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Person".to_string())])],
        }]
    );
}

#[test]
fn query_removes_multiple_node_labels_in_one_item() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n:Employee:Manager",
            Params::new(),
        )
        .expect("set multiple node labels");
    graph
        .query(
            "MATCH (n:Employee:Manager {name: 'Alice'}) REMOVE n:Employee:Manager",
            Params::new(),
        )
        .expect("remove multiple node labels");

    let removed_read = graph
        .query(
            "MATCH (n:Employee {name: 'Alice'}) RETURN n.name",
            Params::new(),
        )
        .expect("read removed labels");
    let retained_read = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN labels(n)",
            Params::new(),
        )
        .expect("read retained label");

    assert!(removed_read.rows.is_empty());
    assert_eq!(
        retained_read.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Person".to_string())])],
        }]
    );
}

#[test]
fn query_removes_relationship_property_and_reads_null() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             REMOVE r.since",
            Params::new(),
        )
        .expect("remove relationship property");

    let read = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read removed relationship property");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Null],
        }]
    );
}

#[test]
fn query_merges_existing_or_creates_node() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let existing = graph
        .query(
            "MERGE (n:Person {name: 'Alice'}) RETURN n.age",
            Params::new(),
        )
        .expect("merge existing node");

    assert_eq!(
        existing.rows,
        vec![Record {
            values: vec![Value::Integer(30)],
        }]
    );

    let count = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) RETURN count(*)",
            Params::new(),
        )
        .expect("count existing node");

    assert_eq!(
        count.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );

    let created = graph
        .query(
            "MERGE (n:Person {name: 'Dave', age: 22}) RETURN n.name",
            Params::new(),
        )
        .expect("merge new node");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::String("Dave".to_string())],
        }]
    );

    let read = graph
        .query(
            "MATCH (n:Person {name: 'Dave'}) RETURN n.age",
            Params::new(),
        )
        .expect("read merged node");

    assert_eq!(
        read.rows,
        vec![Record {
            values: vec![Value::Integer(22)],
        }]
    );
}

#[test]
fn query_merges_node_with_on_create_and_on_match_set() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let matched = graph
        .query(
            "MERGE (n:Person {name: 'Alice'}) \
             ON MATCH SET n.seen = true \
             ON CREATE SET n.created = true \
             RETURN n.seen, n.created",
            Params::new(),
        )
        .expect("merge existing node with ON MATCH");

    assert_eq!(
        matched.rows,
        vec![Record {
            values: vec![Value::Boolean(true), Value::Null],
        }]
    );

    let created = graph
        .query(
            "MERGE (n:Person {name: 'Dave'}) \
             ON MATCH SET n.seen = true \
             ON CREATE SET n.created = true \
             RETURN n.seen, n.created",
            Params::new(),
        )
        .expect("merge new node with ON CREATE");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::Null, Value::Boolean(true)],
        }]
    );
}

#[test]
fn query_merges_existing_or_creates_relationship() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let existing = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) MATCH (b:Person {name: 'Bob'}) \
             MERGE (a)-[r:KNOWS {since: 2020}]->(b) RETURN r.since",
            Params::new(),
        )
        .expect("merge existing relationship");

    assert_eq!(
        existing.rows,
        vec![Record {
            values: vec![Value::Integer(2020)],
        }]
    );

    let existing_count = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]->(b:Person {name: 'Bob'}) \
             RETURN count(*)",
            Params::new(),
        )
        .expect("count existing relationship");

    assert_eq!(
        existing_count.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Bob'}) MATCH (b:Person {name: 'Carol'}) \
             MERGE (a)-[r:KNOWS {since: 2024}]->(b) RETURN r.since",
            Params::new(),
        )
        .expect("merge new relationship");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::Integer(2024)],
        }]
    );

    let created_readback = graph
        .query(
            "MATCH (a:Person {name: 'Bob'})-[r:KNOWS]->(b:Person {name: 'Carol'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read merged relationship");

    assert_eq!(
        created_readback.rows,
        vec![Record {
            values: vec![Value::Integer(2024)],
        }]
    );
}

#[test]
fn query_merges_relationship_with_multiple_type_choices() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let merged = graph
        .query(
            "MATCH (a:Person {name: 'Alice'}) MATCH (b:Person {name: 'Bob'}) \
             MERGE (a)-[r:LIKES|KNOWS {since: 2020}]->(b) RETURN type(r) AS rel_type",
            Params::new(),
        )
        .expect("merge relationship with multiple type choices");

    assert_eq!(
        merged.rows,
        vec![Record {
            values: vec![Value::String("KNOWS".to_string())],
        }]
    );

    let count = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r]->(b:Person {name: 'Bob'}) RETURN count(*)",
            Params::new(),
        )
        .expect("count relationship after merge");

    assert_eq!(
        count.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );
}

#[test]
fn query_merges_undirected_relationship_without_duplicate() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let existing = graph
        .query(
            "MATCH (a:Person {name: 'Bob'}) MATCH (b:Person {name: 'Alice'}) \
             MERGE (a)-[r:KNOWS {since: 2020}]-(b) RETURN r.since",
            Params::new(),
        )
        .expect("merge existing undirected relationship");

    assert_eq!(
        existing.rows,
        vec![Record {
            values: vec![Value::Integer(2020)],
        }]
    );

    let existing_count = graph
        .query(
            "MATCH (a:Person {name: 'Alice'})-[r:KNOWS]-(b:Person {name: 'Bob'}) \
             RETURN count(*)",
            Params::new(),
        )
        .expect("count undirected merged relationship");

    assert_eq!(
        existing_count.rows,
        vec![Record {
            values: vec![Value::Integer(1)],
        }]
    );

    let created = graph
        .query(
            "MATCH (a:Person {name: 'Carol'}) MATCH (b:Person {name: 'Bob'}) \
             MERGE (a)-[r:LIKES {since: 2026}]-(b) RETURN r.since",
            Params::new(),
        )
        .expect("merge new undirected relationship");

    assert_eq!(
        created.rows,
        vec![Record {
            values: vec![Value::Integer(2026)],
        }]
    );

    let created_readback = graph
        .query(
            "MATCH (a:Person {name: 'Carol'})-[r:LIKES]->(b:Person {name: 'Bob'}) \
             RETURN r.since",
            Params::new(),
        )
        .expect("read new undirected merged relationship left-to-right");

    assert_eq!(
        created_readback.rows,
        vec![Record {
            values: vec![Value::Integer(2026)],
        }]
    );
}

#[test]
fn unbound_return_variable_is_validation_error() {
    let fixture = Fixture::new();
    let mut graph = fixture.graph();

    let error = graph
        .query("MATCH (n:Person) RETURN other", Params::new())
        .expect_err("unbound return variable should fail validation");

    assert!(matches!(error, Error::Validation(message) if message.contains("other")));
}

#[test]
fn query_filters_with_where_property_equality_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("name".to_string(), Value::String("Alice".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name = $name RETURN n.name",
            params,
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Alice".to_string())]
    );
}

#[test]
fn query_filters_with_where_numeric_and_boolean_predicates() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age >= 18 AND n.active = true RETURN n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Alice".to_string())]
    );
}

#[test]
fn query_filters_with_where_expression_comparison() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE size(n.name) + 1 >= 6 RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_where_xor_predicate() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age < 18 XOR n.name = 'Carol' RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_filters_with_where_pattern_predicate() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person), (b:Person) WHERE (a)-[:KNOWS]->(b) RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_filters_with_where_pattern_predicate_relationship_properties() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person), (b:Person) WHERE (a)-[:KNOWS {since: 2020}]->(b) RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_filters_with_where_pattern_predicate_bound_relationship_variable() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE (a)-[r]->(b) RETURN a.name, b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![
                Value::String("Alice".to_string()),
                Value::String("Bob".to_string()),
            ],
        }]
    );
}

#[test]
fn query_filters_with_negated_where_pattern_predicate() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person {name: 'Alice'}), (b:Person) WHERE NOT (a)-[:KNOWS]->(b) RETURN b.name ORDER BY b.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_where_pattern_predicate_anonymous_endpoint() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person) WHERE (a)-[:KNOWS]->(:Person {name: 'Bob'}) RETURN a.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_filters_with_where_pattern_predicate_parameterized_anonymous_endpoint() {
    let fixture = Fixture::new();
    let params = Params::from([("name".to_string(), Value::String("Bob".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (a:Person) WHERE (a)-[:KNOWS]->(:Person {name: $name}) RETURN a.name",
            params,
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_filters_relationships_with_where_null_check() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n)-[r:KNOWS]->(m) WHERE r.reviewed IS NULL RETURN m.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Bob".to_string())]
    );
}

#[test]
fn query_filters_with_where_null_expression_predicate() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE head([]) IS NULL RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_where_in_literal_list() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name IN ['Alice', 'Carol'] RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_where_in_list_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age IN range(17, 30) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_where_in_parameter_list() {
    let fixture = Fixture::new();
    let params = Params::from([(
        "ages".to_string(),
        Value::List(vec![Value::Integer(17), Value::Integer(41)]),
    )]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age IN $ages RETURN n.name ORDER BY n.name",
            params,
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_rejects_where_in_non_list_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("names".to_string(), Value::String("Alice".to_string()))]);

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name IN $names RETURN n.name",
            params,
        )
        .expect_err("non-list IN parameter");

    assert!(
        matches!(error, Error::Validation(message) if message.contains("IN") && message.contains("names"))
    );
}

#[test]
fn query_rejects_where_in_non_list_parameter_without_matching_rows() {
    let fixture = Fixture::new();
    let params = Params::from([("names".to_string(), Value::String("Alice".to_string()))]);

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Missing) WHERE n.name IN $names RETURN n.name",
            params,
        )
        .expect_err("non-list IN parameter");

    assert!(
        matches!(error, Error::Validation(message) if message.contains("IN") && message.contains("names"))
    );
}

#[test]
fn query_rejects_where_in_non_list_parameter_when_boolean_short_circuits() {
    let fixture = Fixture::new();
    let params = Params::from([("names".to_string(), Value::String("Alice".to_string()))]);

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE 1 = 1 OR n.name IN $names RETURN n.name",
            params,
        )
        .expect_err("non-list IN parameter");

    assert!(
        matches!(error, Error::Validation(message) if message.contains("IN") && message.contains("names"))
    );
}

#[test]
fn query_filters_with_where_string_predicates() {
    let fixture = Fixture::new();

    let starts = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name STARTS WITH 'A' RETURN n.name",
            Params::new(),
        )
        .expect("starts");
    let contains = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name CONTAINS 'o' RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("contains");

    assert_eq!(
        starts
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::String("Alice".to_string())]
    );
    assert_eq!(
        contains
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_where_string_expression_predicate() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE toLower(n.name) STARTS WITH 'a' RETURN n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("Alice".to_string())],
        }]
    );
}

#[test]
fn query_filters_with_where_string_predicate_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("suffix".to_string(), Value::String("l".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name ENDS WITH $suffix RETURN n.name",
            params,
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::String("Carol".to_string())]
    );
}

#[test]
fn query_filters_with_where_regex_predicate() {
    let fixture = Fixture::new();
    let params = Params::from([("pattern".to_string(), Value::String("^A.*e$".to_string()))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.name =~ $pattern OR n.name =~ 'B.*' RETURN n.name ORDER BY n.name",
            params,
        )
        .expect("query");
    let non_string = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.age =~ '.*' RETURN n.name",
            Params::new(),
        )
        .expect("non-string regex predicate");
    let negated = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE NOT (n.name =~ 'A.*|B.*') RETURN n.name",
            Params::new(),
        )
        .expect("negated regex predicate");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
        ]
    );
    assert!(non_string.rows.is_empty());
    assert_eq!(
        negated.rows,
        vec![Record {
            values: vec![Value::String("Carol".to_string())],
        }]
    );
}

#[test]
fn query_filters_with_bare_boolean_where_operand() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE n.active RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
        ]
    );
}

#[test]
fn query_filters_with_bare_boolean_where_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WHERE isEmpty([]) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_rejects_non_boolean_where_bare_operand() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n) WHERE n.name RETURN n", Params::new())
        .expect_err("non-boolean WHERE operand");

    assert!(matches!(error, Error::Validation(message) if message.contains("WHERE")));
}

#[test]
fn query_orders_results_by_property() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Alice".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_calls_correlated_subquery_with_graph_function_return() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person {name: 'Alice'}) \
             CALL { WITH n RETURN labels(n) AS labels } \
             RETURN labels",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["labels".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::List(vec![Value::String("Person".to_string())])],
        }]
    );
}

#[test]
fn query_orders_and_limits_results() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC LIMIT 2",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn query_limits_with_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("limit".to_string(), Value::Integer(1))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT $limit",
            params,
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Alice".to_string())]
    );
}

#[test]
fn query_skips_ordered_results() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Bob".to_string()),
            Value::String("Carol".to_string()),
        ]
    );
}

#[test]
fn query_returns_alias_columns_and_orders_by_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name ORDER BY name DESC",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn query_orders_by_original_expression_when_return_has_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name ORDER BY n.name DESC",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn query_orders_by_returned_graph_function_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN elementId(n) ORDER BY elementId(n) DESC",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["elementId(n)".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("carol".to_string()),
            Value::String("bob".to_string()),
            Value::String("alice".to_string()),
        ]
    );
}

#[test]
fn query_orders_by_returned_graph_function_original_expression_with_alias() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (a)-[r]->(b) RETURN type(r) AS rel_type ORDER BY type(r) DESC LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["rel_type".to_string()]);
    assert_eq!(
        result.rows,
        vec![Record {
            values: vec![Value::String("LIKES".to_string())],
        }]
    );
}

#[test]
fn query_orders_by_returned_scalar_literal_expression() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name, 1 ORDER BY 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["n.name".to_string(), "1".to_string()]);
    assert_eq!(result.rows.len(), 3);
    assert!(result
        .rows
        .iter()
        .all(|row| row.values[1] == Value::Integer(1)));
}

#[test]
fn query_orders_by_returned_scalar_parameter_expression() {
    let fixture = Fixture::new();
    let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name, $tag ORDER BY $tag", params)
        .expect("query");

    assert_eq!(
        result.columns,
        vec!["n.name".to_string(), "$tag".to_string()]
    );
    assert_eq!(result.rows.len(), 3);
    assert!(result
        .rows
        .iter()
        .all(|row| row.values[1] == Value::String("person".to_string())));
}

#[test]
fn query_rejects_missing_return_parameter_with_direct_order_by() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n:Missing) RETURN $tag ORDER BY $tag", Params::new())
        .expect_err("missing return parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("tag")));
}

#[test]
fn query_returns_multiple_alias_columns() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name, n.age AS age ORDER BY age DESC LIMIT 1",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["name".to_string(), "age".to_string()]);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Carol".to_string()), Value::Integer(41)]
    );
}

#[test]
fn query_returns_distinct_alias_rows() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.columns, vec!["active".to_string()]);
    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![Value::Null, Value::Boolean(true)]
    );
}

#[test]
fn query_groups_count_by_expression_through_with() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) WITH toUpper(n.name) AS name, count(*) AS total \
             RETURN name, total ORDER BY name",
            Params::new(),
        )
        .expect("group count by expression through WITH");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("ALICE".to_string()), Value::Integer(1)],
            },
            Record {
                values: vec![Value::String("BOB".to_string()), Value::Integer(1)],
            },
            Record {
                values: vec![Value::String("CAROL".to_string()), Value::Integer(1)],
            },
        ]
    );
}

#[test]
fn query_applies_distinct_before_skip_and_limit() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT n.active AS active ORDER BY active SKIP 1 LIMIT 2",
            Params::new(),
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(result.rows[0].values, vec![Value::Boolean(true)]);
}

#[test]
fn query_rejects_unknown_order_by_alias() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name AS name ORDER BY missing",
            Params::new(),
        )
        .expect_err("unknown alias");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}

#[test]
fn query_skips_with_parameter_before_limit() {
    let fixture = Fixture::new();
    let params = Params::from([("skip".to_string(), Value::Integer(1))]);

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP $skip LIMIT 1",
            params,
        )
        .expect("query");

    assert_eq!(result.rows.len(), 1);
    assert_eq!(
        result.rows[0].values,
        vec![Value::String("Bob".to_string())]
    );
}

#[test]
fn query_rejects_invalid_skip_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("skip".to_string(), Value::String("two".to_string()))]);

    let error = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name SKIP $skip", params)
        .expect_err("invalid SKIP parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("SKIP")));
}

#[test]
fn query_rejects_negative_skip_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("skip".to_string(), Value::Integer(-1))]);

    let error = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name SKIP $skip", params)
        .expect_err("negative SKIP parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("SKIP")));
}

#[test]
fn query_orders_by_item_not_returned_for_non_distinct_return() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.age",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_orders_distinct_by_unprojected_graph_function() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN DISTINCT n.name ORDER BY elementId(n) DESC",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
}

#[test]
fn query_orders_by_unprojected_scalar_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

    let result = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name ORDER BY $tag", params)
        .expect("query");

    assert_eq!(
        result.rows,
        vec![
            Record {
                values: vec![Value::String("Alice".to_string())],
            },
            Record {
                values: vec![Value::String("Bob".to_string())],
            },
            Record {
                values: vec![Value::String("Carol".to_string())],
            },
        ]
    );
}

#[test]
fn query_orders_by_unprojected_graph_function() {
    let fixture = Fixture::new();

    let result = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY elementId(n) DESC",
            Params::new(),
        )
        .expect("query");

    assert_eq!(
        result
            .rows
            .iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("Carol".to_string()),
            Value::String("Bob".to_string()),
            Value::String("Alice".to_string()),
        ]
    );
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
                r#"{"id":"alice","labels":["Person"],"properties":{"name":"Alice","age":30,"active":true}}"#,
                r#"{"id":"bob","labels":["Person"],"properties":{"name":"Bob","age":17,"active":true}}"#,
                r#"{"id":"carol","labels":["Person"],"properties":{"name":"Carol","age":41}}"#,
            ],
        );
        write(
            &relationships_path,
            [
                r#"{"id":"knows-1","start":"alice","end":"bob","type":"KNOWS","properties":{"since":2020}}"#,
                r#"{"id":"likes-1","start":"carol","end":"alice","type":"LIKES","properties":{"reason":"mentor"}}"#,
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

fn props(items: impl IntoIterator<Item = (&'static str, Value)>) -> BTreeMap<String, Value> {
    items
        .into_iter()
        .map(|(key, value)| (key.to_string(), value))
        .collect()
}
