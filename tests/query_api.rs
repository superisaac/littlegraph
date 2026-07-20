use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use littlegraph::{Error, Graph, NodeValue, Params, Record, RelationshipValue, Value};
use tempfile::TempDir;

#[test]
fn query_matches_with_params_and_projects_properties() {
    let fixture = Fixture::new();
    let graph = fixture.graph();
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
    let graph = fixture.graph();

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
    let graph = fixture.graph();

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
fn query_rejects_missing_return_parameter_without_matching_rows() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n:Missing) RETURN $tag AS tag", Params::new())
        .expect_err("missing return parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("tag")));
}

#[test]
fn write_statement_is_rejected_and_subsequent_read_still_works() {
    let fixture = Fixture::new();
    let graph = fixture.graph();

    let error = graph
        .query(
            "MATCH (n:Person {name: 'Alice'}) SET n.name = 'Eve' RETURN n",
            Params::new(),
        )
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
fn unbound_return_variable_is_validation_error() {
    let fixture = Fixture::new();
    let graph = fixture.graph();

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
fn query_rejects_unsupported_where_bare_operand() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query("MATCH (n) WHERE n.name RETURN n", Params::new())
        .expect_err("bare WHERE operand");

    assert!(matches!(
        error,
        Error::Parse(_) | Error::UnsupportedQueryFeature(_)
    ));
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
fn query_rejects_order_by_item_not_returned() {
    let fixture = Fixture::new();

    let error = fixture
        .graph()
        .query(
            "MATCH (n:Person) RETURN n.name ORDER BY n.age",
            Params::new(),
        )
        .expect_err("ORDER BY item not returned");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
}

#[test]
fn query_rejects_order_by_parameter() {
    let fixture = Fixture::new();
    let params = Params::from([("tag".to_string(), Value::String("person".to_string()))]);

    let error = fixture
        .graph()
        .query("MATCH (n:Person) RETURN n.name ORDER BY $tag", params)
        .expect_err("ORDER BY parameter");

    assert!(matches!(error, Error::Validation(message) if message.contains("ORDER BY")));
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
