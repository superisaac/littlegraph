use pest::iterators::Pair;
use pest::Parser;
use pest_derive::Parser;

use crate::cypher::ast::{
    Direction, Expression, NodePattern, Pattern, PatternChain, PropertyPredicate, Query,
    RelationshipPattern, ReturnItem,
};
use crate::error::{Error, Result};
use crate::value::Value;

#[derive(Parser)]
#[grammar = "cypher/cypher.pest"]
struct CypherParser;

#[allow(dead_code)]
pub fn parse_query(input: &str) -> Result<Query> {
    let mut pairs = CypherParser::parse(Rule::query, input).map_err(|error| {
        write_clause_keyword(input).map_or_else(
            || Error::Parse(error.to_string()),
            |keyword| Error::UnsupportedWriteQuery(keyword.to_string()),
        )
    })?;
    let query = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty Cypher parse result".to_string()))?;

    build_query(query)
}

fn build_query(query: Pair<'_, Rule>) -> Result<Query> {
    let mut pattern = None;
    let mut returns = Vec::new();

    for pair in query.into_inner() {
        match pair.as_rule() {
            Rule::match_clause => {
                let pattern_pair = pair
                    .into_inner()
                    .find(|pair| pair.as_rule() == Rule::pattern)
                    .ok_or_else(|| Error::Parse("MATCH clause is missing a pattern".to_string()))?;
                pattern = Some(build_pattern(pattern_pair)?);
            }
            Rule::return_clause => {
                returns = pair
                    .into_inner()
                    .filter(|pair| pair.as_rule() == Rule::return_item)
                    .map(build_return_item)
                    .collect::<Result<Vec<_>>>()?;
            }
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing query: {rule:?}"
                )))
            }
        }
    }

    Ok(Query {
        pattern: pattern.ok_or_else(|| Error::Parse("query is missing MATCH".to_string()))?,
        returns,
    })
}

fn build_pattern(pattern: Pair<'_, Rule>) -> Result<Pattern> {
    let mut inner = pattern.into_inner();
    let start_pair = inner
        .next()
        .ok_or_else(|| Error::Parse("pattern is missing start node".to_string()))?;
    let start = build_node_pattern(start_pair)?;
    let mut left_variable = start.variable.clone();
    let mut chains = Vec::new();

    for pair in inner {
        let mut chain_inner = pair.into_inner();
        let relationship_pair = chain_inner.next().ok_or_else(|| {
            Error::Parse("pattern chain is missing relationship pattern".to_string())
        })?;
        let node_pair = chain_inner
            .next()
            .ok_or_else(|| Error::Parse("pattern chain is missing node pattern".to_string()))?;
        let node = build_node_pattern(node_pair)?;
        let next_left_variable = node.variable.clone();

        if left_variable.is_none() {
            return Err(Error::UnsupportedQueryFeature(
                "anonymous source nodes in chained patterns are not supported".to_string(),
            ));
        }

        chains.push(PatternChain {
            left_variable,
            relationship: build_relationship_pattern(relationship_pair)?,
            node,
        });
        left_variable = next_left_variable;
    }

    Ok(Pattern { start, chains })
}

fn build_node_pattern(node: Pair<'_, Rule>) -> Result<NodePattern> {
    let mut variable = None;
    let mut labels = Vec::new();
    let mut properties = Vec::new();

    for pair in node.into_inner() {
        match pair.as_rule() {
            Rule::identifier => variable = Some(pair.as_str().to_string()),
            Rule::label => {
                let label = pair
                    .into_inner()
                    .next()
                    .ok_or_else(|| Error::Parse("node label is missing a name".to_string()))?;
                labels.push(label.as_str().to_string());
            }
            Rule::property_map => properties = build_property_map(pair)?,
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing node pattern: {rule:?}"
                )))
            }
        }
    }

    Ok(NodePattern {
        variable,
        labels,
        properties,
    })
}

fn build_relationship_pattern(relationship: Pair<'_, Rule>) -> Result<RelationshipPattern> {
    let relationship = relationship
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("relationship pattern is empty".to_string()))?;
    let direction = match relationship.as_rule() {
        Rule::outgoing_relationship => Direction::Outgoing,
        Rule::incoming_relationship => Direction::Incoming,
        Rule::undirected_relationship => Direction::Undirected,
        rule => {
            return Err(Error::Parse(format!(
                "unexpected relationship direction rule: {rule:?}"
            )))
        }
    };
    let detail = relationship
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::relationship_detail)
        .ok_or_else(|| Error::Parse("relationship pattern is missing detail".to_string()))?;

    let mut variable = None;
    let mut types = Vec::new();
    let mut properties = Vec::new();

    for pair in detail.into_inner() {
        match pair.as_rule() {
            Rule::identifier => variable = Some(pair.as_str().to_string()),
            Rule::relationship_types => {
                types = pair
                    .into_inner()
                    .filter(|pair| pair.as_rule() == Rule::identifier)
                    .map(|pair| pair.as_str().to_string())
                    .collect();
            }
            Rule::property_map => properties = build_property_map(pair)?,
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing relationship pattern: {rule:?}"
                )))
            }
        }
    }

    Ok(RelationshipPattern {
        variable,
        types,
        direction,
        properties,
    })
}

fn build_property_map(property_map: Pair<'_, Rule>) -> Result<Vec<PropertyPredicate>> {
    property_map
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::property_pair)
        .map(build_property_pair)
        .collect()
}

fn build_property_pair(property_pair: Pair<'_, Rule>) -> Result<PropertyPredicate> {
    let mut inner = property_pair.into_inner();
    let key = inner
        .next()
        .ok_or_else(|| Error::Parse("property entry is missing a key".to_string()))?
        .as_str()
        .to_string();
    let expression = inner
        .next()
        .ok_or_else(|| Error::Parse("property entry is missing a value".to_string()))
        .and_then(build_expression)?;

    Ok(PropertyPredicate { key, expression })
}

fn build_expression(expression: Pair<'_, Rule>) -> Result<Expression> {
    let inner = expression
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("expression is empty".to_string()))?;

    match inner.as_rule() {
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("parameter is missing a name".to_string()))?;
            Ok(Expression::Parameter(parameter.as_str().to_string()))
        }
        Rule::literal => Ok(Expression::Literal(build_literal(inner)?)),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing expression: {rule:?}"
        ))),
    }
}

fn build_literal(literal: Pair<'_, Rule>) -> Result<Value> {
    let inner = literal
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("literal is empty".to_string()))?;

    match inner.as_rule() {
        Rule::integer => inner
            .as_str()
            .parse::<i64>()
            .map(Value::Integer)
            .map_err(|error| Error::Parse(format!("invalid integer literal: {error}"))),
        Rule::float => inner
            .as_str()
            .parse::<f64>()
            .map(Value::Float)
            .map_err(|error| Error::Parse(format!("invalid float literal: {error}"))),
        Rule::string => Ok(Value::String(unescape_string(inner.as_str())?)),
        Rule::boolean => Ok(Value::Boolean(inner.as_str().eq_ignore_ascii_case("true"))),
        Rule::null => Ok(Value::Null),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing literal: {rule:?}"
        ))),
    }
}

fn build_return_item(return_item: Pair<'_, Rule>) -> Result<ReturnItem> {
    let mut inner = return_item.into_inner();
    let variable = inner
        .next()
        .ok_or_else(|| Error::Parse("return item is missing a variable".to_string()))?
        .as_str()
        .to_string();
    let property = inner.next().map(|pair| pair.as_str().to_string());

    Ok(ReturnItem { variable, property })
}

fn unescape_string(raw: &str) -> Result<String> {
    let mut chars = raw.chars();
    let quote = chars
        .next()
        .ok_or_else(|| Error::Parse("string literal is empty".to_string()))?;
    let mut result = String::new();
    let mut escaped = false;

    for character in chars {
        if escaped {
            let unescaped = match character {
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                other => other,
            };
            result.push(unescaped);
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if character == quote {
            return Ok(result);
        } else {
            result.push(character);
        }
    }

    Err(Error::Parse("unterminated string literal".to_string()))
}

fn first_keyword(input: &str) -> Option<&'static str> {
    let token = input
        .trim_start()
        .split(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
        .next()?;
    [
        "MATCH", "CREATE", "MERGE", "SET", "DELETE", "REMOVE", "FOREACH",
    ]
    .into_iter()
    .find(|keyword| token.eq_ignore_ascii_case(keyword))
}

fn write_clause_keyword(input: &str) -> Option<&'static str> {
    if let Some(keyword) = first_keyword(input) {
        if is_write_keyword(keyword) {
            return Some(keyword);
        }
    }

    let mut token = String::new();
    let mut in_quote = None;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut token_prefix = None;

    for character in input.chars().chain(std::iter::once(' ')) {
        if let Some(quote) = in_quote {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == quote {
                in_quote = None;
            }
            continue;
        }

        if character == '\'' || character == '"' {
            in_quote = Some(character);
            flush_non_write_token(&mut token);
            token_prefix = None;
            continue;
        }

        if matches!(character, '(' | '[' | '{') {
            depth += 1;
            flush_non_write_token(&mut token);
            token_prefix = None;
            continue;
        }

        if matches!(character, ')' | ']' | '}') {
            depth = depth.saturating_sub(1);
            flush_non_write_token(&mut token);
            token_prefix = None;
            continue;
        }

        if character.is_ascii_alphanumeric() || character == '_' {
            token.push(character);
            continue;
        }

        if depth == 0 && !matches!(token_prefix, Some('.') | Some('$')) {
            if let Some(keyword) = flush_write_token(&mut token) {
                return Some(keyword);
            }
        }
        flush_non_write_token(&mut token);
        token_prefix = Some(character);
    }

    None
}

fn flush_write_token(token: &mut String) -> Option<&'static str> {
    let keyword = ["CREATE", "MERGE", "SET", "DELETE", "REMOVE", "FOREACH"]
        .into_iter()
        .find(|keyword| token.eq_ignore_ascii_case(keyword) && is_write_keyword(keyword));
    token.clear();
    keyword
}

fn is_write_keyword(keyword: &str) -> bool {
    matches!(
        keyword,
        "CREATE" | "MERGE" | "SET" | "DELETE" | "REMOVE" | "FOREACH"
    )
}

fn flush_non_write_token(token: &mut String) {
    token.clear();
}

#[cfg(test)]
mod tests {
    use crate::cypher::ast::{
        Direction, Expression, NodePattern, PropertyPredicate, RelationshipPattern, ReturnItem,
    };
    use crate::error::Error;
    use crate::value::Value;

    use super::parse_query;

    #[test]
    fn parses_match_return_with_node_label_properties_and_return_projection() {
        let query =
            parse_query("MATCH (person:Person {name: 'Alice', active: true}) RETURN person.name")
                .expect("parse query");

        assert_eq!(query.pattern.start.variable.as_deref(), Some("person"));
        assert_eq!(query.pattern.start.labels, vec!["Person"]);
        assert_eq!(
            query.pattern.start.properties,
            vec![
                PropertyPredicate {
                    key: "name".to_string(),
                    expression: Expression::Literal(Value::String("Alice".to_string())),
                },
                PropertyPredicate {
                    key: "active".to_string(),
                    expression: Expression::Literal(Value::Boolean(true)),
                },
            ]
        );
        assert!(query.pattern.chains.is_empty());
        assert_eq!(
            query.returns,
            vec![ReturnItem {
                variable: "person".to_string(),
                property: Some("name".to_string()),
            }]
        );
    }

    #[test]
    fn parses_outgoing_relationship_with_type_parameter_and_continuous_path() {
        let query = parse_query(
            "MATCH (a:Person)-[r:KNOWS {since: $since}]->(b)<-[:LIKES]-(c) RETURN a, b.name, c",
        )
        .expect("parse query");

        assert_eq!(query.pattern.start.variable.as_deref(), Some("a"));
        assert_eq!(query.pattern.start.labels, vec!["Person"]);
        assert_eq!(query.pattern.chains.len(), 2);
        assert_eq!(query.pattern.chains[0].left_variable.as_deref(), Some("a"));
        assert_eq!(
            query.pattern.chains[0].relationship,
            RelationshipPattern {
                variable: Some("r".to_string()),
                types: vec!["KNOWS".to_string()],
                direction: Direction::Outgoing,
                properties: vec![PropertyPredicate {
                    key: "since".to_string(),
                    expression: Expression::Parameter("since".to_string()),
                }],
            }
        );
        assert_eq!(
            query.pattern.chains[0].node,
            NodePattern {
                variable: Some("b".to_string()),
                labels: Vec::new(),
                properties: Vec::new(),
            }
        );
        assert_eq!(query.pattern.chains[1].left_variable.as_deref(), Some("b"));
        assert_eq!(
            query.pattern.chains[1].relationship.direction,
            Direction::Incoming
        );
        assert_eq!(query.pattern.chains[1].relationship.variable, None);
        assert_eq!(query.pattern.chains[1].relationship.types, vec!["LIKES"]);
        assert_eq!(query.pattern.chains[1].node.variable.as_deref(), Some("c"));
        assert_eq!(
            query.returns,
            vec![
                ReturnItem {
                    variable: "a".to_string(),
                    property: None,
                },
                ReturnItem {
                    variable: "b".to_string(),
                    property: Some("name".to_string()),
                },
                ReturnItem {
                    variable: "c".to_string(),
                    property: None,
                },
            ]
        );
    }

    #[test]
    fn parses_incoming_and_undirected_relationships_with_literals() {
        let incoming = parse_query("MATCH (a)<-[r:FRIEND {weight: 1.5}]-(b) RETURN r")
            .expect("parse incoming relationship");
        let undirected =
            parse_query("MATCH (a)-[:FRIEND {deleted: null}]-(b) RETURN b").expect("parse query");

        assert_eq!(
            incoming.pattern.chains[0].relationship.direction,
            Direction::Incoming
        );
        assert_eq!(
            incoming.pattern.chains[0].relationship.properties,
            vec![PropertyPredicate {
                key: "weight".to_string(),
                expression: Expression::Literal(Value::Float(1.5)),
            }]
        );
        assert_eq!(
            incoming.pattern.chains[0].left_variable.as_deref(),
            Some("a")
        );
        assert_eq!(
            undirected.pattern.chains[0].relationship.direction,
            Direction::Undirected
        );
        assert_eq!(
            undirected.pattern.chains[0].relationship.properties,
            vec![PropertyPredicate {
                key: "deleted".to_string(),
                expression: Expression::Literal(Value::Null),
            }]
        );
    }

    #[test]
    fn rejects_write_queries_with_specific_error() {
        for input in [
            "CREATE (n) RETURN n",
            "MERGE (n:Person {name: 'Alice'}) RETURN n",
            "MATCH (n) SET n.name = 'Bob' RETURN n",
            "MATCH (n) DELETE n",
            "MATCH (n) REMOVE n.name RETURN n",
            "FOREACH (n IN [] | SET n.seen = true)",
        ] {
            let error = parse_query(input).expect_err("reject write query");
            assert!(
                matches!(error, Error::UnsupportedWriteQuery(_)),
                "expected UnsupportedWriteQuery for {input}, got {error:?}"
            );
        }
    }

    #[test]
    fn allows_write_keywords_inside_read_query_identifiers_and_strings() {
        for input in [
            "MATCH (n {name: 'CREATE'}) RETURN n",
            "MATCH (n {set: true}) RETURN n",
            "MATCH (n {value: $delete}) RETURN n",
            "MATCH (n) RETURN n.delete",
            "MATCH (create) RETURN create.name",
            "MATCH (delete) RETURN delete",
        ] {
            parse_query(input).expect(input);
        }
    }

    #[test]
    fn parses_empty_inline_property_maps() {
        let query = parse_query("MATCH (n {})-[r {}]->(m {}) RETURN n, r, m")
            .expect("parse empty property maps");

        assert!(query.pattern.start.properties.is_empty());
        assert!(query.pattern.chains[0].relationship.properties.is_empty());
        assert!(query.pattern.chains[0].node.properties.is_empty());
    }

    #[test]
    fn rejects_anonymous_intermediate_chain_nodes() {
        let error = parse_query("MATCH (a)-[r]->()-[s]->(b) RETURN b")
            .expect_err("anonymous intermediate node should fail");

        assert!(
            matches!(error, Error::UnsupportedQueryFeature(message) if message.contains("anonymous"))
        );
    }

    #[test]
    fn rejects_anonymous_initial_chain_source_nodes() {
        let error =
            parse_query("MATCH ()-[r]->(b) RETURN b").expect_err("anonymous source should fail");

        assert!(
            matches!(error, Error::UnsupportedQueryFeature(message) if message.contains("anonymous"))
        );
    }
}
