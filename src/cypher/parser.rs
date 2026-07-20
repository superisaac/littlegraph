use pest::iterators::Pair;
use pest::Parser;
use pest_derive::Parser;

use crate::cypher::ast::{
    ComparisonOperator, Direction, Expression, NodePattern, Operand, OrderDirection, OrderItem,
    Pattern, PatternChain, Predicate, PropertyPredicate, Query, RelationshipPattern,
    ReturnExpression, ReturnItem, ReturnProjection, RowCount, StringOperator,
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
    let mut optional_match = false;
    let mut pattern = None;
    let mut predicate = None;
    let mut distinct = false;
    let mut returns = None;
    let mut order_by = Vec::new();
    let mut skip = None;
    let mut limit = None;

    for pair in query.into_inner() {
        match pair.as_rule() {
            Rule::match_clause => {
                optional_match = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_optional);
                let pattern_pair = pair
                    .into_inner()
                    .find(|pair| pair.as_rule() == Rule::pattern)
                    .ok_or_else(|| Error::Parse("MATCH clause is missing a pattern".to_string()))?;
                pattern = Some(build_pattern(pattern_pair)?);
            }
            Rule::where_clause => {
                let predicate_pair = pair
                    .into_inner()
                    .find(|pair| pair.as_rule() == Rule::predicate)
                    .ok_or_else(|| {
                        Error::Parse("WHERE clause is missing a predicate".to_string())
                    })?;
                predicate = Some(build_predicate(predicate_pair)?);
            }
            Rule::with_star_clause => {}
            Rule::return_clause => {
                distinct = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_distinct);
                returns = Some(build_return_projection(pair)?);
            }
            Rule::order_clause => order_by = build_order_clause(pair)?,
            Rule::skip_clause => skip = Some(build_skip_clause(pair)?),
            Rule::limit_clause => limit = Some(build_limit_clause(pair)?),
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing query: {rule:?}"
                )))
            }
        }
    }

    Ok(Query {
        optional_match,
        pattern: pattern.ok_or_else(|| Error::Parse("query is missing MATCH".to_string()))?,
        predicate,
        distinct,
        returns: returns
            .ok_or_else(|| Error::Parse("RETURN clause is missing projection".to_string()))?,
        order_by,
        skip,
        limit,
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
    let mut variable_length = false;
    let mut min_hops = 1;
    let mut max_hops = Some(1);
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
            Rule::variable_length => {
                variable_length = true;
                (min_hops, max_hops) = build_variable_length_range(pair)?;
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
        variable_length,
        min_hops,
        max_hops,
        properties,
    })
}

fn build_variable_length_range(variable_length: Pair<'_, Rule>) -> Result<(usize, Option<usize>)> {
    let Some(range) = variable_length
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::variable_length_range)
    else {
        return Ok((1, None));
    };

    let range_text = range.as_str().to_string();
    let bounds = range
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::variable_length_bound)
        .map(|pair| pair.as_str().parse::<usize>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| Error::Parse(format!("invalid variable-length range bound: {error}")))?;

    let starts_with_bound = range_text
        .chars()
        .next()
        .is_some_and(|character| character.is_ascii_digit());
    let min_hops = if starts_with_bound {
        bounds.first().copied().unwrap_or(1)
    } else {
        1
    };
    let max_hops = if starts_with_bound {
        bounds.get(1).copied()
    } else {
        bounds.first().copied()
    };

    if let Some(max_hops) = max_hops {
        if min_hops > max_hops {
            return Err(Error::Parse(format!(
                "variable-length range minimum {min_hops} exceeds maximum {max_hops}"
            )));
        }
    }

    Ok((min_hops, max_hops))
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

fn build_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("predicate is empty".to_string()))?;
    build_or_predicate(inner)
}

fn build_or_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::and_predicate)
        .map(build_and_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("OR predicate is empty".to_string()))??;

    for next in predicates {
        predicate = Predicate::Or(Box::new(predicate), Box::new(next?));
    }

    Ok(predicate)
}

fn build_and_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::not_predicate)
        .map(build_not_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("AND predicate is empty".to_string()))??;

    for next in predicates {
        predicate = Predicate::And(Box::new(predicate), Box::new(next?));
    }

    Ok(predicate)
}

fn build_not_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut negated = false;
    let mut child = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::kw_not => negated = true,
            Rule::not_predicate | Rule::comparison_predicate => child = Some(inner),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing NOT predicate: {rule:?}"
                )))
            }
        }
    }

    let child = child.ok_or_else(|| Error::Parse("NOT predicate is empty".to_string()))?;
    let predicate = match child.as_rule() {
        Rule::not_predicate => build_not_predicate(child)?,
        Rule::comparison_predicate => build_comparison_predicate(child)?,
        rule => {
            return Err(Error::Parse(format!(
                "unexpected NOT predicate child rule: {rule:?}"
            )))
        }
    };

    Ok(if negated {
        Predicate::Not(Box::new(predicate))
    } else {
        predicate
    })
}

fn build_comparison_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("comparison predicate is empty".to_string()))?;

    match inner.as_rule() {
        Rule::grouped_predicate => {
            let predicate = inner
                .into_inner()
                .find(|pair| pair.as_rule() == Rule::predicate)
                .ok_or_else(|| Error::Parse("grouped predicate is empty".to_string()))?;
            build_predicate(predicate)
        }
        Rule::null_predicate => build_null_predicate(inner),
        Rule::in_predicate => build_in_predicate(inner),
        Rule::string_predicate => build_string_predicate(inner),
        Rule::comparison => build_comparison(inner),
        Rule::bare_operand_predicate => Err(Error::UnsupportedQueryFeature(
            "bare WHERE operands are not supported".to_string(),
        )),
        rule => Err(Error::Parse(format!("unexpected predicate rule: {rule:?}"))),
    }
}

fn build_in_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut item = None;
    let mut list = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::operand => item = Some(build_operand(inner)?),
            Rule::in_rhs => list = Some(build_in_rhs(inner)?),
            Rule::kw_in => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing IN predicate: {rule:?}"
                )))
            }
        }
    }

    Ok(Predicate::In {
        item: item.ok_or_else(|| Error::Parse("IN predicate is missing item".to_string()))?,
        list: list.ok_or_else(|| Error::Parse("IN predicate is missing list".to_string()))?,
    })
}

fn build_in_rhs(pair: Pair<'_, Rule>) -> Result<Operand> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("IN right-hand side is empty".to_string()))?;

    match inner.as_rule() {
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("IN parameter is missing a name".to_string()))?;
            Ok(Operand::Parameter(parameter.as_str().to_string()))
        }
        Rule::list_literal => build_list_literal(inner).map(Operand::Literal),
        rule => Err(Error::Parse(format!(
            "unexpected IN right-hand side: {rule:?}"
        ))),
    }
}

fn build_list_literal(pair: Pair<'_, Rule>) -> Result<Value> {
    pair.into_inner()
        .filter(|pair| pair.as_rule() == Rule::literal)
        .map(build_literal)
        .collect::<Result<Vec<_>>>()
        .map(Value::List)
}

fn build_string_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut operands = Vec::new();
    let mut operator = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::operand => operands.push(build_operand(inner)?),
            Rule::string_operator => operator = Some(build_string_operator(inner)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing string predicate: {rule:?}"
                )));
            }
        }
    }

    if operands.len() != 2 {
        return Err(Error::Parse(
            "string predicate requires two operands".to_string(),
        ));
    }

    Ok(Predicate::StringMatch {
        left: operands.remove(0),
        operator: operator
            .ok_or_else(|| Error::Parse("string predicate is missing operator".to_string()))?,
        right: operands.remove(0),
    })
}

fn build_string_operator(pair: Pair<'_, Rule>) -> Result<StringOperator> {
    let rules = pair
        .into_inner()
        .map(|pair| pair.as_rule())
        .collect::<Vec<_>>();

    match rules.as_slice() {
        [Rule::kw_starts, Rule::kw_with] => Ok(StringOperator::StartsWith),
        [Rule::kw_ends, Rule::kw_with] => Ok(StringOperator::EndsWith),
        [Rule::kw_contains] => Ok(StringOperator::Contains),
        _ => Err(Error::Parse(
            "unknown string predicate operator".to_string(),
        )),
    }
}

fn build_null_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut operand = None;
    let mut negated = false;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::operand => operand = Some(build_operand(inner)?),
            Rule::kw_not => negated = true,
            _ => {}
        }
    }

    let operand =
        operand.ok_or_else(|| Error::Parse("null predicate is missing operand".to_string()))?;
    Ok(if negated {
        Predicate::IsNotNull(operand)
    } else {
        Predicate::IsNull(operand)
    })
}

fn build_comparison(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut operands = Vec::new();
    let mut operator = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::operand => operands.push(build_operand(inner)?),
            Rule::comparison_operator => operator = Some(build_comparison_operator(inner)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing comparison: {rule:?}"
                )))
            }
        }
    }

    if operands.len() != 2 {
        return Err(Error::Parse("comparison requires two operands".to_string()));
    }

    Ok(Predicate::Comparison {
        left: operands.remove(0),
        operator: operator
            .ok_or_else(|| Error::Parse("comparison is missing operator".to_string()))?,
        right: operands.remove(0),
    })
}

fn build_comparison_operator(pair: Pair<'_, Rule>) -> Result<ComparisonOperator> {
    match pair.as_str() {
        "=" => Ok(ComparisonOperator::Equal),
        "<>" | "!=" => Ok(ComparisonOperator::NotEqual),
        "<" => Ok(ComparisonOperator::LessThan),
        "<=" => Ok(ComparisonOperator::LessThanOrEqual),
        ">" => Ok(ComparisonOperator::GreaterThan),
        ">=" => Ok(ComparisonOperator::GreaterThanOrEqual),
        other => Err(Error::Parse(format!(
            "unknown comparison operator `{other}`"
        ))),
    }
}

fn build_operand(pair: Pair<'_, Rule>) -> Result<Operand> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("operand is empty".to_string()))?;

    match inner.as_rule() {
        Rule::property_operand => {
            let mut parts = inner.into_inner();
            let variable = parts
                .next()
                .ok_or_else(|| Error::Parse("property operand is missing variable".to_string()))?
                .as_str()
                .to_string();
            let key = parts
                .next()
                .ok_or_else(|| Error::Parse("property operand is missing key".to_string()))?
                .as_str()
                .to_string();
            Ok(Operand::Property { variable, key })
        }
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("parameter is missing a name".to_string()))?;
            Ok(Operand::Parameter(parameter.as_str().to_string()))
        }
        Rule::literal => Ok(Operand::Literal(build_literal(inner)?)),
        Rule::variable_operand => Ok(Operand::Variable(inner.as_str().to_string())),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing operand: {rule:?}"
        ))),
    }
}

fn build_order_clause(order_clause: Pair<'_, Rule>) -> Result<Vec<OrderItem>> {
    order_clause
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::order_item)
        .map(build_order_item)
        .collect()
}

fn build_order_item(order_item: Pair<'_, Rule>) -> Result<OrderItem> {
    let mut item = None;
    let mut direction = OrderDirection::Ascending;

    for pair in order_item.into_inner() {
        match pair.as_rule() {
            Rule::return_item => item = Some(build_return_item(pair)?),
            Rule::order_direction => direction = build_order_direction(pair)?,
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing ORDER BY item: {rule:?}"
                )))
            }
        }
    }

    Ok(OrderItem {
        item: item
            .ok_or_else(|| Error::Parse("ORDER BY item is missing expression".to_string()))?,
        direction,
    })
}

fn build_return_projection(return_clause: Pair<'_, Rule>) -> Result<ReturnProjection> {
    let projection = return_clause
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::return_projection)
        .ok_or_else(|| Error::Parse("RETURN clause is missing projection".to_string()))?;
    let items = projection
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("RETURN projection is empty".to_string()))?;

    match items.as_rule() {
        Rule::return_items => {
            let items = items
                .into_inner()
                .filter(|pair| pair.as_rule() == Rule::return_item)
                .map(build_return_item)
                .collect::<Result<Vec<_>>>()?;

            if matches!(
                items.as_slice(),
                [ReturnItem {
                    expression: ReturnExpression::Star,
                    alias: None
                }]
            ) {
                Ok(ReturnProjection::Star)
            } else {
                Ok(ReturnProjection::Items(items))
            }
        }
        rule => Err(Error::Parse(format!(
            "unexpected RETURN projection: {rule:?}"
        ))),
    }
}

fn build_order_direction(order_direction: Pair<'_, Rule>) -> Result<OrderDirection> {
    let direction = order_direction
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("ORDER BY direction is empty".to_string()))?;

    match direction.as_rule() {
        Rule::kw_asc => Ok(OrderDirection::Ascending),
        Rule::kw_desc => Ok(OrderDirection::Descending),
        rule => Err(Error::Parse(format!(
            "unexpected ORDER BY direction: {rule:?}"
        ))),
    }
}

fn build_skip_clause(skip_clause: Pair<'_, Rule>) -> Result<RowCount> {
    let value = skip_clause
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::row_count_value)
        .ok_or_else(|| Error::Parse("SKIP clause is missing a value".to_string()))?;
    build_row_count(value)
}

fn build_limit_clause(limit_clause: Pair<'_, Rule>) -> Result<RowCount> {
    let value = limit_clause
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::row_count_value)
        .ok_or_else(|| Error::Parse("LIMIT clause is missing a value".to_string()))?;
    build_row_count(value)
}

fn build_row_count(row_count_value: Pair<'_, Rule>) -> Result<RowCount> {
    let inner = row_count_value
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("row count value is empty".to_string()))?;

    match inner.as_rule() {
        Rule::literal => build_row_count_literal(inner),
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("row count parameter is missing a name".to_string()))?;
            Ok(RowCount::Parameter(parameter.as_str().to_string()))
        }
        rule => Err(Error::Parse(format!(
            "unexpected row count value: {rule:?}"
        ))),
    }
}

fn build_row_count_literal(literal: Pair<'_, Rule>) -> Result<RowCount> {
    let inner = literal
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("row count literal is empty".to_string()))?;

    match inner.as_rule() {
        Rule::integer => inner
            .as_str()
            .parse::<i64>()
            .map(RowCount::Literal)
            .map_err(|error| Error::Parse(format!("invalid row count integer: {error}"))),
        _ => Ok(RowCount::InvalidLiteral(inner.as_str().to_string())),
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
    let mut expression = None;
    let mut alias = None;
    let mut saw_as = false;

    for pair in return_item.into_inner() {
        match pair.as_rule() {
            Rule::star_return => expression = Some(ReturnExpression::Star),
            Rule::return_expression => expression = Some(build_return_expression(pair)?),
            Rule::identifier if saw_as => {
                alias = Some(pair.as_str().to_string());
                saw_as = false;
            }
            Rule::kw_as => {
                saw_as = true;
            }
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing return item: {rule:?}"
                )));
            }
        }
    }

    Ok(ReturnItem {
        expression: expression
            .ok_or_else(|| Error::Parse("return item is missing an expression".to_string()))?,
        alias,
    })
}

fn build_return_expression(return_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let expression = return_expression
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("return expression is empty".to_string()))?;

    match expression.as_rule() {
        Rule::variable_return => {
            let variable = expression
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("variable return is missing a name".to_string()))?;
            Ok(ReturnExpression::Variable(variable.as_str().to_string()))
        }
        Rule::property_return => {
            let mut parts = expression.into_inner();
            let variable = parts
                .next()
                .ok_or_else(|| Error::Parse("property return is missing variable".to_string()))?
                .as_str()
                .to_string();
            let key = parts
                .next()
                .ok_or_else(|| Error::Parse("property return is missing key".to_string()))?
                .as_str()
                .to_string();
            Ok(ReturnExpression::Property { variable, key })
        }
        Rule::property_wildcard_return => {
            let variable = expression
                .into_inner()
                .find(|pair| pair.as_rule() == Rule::identifier)
                .ok_or_else(|| {
                    Error::Parse("property wildcard return is missing variable".to_string())
                })?
                .as_str()
                .to_string();
            Ok(ReturnExpression::PropertyWildcard(variable))
        }
        Rule::scalar_return => build_scalar_return(expression),
        Rule::count_expression => build_count_expression(expression),
        Rule::graph_function_return => build_graph_function_return(expression),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing return expression: {rule:?}"
        ))),
    }
}

fn build_scalar_return(scalar_return: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let inner = scalar_return
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("scalar return expression is empty".to_string()))?;

    match inner.as_rule() {
        Rule::literal => Ok(ReturnExpression::Scalar(Expression::Literal(
            build_literal(inner)?,
        ))),
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("return parameter is missing a name".to_string()))?;
            Ok(ReturnExpression::Scalar(Expression::Parameter(
                parameter.as_str().to_string(),
            )))
        }
        rule => Err(Error::Parse(format!(
            "unexpected scalar return expression: {rule:?}"
        ))),
    }
}

fn build_graph_function_return(graph_function_return: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let mut parts = graph_function_return.into_inner();
    let function = parts
        .next()
        .ok_or_else(|| Error::Parse("graph function return is missing function".to_string()))?
        .as_str()
        .to_ascii_lowercase();
    let variable = parts
        .next()
        .ok_or_else(|| Error::Parse("graph function return is missing argument".to_string()))?
        .as_str()
        .to_string();

    match function.as_str() {
        "labels" => Ok(ReturnExpression::Labels(variable)),
        "type" => Ok(ReturnExpression::Type(variable)),
        "properties" => Ok(ReturnExpression::Properties(variable)),
        "keys" => Ok(ReturnExpression::Keys(variable)),
        "elementid" => Ok(ReturnExpression::ElementId(variable)),
        _ => Err(Error::Parse(format!(
            "unsupported graph function `{function}`"
        ))),
    }
}

fn build_count_expression(count_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let argument = count_expression
        .into_inner()
        .find(|pair| {
            matches!(
                pair.as_rule(),
                Rule::count_distinct_argument
                    | Rule::property_return
                    | Rule::star_return
                    | Rule::identifier
            )
        })
        .ok_or_else(|| Error::Parse("count expression is missing an argument".to_string()))?;

    match argument.as_rule() {
        Rule::count_distinct_argument => {
            let inner = argument
                .into_inner()
                .find(|pair| matches!(pair.as_rule(), Rule::property_return | Rule::identifier))
                .ok_or_else(|| {
                    Error::Parse("count DISTINCT expression is missing an argument".to_string())
                })?;
            match inner.as_rule() {
                Rule::property_return => {
                    let mut parts = inner.into_inner();
                    let variable = parts
                        .next()
                        .ok_or_else(|| {
                            Error::Parse(
                                "count DISTINCT property is missing a variable".to_string(),
                            )
                        })?
                        .as_str()
                        .to_string();
                    let key = parts
                        .next()
                        .ok_or_else(|| {
                            Error::Parse("count DISTINCT property is missing a key".to_string())
                        })?
                        .as_str()
                        .to_string();
                    Ok(ReturnExpression::CountDistinctProperty { variable, key })
                }
                Rule::identifier => Ok(ReturnExpression::CountDistinctVariable(
                    inner.as_str().to_string(),
                )),
                rule => Err(Error::Parse(format!(
                    "unexpected count DISTINCT argument: {rule:?}"
                ))),
            }
        }
        Rule::property_return => {
            let mut parts = argument.into_inner();
            let variable = parts
                .next()
                .ok_or_else(|| Error::Parse("count property is missing a variable".to_string()))?
                .as_str()
                .to_string();
            let key = parts
                .next()
                .ok_or_else(|| Error::Parse("count property is missing a key".to_string()))?
                .as_str()
                .to_string();
            Ok(ReturnExpression::CountProperty { variable, key })
        }
        Rule::star_return => Ok(ReturnExpression::CountStar),
        Rule::identifier => Ok(ReturnExpression::CountVariable(
            argument.as_str().to_string(),
        )),
        rule => Err(Error::Parse(format!("unexpected count argument: {rule:?}"))),
    }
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
        Direction, Expression, NodePattern, Operand, OrderDirection, Predicate, PropertyPredicate,
        Query, RelationshipPattern, ReturnExpression, ReturnItem, ReturnProjection, RowCount,
        StringOperator,
    };
    use crate::error::Error;
    use crate::value::Value;

    use super::parse_query;

    fn return_items(query: &Query) -> &[ReturnItem] {
        match &query.returns {
            ReturnProjection::Items(items) => items,
            ReturnProjection::Star => panic!("expected explicit return items"),
        }
    }

    fn variable_expression(item: &ReturnItem) -> &str {
        match &item.expression {
            ReturnExpression::Variable(variable) => variable,
            expression => panic!("expected variable return expression, got {expression:?}"),
        }
    }

    fn property_expression(item: &ReturnItem) -> (&str, &str) {
        match &item.expression {
            ReturnExpression::Property { variable, key } => (variable, key),
            expression => panic!("expected property return expression, got {expression:?}"),
        }
    }

    #[test]
    fn parses_match_return_with_node_label_properties_and_return_projection() {
        let query =
            parse_query("MATCH (person:Person {name: 'Alice', active: true}) RETURN person.name")
                .expect("parse query");

        assert!(!query.optional_match);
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
            return_items(&query),
            vec![ReturnItem {
                expression: ReturnExpression::Property {
                    variable: "person".to_string(),
                    key: "name".to_string(),
                },
                alias: None,
            }]
            .as_slice()
        );
    }

    #[test]
    fn parses_optional_match_clause() {
        let query = parse_query("OPTIONAL MATCH (n:Person) RETURN n").expect("parse query");

        assert!(query.optional_match);
        assert_eq!(query.pattern.start.variable.as_deref(), Some("n"));
        assert_eq!(query.pattern.start.labels, vec!["Person"]);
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
                variable_length: false,
                min_hops: 1,
                max_hops: Some(1),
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
            return_items(&query),
            vec![
                ReturnItem {
                    expression: ReturnExpression::Variable("a".to_string()),
                    alias: None,
                },
                ReturnItem {
                    expression: ReturnExpression::Property {
                        variable: "b".to_string(),
                        key: "name".to_string(),
                    },
                    alias: None,
                },
                ReturnItem {
                    expression: ReturnExpression::Variable("c".to_string()),
                    alias: None,
                },
            ]
            .as_slice()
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
    fn parses_variable_length_relationship_patterns() {
        let anonymous =
            parse_query("MATCH (a)-[*]->(b) RETURN b").expect("parse anonymous variable length");
        let named =
            parse_query("MATCH (a)-[r*]->(b) RETURN b").expect("parse named variable length");
        let typed =
            parse_query("MATCH (a)-[:KNOWS*]->(b) RETURN b").expect("parse typed variable length");

        assert!(anonymous.pattern.chains[0].relationship.variable_length);
        assert_eq!(anonymous.pattern.chains[0].relationship.variable, None);
        assert!(named.pattern.chains[0].relationship.variable_length);
        assert_eq!(
            named.pattern.chains[0].relationship.variable.as_deref(),
            Some("r")
        );
        assert!(typed.pattern.chains[0].relationship.variable_length);
        assert_eq!(
            typed.pattern.chains[0].relationship.types,
            vec!["KNOWS".to_string()]
        );
    }

    #[test]
    fn parses_variable_length_relationship_ranges() {
        let zero_to_two = parse_query("MATCH (a)-[*0..2]->(b) RETURN b").expect("parse range");
        let one_to_two = parse_query("MATCH (a)-[*1..2]->(b) RETURN b").expect("parse range");
        let one_or_more = parse_query("MATCH (a)-[*1..]->(b) RETURN b").expect("parse range");
        let up_to_two = parse_query("MATCH (a)-[*..2]->(b) RETURN b").expect("parse range");

        assert_eq!(zero_to_two.pattern.chains[0].relationship.min_hops, 0);
        assert_eq!(zero_to_two.pattern.chains[0].relationship.max_hops, Some(2));
        assert_eq!(one_to_two.pattern.chains[0].relationship.min_hops, 1);
        assert_eq!(one_to_two.pattern.chains[0].relationship.max_hops, Some(2));
        assert_eq!(one_or_more.pattern.chains[0].relationship.min_hops, 1);
        assert_eq!(one_or_more.pattern.chains[0].relationship.max_hops, None);
        assert_eq!(up_to_two.pattern.chains[0].relationship.min_hops, 1);
        assert_eq!(up_to_two.pattern.chains[0].relationship.max_hops, Some(2));
    }

    #[test]
    fn rejects_variable_length_range_with_min_greater_than_max() {
        let error = parse_query("MATCH (a)-[*3..1]->(b) RETURN b").expect_err("invalid range");

        assert!(matches!(error, Error::Parse(message) if message.contains("range")));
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
    fn parses_where_property_equality_with_parameter() {
        let query = parse_query("MATCH (n:Person) WHERE n.name = $name RETURN n.name")
            .expect("parse query");

        assert!(matches!(
            query.predicate,
            Some(Predicate::Comparison { .. })
        ));
    }

    #[test]
    fn parses_where_boolean_precedence_and_grouping() {
        let query = parse_query(
            "MATCH (n) WHERE NOT (n.deleted IS NOT NULL) OR n.age >= 18 AND n.active = true RETURN n",
        )
        .expect("parse query");

        assert!(matches!(query.predicate, Some(Predicate::Or(_, _))));
    }

    #[test]
    fn parses_where_null_checks() {
        let is_null =
            parse_query("MATCH (n) WHERE n.deleted IS NULL RETURN n").expect("parse query");
        assert!(matches!(is_null.predicate, Some(Predicate::IsNull(_))));

        let is_not_null =
            parse_query("MATCH (n) WHERE n.deleted IS NOT NULL RETURN n").expect("parse query");
        assert!(matches!(
            is_not_null.predicate,
            Some(Predicate::IsNotNull(_))
        ));
    }

    #[test]
    fn parses_where_in_list_literal() {
        let query = parse_query("MATCH (n) WHERE n.name IN ['Alice', 'Bob'] RETURN n")
            .expect("parse query");

        assert!(matches!(
            query.predicate,
            Some(Predicate::In {
                item: Operand::Property { .. },
                list: Operand::Literal(Value::List(_)),
            })
        ));
    }

    #[test]
    fn parses_where_in_parameter() {
        let query = parse_query("MATCH (n) WHERE n.name IN $names RETURN n").expect("parse query");

        assert!(matches!(
            query.predicate,
            Some(Predicate::In {
                list: Operand::Parameter(ref name),
                ..
            }) if name == "names"
        ));
    }

    #[test]
    fn parses_where_in_empty_list_and_case_insensitive_keyword() {
        let query = parse_query("MATCH (n) WHERE n.name iN [] RETURN n").expect("parse query");

        assert!(matches!(
            query.predicate,
            Some(Predicate::In {
                list: Operand::Literal(Value::List(ref values)),
                ..
            }) if values.is_empty()
        ));
    }

    #[test]
    fn parses_not_grouped_where_in() {
        let query =
            parse_query("MATCH (n) WHERE NOT (n.name IN ['Alice']) RETURN n").expect("parse query");

        assert!(matches!(query.predicate, Some(Predicate::Not(_))));
    }

    #[test]
    fn parses_where_string_predicates() {
        let starts =
            parse_query("MATCH (n) WHERE n.name STARTS WITH 'Al' RETURN n").expect("parse");
        let ends = parse_query("MATCH (n) WHERE n.name ENDS WITH $suffix RETURN n").expect("parse");
        let contains = parse_query("MATCH (n) WHERE n.name CONTAINS 'li' RETURN n").expect("parse");

        assert!(matches!(
            starts.predicate,
            Some(Predicate::StringMatch {
                operator: StringOperator::StartsWith,
                ..
            })
        ));
        assert!(matches!(
            ends.predicate,
            Some(Predicate::StringMatch {
                operator: StringOperator::EndsWith,
                right: Operand::Parameter(ref name),
                ..
            }) if name == "suffix"
        ));
        assert!(matches!(
            contains.predicate,
            Some(Predicate::StringMatch {
                operator: StringOperator::Contains,
                ..
            })
        ));
    }

    #[test]
    fn parses_where_string_predicate_keywords_case_insensitively_and_not_grouped() {
        let query =
            parse_query("MATCH (n) WHERE NOT (n.name sTaRtS wItH 'A') RETURN n").expect("parse");

        assert!(matches!(query.predicate, Some(Predicate::Not(_))));
    }

    #[test]
    fn rejects_where_bare_operand() {
        let error = parse_query("MATCH (n) WHERE n.name RETURN n").expect_err("bare operand");

        assert!(matches!(
            error,
            Error::UnsupportedQueryFeature(message) if message.contains("bare")
        ));
    }

    #[test]
    fn parses_order_by_single_property_default_ascending() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name ORDER BY n.name").expect("parse query");

        assert_eq!(query.order_by.len(), 1);
        assert_eq!(property_expression(&query.order_by[0].item), ("n", "name"));
        assert_eq!(query.order_by[0].direction, OrderDirection::Ascending);
    }

    #[test]
    fn parses_order_by_multiple_items_with_directions() {
        let query =
            parse_query("MATCH (n:Person) RETURN n.name, n.age ORDER BY n.age DESC, n.name ASC")
                .expect("parse query");

        assert_eq!(query.order_by.len(), 2);
        assert_eq!(property_expression(&query.order_by[0].item), ("n", "age"));
        assert_eq!(query.order_by[0].direction, OrderDirection::Descending);
        assert_eq!(property_expression(&query.order_by[1].item), ("n", "name"));
        assert_eq!(query.order_by[1].direction, OrderDirection::Ascending);
    }

    #[test]
    fn parses_return_aliases() {
        let query = parse_query("MATCH (n) RETURN n.name AS name, n AS node").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(property_expression(&returns[0]), ("n", "name"));
        assert_eq!(returns[0].alias.as_deref(), Some("name"));
        assert_eq!(variable_expression(&returns[1]), "n");
        assert_eq!(returns[1].alias.as_deref(), Some("node"));
    }

    #[test]
    fn parses_return_alias_keyword_case_insensitively() {
        let query = parse_query("MATCH (n) RETURN n.name aS name").expect("parse query");

        assert_eq!(return_items(&query)[0].alias.as_deref(), Some("name"));
    }

    #[test]
    fn parses_return_distinct() {
        let query = parse_query("MATCH (n) RETURN DISTINCT n.name").expect("parse query");

        assert!(query.distinct);
        assert_eq!(property_expression(&return_items(&query)[0]), ("n", "name"));
    }

    #[test]
    fn parses_return_distinct_case_insensitively_with_alias_order_skip_limit() {
        let query =
            parse_query("MATCH (n) RETURN dIsTiNcT n.name AS name ORDER BY name SKIP 1 LIMIT 2")
                .expect("parse query");

        assert!(query.distinct);
        assert_eq!(return_items(&query)[0].alias.as_deref(), Some("name"));
        assert_eq!(query.order_by.len(), 1);
        assert_eq!(query.skip, Some(RowCount::Literal(1)));
        assert_eq!(query.limit, Some(RowCount::Literal(2)));
    }

    #[test]
    fn parses_with_star_pass_through() {
        let query = parse_query("MATCH (n) WITH * RETURN n").expect("parse query");

        assert_eq!(variable_expression(&return_items(&query)[0]), "n");
    }

    #[test]
    fn parses_where_before_with_star() {
        let query =
            parse_query("MATCH (n) WHERE n.active = true WITH * RETURN n").expect("parse query");

        assert!(query.predicate.is_some());
        assert_eq!(variable_expression(&return_items(&query)[0]), "n");
    }

    #[test]
    fn rejects_explicit_with_items() {
        let error = parse_query("MATCH (n) WITH n RETURN n").expect_err("explicit WITH items");

        assert!(matches!(
            error,
            Error::Parse(_) | Error::UnsupportedQueryFeature(_)
        ));
    }

    #[test]
    fn parses_return_star() {
        let query = parse_query("MATCH (n) RETURN *").expect("parse query");

        assert_eq!(query.returns, ReturnProjection::Star);
    }

    #[test]
    fn parses_return_distinct_star() {
        let query = parse_query("MATCH (n) RETURN DISTINCT *").expect("parse query");

        assert!(query.distinct);
        assert_eq!(query.returns, ReturnProjection::Star);
    }

    #[test]
    fn parses_mixed_return_star_and_items() {
        let query = parse_query("MATCH (n) RETURN *, n.name").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(returns[0].expression, ReturnExpression::Star);
        assert_eq!(
            returns[1].expression,
            ReturnExpression::Property {
                variable: "n".to_string(),
                key: "name".to_string(),
            }
        );
    }

    #[test]
    fn parses_return_property_wildcard_with_alias() {
        let query = parse_query("MATCH (n) RETURN n.* AS props").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::PropertyWildcard("n".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("props"));
    }

    #[test]
    fn parses_return_count_star() {
        let query = parse_query("MATCH (n) RETURN count(*)").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(returns[0].expression, ReturnExpression::CountStar);
        assert_eq!(returns[0].alias, None);
    }

    #[test]
    fn parses_return_count_variable_with_alias_case_insensitively() {
        let query = parse_query("MATCH (n) RETURN CoUnT(n) AS total").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::CountVariable("n".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("total"));
    }

    #[test]
    fn parses_return_count_distinct_variable_with_alias_case_insensitively() {
        let query =
            parse_query("MATCH (n) RETURN CoUnT(DiStInCt n) AS total").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::CountDistinctVariable("n".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("total"));
    }

    #[test]
    fn parses_return_count_property_with_alias_case_insensitively() {
        let query = parse_query("MATCH (n) RETURN CoUnT(n.name) AS total").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::CountProperty {
                variable: "n".to_string(),
                key: "name".to_string(),
            }
        );
        assert_eq!(returns[0].alias.as_deref(), Some("total"));
    }

    #[test]
    fn parses_return_count_distinct_property_with_alias_case_insensitively() {
        let query =
            parse_query("MATCH (n) RETURN CoUnT(DiStInCt n.name) AS total").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::CountDistinctProperty {
                variable: "n".to_string(),
                key: "name".to_string(),
            }
        );
        assert_eq!(returns[0].alias.as_deref(), Some("total"));
    }

    #[test]
    fn parses_return_scalar_literals() {
        let query = parse_query("MATCH (n) RETURN 1 AS one, true AS ok, null AS none")
            .expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::Scalar(Expression::Literal(Value::Integer(1)))
        );
        assert_eq!(returns[0].alias.as_deref(), Some("one"));
        assert_eq!(
            returns[1].expression,
            ReturnExpression::Scalar(Expression::Literal(Value::Boolean(true)))
        );
        assert_eq!(
            returns[2].expression,
            ReturnExpression::Scalar(Expression::Literal(Value::Null))
        );
    }

    #[test]
    fn parses_return_parameter_with_alias() {
        let query = parse_query("MATCH (n) RETURN $tag AS tag").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::Scalar(Expression::Parameter("tag".to_string()))
        );
        assert_eq!(returns[0].alias.as_deref(), Some("tag"));
    }

    #[test]
    fn parses_return_graph_functions() {
        let query =
            parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN labels(a) AS labels, type(r) AS rel_type")
                .expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::Labels("a".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("labels"));
        assert_eq!(
            returns[1].expression,
            ReturnExpression::Type("r".to_string())
        );
        assert_eq!(returns[1].alias.as_deref(), Some("rel_type"));
    }

    #[test]
    fn parses_return_properties_function() {
        let query = parse_query(
            "MATCH (a)-[r:KNOWS]->(b) RETURN properties(a) AS node_props, properties(r)",
        )
        .expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::Properties("a".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("node_props"));
        assert_eq!(
            returns[1].expression,
            ReturnExpression::Properties("r".to_string())
        );
    }

    #[test]
    fn parses_return_keys_function() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN keys(a) AS node_keys, keys(r)")
            .expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::Keys("a".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("node_keys"));
        assert_eq!(
            returns[1].expression,
            ReturnExpression::Keys("r".to_string())
        );
    }

    #[test]
    fn parses_return_element_id_function() {
        let query =
            parse_query("MATCH (a)-[r:KNOWS]->(b) RETURN elementId(a) AS node_id, elementId(r)")
                .expect("parse query");
        let returns = return_items(&query);

        assert_eq!(
            returns[0].expression,
            ReturnExpression::ElementId("a".to_string())
        );
        assert_eq!(returns[0].alias.as_deref(), Some("node_id"));
        assert_eq!(
            returns[1].expression,
            ReturnExpression::ElementId("r".to_string())
        );
    }

    #[test]
    fn rejects_unsupported_count_forms() {
        let error =
            parse_query("MATCH (n) RETURN count(DISTINCT *)").expect_err("unsupported count form");
        assert!(matches!(
            error,
            Error::Parse(_) | Error::UnsupportedQueryFeature(_)
        ));
    }

    #[test]
    fn parses_return_without_distinct_by_default() {
        let query = parse_query("MATCH (n) RETURN n.name").expect("parse query");

        assert!(!query.distinct);
    }

    #[test]
    fn parses_literal_and_parameter_limits() {
        let literal = parse_query("MATCH (n) RETURN n LIMIT 10").expect("parse literal limit");
        assert_eq!(literal.limit, Some(RowCount::Literal(10)));

        let parameter =
            parse_query("MATCH (n) RETURN n LIMIT $limit").expect("parse parameter limit");
        assert_eq!(
            parameter.limit,
            Some(RowCount::Parameter("limit".to_string()))
        );
    }

    #[test]
    fn parses_order_by_before_limit() {
        let query = parse_query("MATCH (n) RETURN n.name ORDER BY n.name DESC LIMIT $limit")
            .expect("parse query");

        assert_eq!(query.order_by.len(), 1);
        assert_eq!(query.order_by[0].direction, OrderDirection::Descending);
        assert_eq!(query.limit, Some(RowCount::Parameter("limit".to_string())));
    }

    #[test]
    fn parses_literal_and_parameter_skips() {
        let literal = parse_query("MATCH (n) RETURN n SKIP 10").expect("parse literal skip");
        assert_eq!(literal.skip, Some(RowCount::Literal(10)));

        let parameter = parse_query("MATCH (n) RETURN n SKIP $skip").expect("parse parameter skip");
        assert_eq!(
            parameter.skip,
            Some(RowCount::Parameter("skip".to_string()))
        );
    }

    #[test]
    fn parses_order_by_skip_before_limit() {
        let query = parse_query("MATCH (n) RETURN n.name ORDER BY n.name DESC SKIP $skip LIMIT 2")
            .expect("parse query");

        assert_eq!(query.order_by.len(), 1);
        assert_eq!(query.order_by[0].direction, OrderDirection::Descending);
        assert_eq!(query.skip, Some(RowCount::Parameter("skip".to_string())));
        assert_eq!(query.limit, Some(RowCount::Literal(2)));
    }

    #[test]
    fn parses_invalid_skip_scalar_literals_for_planner_validation() {
        let float = parse_query("MATCH (n) RETURN n SKIP 1.5").expect("parse float skip");
        assert_eq!(
            float.skip,
            Some(RowCount::InvalidLiteral("1.5".to_string()))
        );

        let boolean = parse_query("MATCH (n) RETURN n SKIP true").expect("parse boolean skip");
        assert_eq!(
            boolean.skip,
            Some(RowCount::InvalidLiteral("true".to_string()))
        );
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
