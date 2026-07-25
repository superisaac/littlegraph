use std::collections::BTreeMap;

use pest::iterators::Pair;
use pest::Parser;
use pest_derive::Parser;

use crate::cypher::ast::{
    AngleConversionMode, CallSubquery, CaseAlternative, ComparisonOperator,
    CreateRelationshipStatement, CreateStatement, DeleteStatement, Direction, Expression,
    ForeachStatement, InverseTrigonometricMode, ListPredicateMode, MapProjectionItem, MatchClause,
    MergeAction, MergeBranch, MergeStatement, NodePattern, Operand, OrderDirection, OrderItem,
    Pattern, PatternChain, Predicate, PropertyPredicate, Query, RelationshipPattern, RemoveItem,
    RemoveStatement, ReturnExpression, ReturnItem, ReturnProjection, RoundingMode, RowCount,
    SetItem, SetStatement, ShortestPathMode, SimpleCaseAlternative, Statement, StringOperator,
    StringSliceMode, TrigonometricMode, TrimMode, UnionPart, UnwindClause, WithProjection,
};
use crate::error::{Error, Result};
use crate::value::Value;

#[derive(Parser)]
#[grammar = "cypher/cypher.pest"]
struct CypherParser;

#[allow(dead_code)]
pub fn parse_statement(input: &str) -> Result<Statement> {
    if first_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("CREATE")) {
        return parse_create_statement(input).map(Statement::Create);
    }
    if write_clause_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("CREATE")) {
        return parse_create_relationship_statement(input).map(Statement::CreateRelationship);
    }
    if write_clause_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("SET")) {
        return parse_set_statement(input).map(Statement::Set);
    }
    if write_clause_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("FOREACH")) {
        return if first_keyword(input)
            .is_some_and(|keyword| keyword.eq_ignore_ascii_case("FOREACH"))
        {
            Err(Error::UnsupportedWriteQuery("FOREACH".to_string()))
        } else {
            parse_foreach_statement(input).map(Statement::Foreach)
        };
    }
    if write_clause_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("DELETE")) {
        return parse_delete_statement(input).map(Statement::Delete);
    }
    if write_clause_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("REMOVE")) {
        return parse_remove_statement(input).map(Statement::Remove);
    }
    if write_clause_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("MERGE")) {
        return if first_keyword(input).is_some_and(|keyword| keyword.eq_ignore_ascii_case("MERGE"))
        {
            parse_merge_statement(input).map(Statement::Merge)
        } else {
            parse_merge_relationship_statement(input).map(Statement::Merge)
        };
    }

    let union_segments = split_union_segments(input)?;
    let Some((first, parts)) = union_segments else {
        return parse_query(input).map(Statement::Single);
    };

    Ok(Statement::Union {
        first: parse_query(first)?,
        parts: parts
            .into_iter()
            .map(|part| {
                parse_query(part.query).map(|query| UnionPart {
                    all: part.all,
                    query,
                })
            })
            .collect::<Result<Vec<_>>>()?,
    })
}

fn parse_create_statement(input: &str) -> Result<CreateStatement> {
    let mut pairs = CypherParser::parse(Rule::create_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty CREATE parse result".to_string()))?;
    build_create_statement(statement)
}

fn build_create_statement(statement: Pair<'_, Rule>) -> Result<CreateStatement> {
    let mut node = None;
    let mut returns = ReturnProjection::Items(Vec::new());

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::node_pattern => node = Some(build_node_pattern(pair)?),
            Rule::return_clause => returns = build_return_projection(pair)?,
            Rule::kw_create | Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing CREATE statement: {rule:?}"
                )))
            }
        }
    }

    Ok(CreateStatement {
        node: node.ok_or_else(|| Error::Parse("CREATE is missing node pattern".to_string()))?,
        returns,
    })
}

fn parse_merge_statement(input: &str) -> Result<MergeStatement> {
    let mut pairs = CypherParser::parse(Rule::merge_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty MERGE parse result".to_string()))?;
    build_merge_statement(statement)
}

fn build_merge_statement(statement: Pair<'_, Rule>) -> Result<MergeStatement> {
    let mut node = None;
    let mut actions = Vec::new();
    let mut returns = ReturnProjection::Items(Vec::new());

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::node_pattern => node = Some(build_node_pattern(pair)?),
            Rule::merge_action => actions.push(build_merge_action(pair)?),
            Rule::return_clause => returns = build_return_projection(pair)?,
            Rule::kw_merge | Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing MERGE statement: {rule:?}"
                )))
            }
        }
    }

    Ok(MergeStatement::Node {
        node: node.ok_or_else(|| Error::Parse("MERGE is missing node pattern".to_string()))?,
        actions,
        returns,
    })
}

fn parse_merge_relationship_statement(input: &str) -> Result<MergeStatement> {
    let mut pairs = CypherParser::parse(Rule::merge_relationship_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty MERGE relationship parse result".to_string()))?;
    build_merge_relationship_statement(statement)
}

fn build_merge_relationship_statement(statement: Pair<'_, Rule>) -> Result<MergeStatement> {
    let mut matches = Vec::new();
    let mut pattern = None;
    let mut actions = Vec::new();
    let mut returns = ReturnProjection::Items(Vec::new());

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(pair)?),
            Rule::pattern => pattern = Some(build_pattern(pair)?),
            Rule::merge_action => actions.push(build_merge_action(pair)?),
            Rule::return_clause => returns = build_return_projection(pair)?,
            Rule::kw_merge | Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing MERGE relationship statement: {rule:?}"
                )))
            }
        }
    }

    Ok(MergeStatement::Relationship {
        matches,
        pattern: pattern
            .ok_or_else(|| Error::Parse("MERGE relationship is missing pattern".to_string()))?,
        actions,
        returns,
    })
}

fn build_merge_action(action: Pair<'_, Rule>) -> Result<MergeAction> {
    let mut branch = None;
    let mut items = None;

    for pair in action.into_inner() {
        match pair.as_rule() {
            Rule::kw_create => branch = Some(MergeBranch::OnCreate),
            Rule::kw_match => branch = Some(MergeBranch::OnMatch),
            Rule::set_clause => items = Some(build_set_clause(pair)?),
            Rule::kw_on => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing MERGE action: {rule:?}"
                )))
            }
        }
    }

    Ok(MergeAction {
        branch: branch.ok_or_else(|| Error::Parse("MERGE action is missing branch".to_string()))?,
        items: items.ok_or_else(|| Error::Parse("MERGE action is missing SET".to_string()))?,
    })
}

fn parse_create_relationship_statement(input: &str) -> Result<CreateRelationshipStatement> {
    let mut pairs = CypherParser::parse(Rule::create_relationship_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty relationship CREATE parse result".to_string()))?;
    build_create_relationship_statement(statement)
}

fn build_create_relationship_statement(
    statement: Pair<'_, Rule>,
) -> Result<CreateRelationshipStatement> {
    let mut matches = Vec::new();
    let mut pattern = None;
    let mut returns = ReturnProjection::Items(Vec::new());

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(pair)?),
            Rule::pattern => pattern = Some(build_pattern(pair)?),
            Rule::return_clause => returns = build_return_projection(pair)?,
            Rule::kw_create | Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing relationship CREATE statement: {rule:?}"
                )))
            }
        }
    }

    if matches.is_empty() {
        return Err(Error::Parse(
            "relationship CREATE statement is missing MATCH".to_string(),
        ));
    }

    Ok(CreateRelationshipStatement {
        matches,
        pattern: pattern
            .ok_or_else(|| Error::Parse("relationship CREATE is missing pattern".to_string()))?,
        returns,
    })
}

fn parse_set_statement(input: &str) -> Result<SetStatement> {
    let mut pairs = CypherParser::parse(Rule::set_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty SET parse result".to_string()))?;
    build_set_statement(statement)
}

fn build_set_statement(statement: Pair<'_, Rule>) -> Result<SetStatement> {
    let mut matches = Vec::new();
    let mut items = Vec::new();
    let mut returns = ReturnProjection::Items(Vec::new());

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(pair)?),
            Rule::set_clause => items = build_set_clause(pair)?,
            Rule::return_clause => returns = build_return_projection(pair)?,
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing SET statement: {rule:?}"
                )))
            }
        }
    }

    if matches.is_empty() {
        return Err(Error::Parse("SET statement is missing MATCH".to_string()));
    }
    if items.is_empty() {
        return Err(Error::Parse(
            "SET statement is missing assignments".to_string(),
        ));
    }

    Ok(SetStatement {
        matches,
        items,
        returns,
    })
}

fn parse_foreach_statement(input: &str) -> Result<ForeachStatement> {
    let mut pairs = CypherParser::parse(Rule::foreach_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty FOREACH parse result".to_string()))?;
    build_foreach_statement(statement)
}

fn build_foreach_statement(statement: Pair<'_, Rule>) -> Result<ForeachStatement> {
    let mut matches = Vec::new();
    let mut variable = None;
    let mut expression = None;
    let mut items = Vec::new();
    let mut returns = ReturnProjection::Items(Vec::new());

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(pair)?),
            Rule::foreach_clause => {
                for inner in pair.into_inner() {
                    match inner.as_rule() {
                        Rule::kw_foreach => {}
                        Rule::kw_in => {}
                        Rule::identifier => {
                            if variable.is_none() {
                                variable = Some(build_identifier(inner)?);
                            }
                        }
                        Rule::expression => expression = Some(build_expression(inner)?),
                        Rule::set_clause => items = build_set_clause(inner)?,
                        rule => {
                            return Err(Error::Parse(format!(
                                "unexpected rule while parsing FOREACH clause: {rule:?}"
                            )))
                        }
                    }
                }
            }
            Rule::return_clause => returns = build_return_projection(pair)?,
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing FOREACH statement: {rule:?}"
                )))
            }
        }
    }

    Ok(ForeachStatement {
        matches,
        variable: variable
            .ok_or_else(|| Error::Parse("FOREACH is missing variable".to_string()))?,
        expression: expression
            .ok_or_else(|| Error::Parse("FOREACH is missing expression".to_string()))?,
        items,
        returns,
    })
}

fn build_set_clause(set_clause: Pair<'_, Rule>) -> Result<Vec<SetItem>> {
    set_clause
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::set_item)
        .map(build_set_item)
        .collect()
}

fn build_set_item(set_item: Pair<'_, Rule>) -> Result<SetItem> {
    let item = set_item
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("SET item is empty".to_string()))?;

    match item.as_rule() {
        Rule::property_merge_set_item => {
            let mut variable = None;
            let mut expression = None;

            for pair in item.into_inner() {
                match pair.as_rule() {
                    Rule::identifier => variable = Some(build_identifier(pair)?),
                    Rule::expression => expression = Some(build_expression(pair)?),
                    rule => {
                        return Err(Error::Parse(format!(
                            "unexpected rule while parsing SET property merge item: {rule:?}"
                        )))
                    }
                }
            }

            Ok(SetItem::PropertiesMerge {
                variable: variable.ok_or_else(|| {
                    Error::Parse("SET property merge item requires variable".to_string())
                })?,
                expression: expression.ok_or_else(|| {
                    Error::Parse("SET property merge item is missing value".to_string())
                })?,
            })
        }
        Rule::property_replace_set_item => {
            let mut variable = None;
            let mut expression = None;

            for pair in item.into_inner() {
                match pair.as_rule() {
                    Rule::identifier => variable = Some(build_identifier(pair)?),
                    Rule::expression => expression = Some(build_expression(pair)?),
                    rule => {
                        return Err(Error::Parse(format!(
                            "unexpected rule while parsing SET property replace item: {rule:?}"
                        )))
                    }
                }
            }

            Ok(SetItem::PropertiesReplace {
                variable: variable.ok_or_else(|| {
                    Error::Parse("SET property replace item requires variable".to_string())
                })?,
                expression: expression.ok_or_else(|| {
                    Error::Parse("SET property replace item is missing value".to_string())
                })?,
            })
        }
        Rule::property_set_item => {
            let mut identifiers = Vec::new();
            let mut expression = None;

            for pair in item.into_inner() {
                match pair.as_rule() {
                    Rule::identifier => identifiers.push(build_identifier(pair)?),
                    Rule::expression => expression = Some(build_expression(pair)?),
                    rule => {
                        return Err(Error::Parse(format!(
                            "unexpected rule while parsing SET property item: {rule:?}"
                        )))
                    }
                }
            }

            if identifiers.len() != 2 {
                return Err(Error::Parse(
                    "SET property assignment requires variable and key".to_string(),
                ));
            }

            Ok(SetItem::Property {
                variable: identifiers.remove(0),
                key: identifiers.remove(0),
                expression: expression.ok_or_else(|| {
                    Error::Parse("SET property assignment is missing value".to_string())
                })?,
            })
        }
        Rule::label_set_item => {
            let mut identifiers = item
                .into_inner()
                .filter(|pair| pair.as_rule() == Rule::identifier)
                .map(build_identifier)
                .collect::<Result<Vec<_>>>()?;

            if identifiers.len() < 2 {
                return Err(Error::Parse(
                    "SET label item requires variable and label".to_string(),
                ));
            }

            Ok(SetItem::Label {
                variable: identifiers.remove(0),
                labels: identifiers,
            })
        }
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing SET item: {rule:?}"
        ))),
    }
}

fn parse_delete_statement(input: &str) -> Result<DeleteStatement> {
    let mut pairs = CypherParser::parse(Rule::delete_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty DELETE parse result".to_string()))?;
    build_delete_statement(statement)
}

fn build_delete_statement(statement: Pair<'_, Rule>) -> Result<DeleteStatement> {
    let mut matches = Vec::new();
    let mut variables = Vec::new();
    let mut detach = false;

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(pair)?),
            Rule::delete_clause => {
                detach = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_detach);
                variables = pair
                    .into_inner()
                    .filter(|pair| pair.as_rule() == Rule::identifier)
                    .map(build_identifier)
                    .collect::<Result<Vec<_>>>()?;
            }
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing DELETE statement: {rule:?}"
                )))
            }
        }
    }

    if matches.is_empty() {
        return Err(Error::Parse(
            "DELETE statement is missing MATCH".to_string(),
        ));
    }
    if variables.is_empty() {
        return Err(Error::Parse(
            "DELETE statement is missing variables".to_string(),
        ));
    }

    Ok(DeleteStatement {
        matches,
        variables,
        detach,
    })
}

fn parse_remove_statement(input: &str) -> Result<RemoveStatement> {
    let mut pairs = CypherParser::parse(Rule::remove_statement, input)
        .map_err(|error| Error::Parse(error.to_string()))?;
    let statement = pairs
        .next()
        .ok_or_else(|| Error::Parse("empty REMOVE parse result".to_string()))?;
    build_remove_statement(statement)
}

fn build_remove_statement(statement: Pair<'_, Rule>) -> Result<RemoveStatement> {
    let mut matches = Vec::new();
    let mut items = Vec::new();

    for pair in statement.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(pair)?),
            Rule::remove_clause => items = build_remove_clause(pair)?,
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing REMOVE statement: {rule:?}"
                )))
            }
        }
    }

    if matches.is_empty() {
        return Err(Error::Parse(
            "REMOVE statement is missing MATCH".to_string(),
        ));
    }
    if items.is_empty() {
        return Err(Error::Parse(
            "REMOVE statement is missing items".to_string(),
        ));
    }

    Ok(RemoveStatement { matches, items })
}

fn build_remove_clause(remove_clause: Pair<'_, Rule>) -> Result<Vec<RemoveItem>> {
    remove_clause
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::remove_item)
        .map(build_remove_item)
        .collect()
}

fn build_remove_item(remove_item: Pair<'_, Rule>) -> Result<RemoveItem> {
    let item = remove_item
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("REMOVE item is empty".to_string()))?;
    let mut identifiers = item
        .clone()
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::identifier)
        .map(build_identifier)
        .collect::<Result<Vec<_>>>()?;

    if identifiers.len() < 2 {
        return Err(Error::Parse(match item.as_rule() {
            Rule::property_remove_item => {
                "REMOVE property item requires variable and key".to_string()
            }
            Rule::label_remove_item => "REMOVE label item requires variable and label".to_string(),
            rule => format!("unexpected rule while parsing REMOVE item: {rule:?}"),
        }));
    }

    match item.as_rule() {
        Rule::property_remove_item => Ok(RemoveItem::Property {
            variable: identifiers.remove(0),
            key: identifiers.remove(0),
        }),
        Rule::label_remove_item => Ok(RemoveItem::Label {
            variable: identifiers.remove(0),
            labels: identifiers,
        }),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing REMOVE item: {rule:?}"
        ))),
    }
}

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

struct UnionSegment<'a> {
    all: bool,
    query: &'a str,
}

fn split_union_segments(input: &str) -> Result<Option<(&str, Vec<UnionSegment<'_>>)>> {
    let mut segments = Vec::new();
    let mut start = 0usize;
    let mut index = 0usize;
    let mut in_quote = None;
    let mut escaped = false;
    let mut depth = 0usize;
    let mut next_all = None;

    while index < input.len() {
        let character = input[index..]
            .chars()
            .next()
            .ok_or_else(|| Error::Parse("invalid query text".to_string()))?;

        if let Some(quote) = in_quote {
            if escaped {
                escaped = false;
            } else if character == '\\' {
                escaped = true;
            } else if character == quote {
                in_quote = None;
            }
            index += character.len_utf8();
            continue;
        }

        match character {
            '\'' | '"' => in_quote = Some(character),
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth = depth.saturating_sub(1),
            _ if depth == 0 && keyword_at(input, index, "union") => {
                let segment = input[start..index].trim();
                if segment.is_empty() {
                    return Err(Error::Parse("UNION is missing left query".to_string()));
                }
                segments.push((next_all.take(), segment));

                index += "union".len();
                let after_union = skip_ascii_whitespace(input, index);
                let all = if keyword_at(input, after_union, "all") {
                    index = after_union + "all".len();
                    true
                } else {
                    index = after_union;
                    false
                };
                next_all = Some(all);
                start = index;
                continue;
            }
            _ => {}
        }

        index += character.len_utf8();
    }

    let tail = input[start..].trim();
    if let Some(all) = next_all {
        if tail.is_empty() {
            return Err(Error::Parse("UNION is missing right query".to_string()));
        }
        segments.push((Some(all), tail));
    } else {
        return Ok(None);
    }

    let mut segments = segments.into_iter();
    let first = segments
        .next()
        .ok_or_else(|| Error::Parse("UNION is missing left query".to_string()))?;
    let first_query = first.1;
    let parts = segments
        .map(|(all, query)| UnionSegment {
            all: all.unwrap_or(false),
            query,
        })
        .collect::<Vec<_>>();

    Ok(Some((first_query, parts)))
}

fn skip_ascii_whitespace(input: &str, mut index: usize) -> usize {
    while index < input.len() {
        let Some(character) = input[index..].chars().next() else {
            break;
        };
        if !character.is_ascii_whitespace() {
            break;
        }
        index += character.len_utf8();
    }
    index
}

fn keyword_at(input: &str, index: usize, keyword: &str) -> bool {
    if index > input.len()
        || index + keyword.len() > input.len()
        || !input[index..index + keyword.len()].eq_ignore_ascii_case(keyword)
    {
        return false;
    }
    let before = input[..index].chars().next_back();
    let after = input[index + keyword.len()..].chars().next();
    !before.is_some_and(is_identifier_continue) && !after.is_some_and(is_identifier_continue)
}

fn is_identifier_continue(character: char) -> bool {
    character.is_ascii_alphanumeric() || character == '_'
}

fn build_query(query: Pair<'_, Rule>) -> Result<Query> {
    let mut matches = Vec::new();
    let mut unwinds = Vec::new();
    let mut post_unwind_matches = Vec::new();
    let mut with = None;
    let mut with_predicate = None;
    let mut with_order_by = Vec::new();
    let mut with_skip = None;
    let mut with_limit = None;
    let mut post_with_unwinds = Vec::new();
    let mut post_with_matches = Vec::new();
    let mut post_with_with = None;
    let mut post_with_with_predicate = None;
    let mut post_with_with_order_by = Vec::new();
    let mut post_with_with_skip = None;
    let mut post_with_with_limit = None;
    let mut post_with_with_unwinds = Vec::new();
    let mut post_with_with_matches = Vec::new();
    let mut post_with_with_calls = Vec::new();
    let mut calls = Vec::new();
    let mut post_call_unwinds = Vec::new();
    let mut post_call_matches = Vec::new();
    let mut post_call_with = None;
    let mut post_call_with_predicate = None;
    let mut post_call_with_order_by = Vec::new();
    let mut post_call_with_skip = None;
    let mut post_call_with_limit = None;
    let mut post_call_with_unwinds = Vec::new();
    let mut post_call_with_matches = Vec::new();
    let mut distinct = false;
    let mut returns = None;
    let mut order_by = Vec::new();
    let mut skip = None;
    let mut limit = None;

    for pair in query.into_inner() {
        match pair.as_rule() {
            Rule::match_with_where_clause => {
                if post_call_with.is_some() {
                    post_call_with_matches.push(build_match_clause(pair)?);
                } else if post_with_with.is_some() && !post_with_with_calls.is_empty() {
                    post_call_matches.push(build_match_clause(pair)?);
                } else if post_with_with.is_some() {
                    post_with_with_matches.push(build_match_clause(pair)?);
                } else if !calls.is_empty() {
                    post_call_matches.push(build_match_clause(pair)?);
                } else if with.is_some() {
                    post_with_matches.push(build_match_clause(pair)?);
                } else if !unwinds.is_empty() {
                    post_unwind_matches.push(build_match_clause(pair)?);
                } else {
                    matches.push(build_match_clause(pair)?);
                }
            }
            Rule::with_clause => {
                let with_distinct = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_distinct);
                let projection = WithProjection {
                    distinct: with_distinct,
                    projection: build_return_projection(pair)?,
                };
                if !calls.is_empty() {
                    post_call_with = Some(projection);
                } else if with.is_some() {
                    post_with_with = Some(projection);
                } else {
                    with = Some(projection);
                }
            }
            Rule::where_clause => {
                if !calls.is_empty() {
                    if post_call_with.is_none() {
                        return Err(Error::Parse(
                            "WHERE clause after WITH requires a preceding WITH".to_string(),
                        ));
                    }
                    let predicate_pair = pair
                        .into_inner()
                        .find(|pair| pair.as_rule() == Rule::predicate)
                        .ok_or_else(|| {
                            Error::Parse("WHERE clause is missing a predicate".to_string())
                        })?;
                    post_call_with_predicate = Some(build_predicate(predicate_pair)?);
                } else if post_with_with.is_some() && !post_with_with_calls.is_empty() {
                    let predicate_pair = pair
                        .into_inner()
                        .find(|pair| pair.as_rule() == Rule::predicate)
                        .ok_or_else(|| {
                            Error::Parse("WHERE clause is missing a predicate".to_string())
                        })?;
                    post_call_with_predicate = Some(build_predicate(predicate_pair)?);
                } else if post_with_with.is_some() {
                    let predicate_pair = pair
                        .into_inner()
                        .find(|pair| pair.as_rule() == Rule::predicate)
                        .ok_or_else(|| {
                            Error::Parse("WHERE clause is missing a predicate".to_string())
                        })?;
                    post_with_with_predicate = Some(build_predicate(predicate_pair)?);
                } else if with.is_none() {
                    return Err(Error::Parse(
                        "WHERE clause after WITH requires a preceding WITH".to_string(),
                    ));
                } else {
                    let predicate_pair = pair
                        .into_inner()
                        .find(|pair| pair.as_rule() == Rule::predicate)
                        .ok_or_else(|| {
                            Error::Parse("WHERE clause is missing a predicate".to_string())
                        })?;
                    with_predicate = Some(build_predicate(predicate_pair)?);
                }
            }
            Rule::unwind_clause => {
                if post_call_with.is_some() {
                    post_call_with_unwinds.push(build_unwind_clause(pair)?);
                } else if post_with_with.is_some() && !post_with_with_calls.is_empty() {
                    post_call_unwinds.push(build_unwind_clause(pair)?);
                } else if post_with_with.is_some() {
                    post_with_with_unwinds.push(build_unwind_clause(pair)?);
                } else if !calls.is_empty() {
                    post_call_unwinds.push(build_unwind_clause(pair)?);
                } else if with.is_some() {
                    post_with_unwinds.push(build_unwind_clause(pair)?);
                } else {
                    unwinds.push(build_unwind_clause(pair)?);
                }
            }
            Rule::call_clause => {
                if post_with_with.is_some() {
                    post_with_with_calls.push(build_call_clause(pair)?);
                } else {
                    calls.push(build_call_clause(pair)?);
                }
            }
            Rule::return_clause => {
                distinct = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_distinct);
                returns = Some(build_return_projection(pair)?);
            }
            Rule::order_clause => {
                if returns.is_none() && post_call_with.is_some() {
                    post_call_with_order_by = build_order_clause(pair)?;
                } else if returns.is_none() && post_with_with.is_some() {
                    post_with_with_order_by = build_order_clause(pair)?;
                } else if returns.is_none() && with.is_some() {
                    with_order_by = build_order_clause(pair)?;
                } else {
                    order_by = build_order_clause(pair)?;
                }
            }
            Rule::skip_clause => {
                if returns.is_none() && post_call_with.is_some() {
                    post_call_with_skip = Some(build_skip_clause(pair)?);
                } else if returns.is_none() && post_with_with.is_some() {
                    post_with_with_skip = Some(build_skip_clause(pair)?);
                } else if returns.is_none() && with.is_some() {
                    with_skip = Some(build_skip_clause(pair)?);
                } else {
                    skip = Some(build_skip_clause(pair)?);
                }
            }
            Rule::limit_clause => {
                if returns.is_none() && post_call_with.is_some() {
                    post_call_with_limit = Some(build_limit_clause(pair)?);
                } else if returns.is_none() && post_with_with.is_some() {
                    post_with_with_limit = Some(build_limit_clause(pair)?);
                } else if returns.is_none() && with.is_some() {
                    with_limit = Some(build_limit_clause(pair)?);
                } else {
                    limit = Some(build_limit_clause(pair)?);
                }
            }
            Rule::EOI => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing query: {rule:?}"
                )))
            }
        }
    }

    let has_initial_match = !matches.is_empty();
    let first_match = matches.first().cloned().unwrap_or_else(empty_match_clause);
    Ok(Query {
        has_initial_match,
        optional_match: first_match.optional_match,
        pattern: first_match.pattern,
        patterns: first_match.patterns,
        predicate: first_match.predicate,
        extra_matches: matches.into_iter().skip(1).collect(),
        unwinds,
        post_unwind_matches,
        with,
        with_predicate,
        with_order_by,
        with_skip,
        with_limit,
        post_with_unwinds,
        post_with_matches,
        post_with_with,
        post_with_with_predicate,
        post_with_with_order_by,
        post_with_with_skip,
        post_with_with_limit,
        post_with_with_unwinds,
        post_with_with_matches,
        post_with_with_calls,
        calls,
        post_call_unwinds,
        post_call_matches,
        post_call_with,
        post_call_with_predicate,
        post_call_with_order_by,
        post_call_with_skip,
        post_call_with_limit,
        post_call_with_unwinds,
        post_call_with_matches,
        distinct,
        returns: returns
            .ok_or_else(|| Error::Parse("RETURN clause is missing projection".to_string()))?,
        order_by,
        skip,
        limit,
    })
}

fn empty_match_clause() -> MatchClause {
    let pattern = Pattern {
        variable: None,
        shortest_path: None,
        start: NodePattern {
            variable: None,
            labels: Vec::new(),
            properties: Vec::new(),
        },
        chains: Vec::new(),
    };

    MatchClause {
        optional_match: false,
        pattern: pattern.clone(),
        patterns: vec![pattern],
        predicate: None,
    }
}

fn build_call_clause(call_clause: Pair<'_, Rule>) -> Result<CallSubquery> {
    let mut imports = Vec::new();
    let mut predicate = None;
    let mut unwinds = Vec::new();
    let mut matches = Vec::new();
    let mut post_match_unwinds = Vec::new();
    let mut with = None;
    let mut with_predicate = None;
    let mut with_order_by = Vec::new();
    let mut with_skip = None;
    let mut with_limit = None;
    let mut post_with_unwinds = Vec::new();
    let mut post_with_matches = Vec::new();
    let mut post_with_with = None;
    let mut post_with_with_predicate = None;
    let mut post_with_with_order_by = Vec::new();
    let mut post_with_with_skip = None;
    let mut post_with_with_limit = None;
    let mut post_with_with_unwinds = Vec::new();
    let mut post_with_with_matches = Vec::new();
    let mut returns = None;
    let mut order_by = Vec::new();
    let mut skip = None;
    let mut limit = None;

    for pair in call_clause.into_inner() {
        match pair.as_rule() {
            Rule::call_import_clause => imports = build_call_import_clause(pair)?,
            Rule::where_clause => {
                let predicate_pair = pair
                    .into_inner()
                    .find(|pair| pair.as_rule() == Rule::predicate)
                    .ok_or_else(|| {
                        Error::Parse("WHERE clause is missing a predicate".to_string())
                    })?;
                if post_with_with.is_some() {
                    post_with_with_predicate = Some(build_predicate(predicate_pair)?);
                } else if with.is_some() {
                    with_predicate = Some(build_predicate(predicate_pair)?);
                } else {
                    predicate = Some(build_predicate(predicate_pair)?);
                }
            }
            Rule::unwind_clause => {
                if post_with_with.is_some() {
                    post_with_with_unwinds.push(build_unwind_clause(pair)?);
                } else if with.is_some() {
                    post_with_unwinds.push(build_unwind_clause(pair)?);
                } else if matches.is_empty() {
                    unwinds.push(build_unwind_clause(pair)?);
                } else {
                    post_match_unwinds.push(build_unwind_clause(pair)?);
                }
            }
            Rule::match_with_where_clause => {
                if post_with_with.is_some() {
                    post_with_with_matches.push(build_match_clause(pair)?);
                } else if with.is_some() {
                    post_with_matches.push(build_match_clause(pair)?);
                } else {
                    matches.push(build_match_clause(pair)?);
                }
            }
            Rule::with_clause => {
                let with_distinct = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_distinct);
                let projection = WithProjection {
                    distinct: with_distinct,
                    projection: build_return_projection(pair)?,
                };
                if with.is_some() {
                    post_with_with = Some(projection);
                } else {
                    with = Some(projection);
                }
            }
            Rule::return_clause => returns = Some(build_return_projection(pair)?),
            Rule::order_clause => {
                if returns.is_none() && post_with_with.is_some() {
                    post_with_with_order_by = build_order_clause(pair)?;
                } else if returns.is_none() && with.is_some() {
                    with_order_by = build_order_clause(pair)?;
                } else {
                    order_by = build_order_clause(pair)?;
                }
            }
            Rule::skip_clause => {
                if returns.is_none() && post_with_with.is_some() {
                    post_with_with_skip = Some(build_skip_clause(pair)?);
                } else if returns.is_none() && with.is_some() {
                    with_skip = Some(build_skip_clause(pair)?);
                } else {
                    skip = Some(build_skip_clause(pair)?);
                }
            }
            Rule::limit_clause => {
                if returns.is_none() && post_with_with.is_some() {
                    post_with_with_limit = Some(build_limit_clause(pair)?);
                } else if returns.is_none() && with.is_some() {
                    with_limit = Some(build_limit_clause(pair)?);
                } else {
                    limit = Some(build_limit_clause(pair)?);
                }
            }
            Rule::kw_call => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing CALL clause: {rule:?}"
                )))
            }
        }
    }

    Ok(CallSubquery {
        imports,
        predicate,
        unwinds,
        matches,
        post_match_unwinds,
        with,
        with_predicate,
        with_order_by,
        with_skip,
        with_limit,
        post_with_unwinds,
        post_with_matches,
        post_with_with,
        post_with_with_predicate,
        post_with_with_order_by,
        post_with_with_skip,
        post_with_with_limit,
        post_with_with_unwinds,
        post_with_with_matches,
        returns: returns
            .ok_or_else(|| Error::Parse("CALL subquery is missing RETURN".to_string()))?,
        order_by,
        skip,
        limit,
    })
}

fn build_call_import_clause(call_import_clause: Pair<'_, Rule>) -> Result<Vec<String>> {
    call_import_clause
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::identifier)
        .map(build_identifier)
        .collect()
}

fn build_unwind_clause(unwind_clause: Pair<'_, Rule>) -> Result<UnwindClause> {
    let mut expression = None;
    let mut variable = None;

    for pair in unwind_clause.into_inner() {
        match pair.as_rule() {
            Rule::expression => expression = Some(build_expression(pair)?),
            Rule::identifier => variable = Some(build_identifier(pair)?),
            Rule::kw_unwind | Rule::kw_as => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing UNWIND clause: {rule:?}"
                )))
            }
        }
    }

    Ok(UnwindClause {
        expression: expression
            .ok_or_else(|| Error::Parse("UNWIND clause is missing expression".to_string()))?,
        variable: variable
            .ok_or_else(|| Error::Parse("UNWIND clause is missing variable".to_string()))?,
    })
}

fn build_match_clause(clause: Pair<'_, Rule>) -> Result<MatchClause> {
    let mut optional_match = false;
    let mut patterns = Vec::new();
    let mut predicate = None;

    for pair in clause.into_inner() {
        match pair.as_rule() {
            Rule::match_clause => {
                optional_match = pair
                    .clone()
                    .into_inner()
                    .any(|pair| pair.as_rule() == Rule::kw_optional);
                patterns = pair
                    .into_inner()
                    .filter(|pair| pair.as_rule() == Rule::pattern)
                    .map(build_pattern)
                    .collect::<Result<Vec<_>>>()?;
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
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing MATCH clause: {rule:?}"
                )))
            }
        }
    }

    let pattern = patterns
        .first()
        .cloned()
        .ok_or_else(|| Error::Parse("MATCH clause is missing a pattern".to_string()))?;

    Ok(MatchClause {
        optional_match,
        pattern,
        patterns,
        predicate,
    })
}

fn build_pattern(pattern: Pair<'_, Rule>) -> Result<Pattern> {
    let mut variable = None;
    let mut shortest_path = None;
    let mut regular_pattern = None;

    for pair in pattern.into_inner() {
        match pair.as_rule() {
            Rule::path_binding => variable = Some(build_path_binding(pair)?),
            Rule::regular_pattern => regular_pattern = Some(pair),
            Rule::shortest_path_pattern => {
                let (mode, nested) = build_shortest_path_pattern(pair)?;
                shortest_path = Some(mode);
                regular_pattern = Some(nested);
            }
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing pattern: {rule:?}"
                )))
            }
        }
    }

    let regular_pattern =
        regular_pattern.ok_or_else(|| Error::Parse("pattern is missing body".to_string()))?;
    build_regular_pattern(variable, shortest_path, regular_pattern)
}

fn build_regular_pattern(
    variable: Option<String>,
    shortest_path: Option<ShortestPathMode>,
    regular_pattern: Pair<'_, Rule>,
) -> Result<Pattern> {
    let mut inner = regular_pattern.into_inner();
    let start_pair = inner
        .next()
        .ok_or_else(|| Error::Parse("pattern is missing start node".to_string()))?;
    let mut start = build_node_pattern(start_pair)?;
    let chain_pairs = inner.collect::<Vec<_>>();
    if start.variable.is_none() && !chain_pairs.is_empty() {
        start.variable = Some(anonymous_chain_variable(0));
    }
    let mut left_variable = start.variable.clone();
    let mut chains = Vec::new();
    let chain_count = chain_pairs.len();

    for (index, pair) in chain_pairs.into_iter().enumerate() {
        let mut chain_inner = pair.into_inner();
        let relationship_pair = chain_inner.next().ok_or_else(|| {
            Error::Parse("pattern chain is missing relationship pattern".to_string())
        })?;
        let node_pair = chain_inner
            .next()
            .ok_or_else(|| Error::Parse("pattern chain is missing node pattern".to_string()))?;
        let mut node = build_node_pattern(node_pair)?;
        if node.variable.is_none() && (index + 1 < chain_count || variable.is_some()) {
            node.variable = Some(anonymous_chain_variable(index + 1));
        }
        let next_left_variable = node.variable.clone();
        let mut relationship = build_relationship_pattern(relationship_pair)?;
        if variable.is_some() && relationship.variable.is_none() && !relationship.variable_length {
            relationship.variable = Some(anonymous_relationship_variable(index));
        }

        chains.push(PatternChain {
            left_variable,
            relationship,
            node,
        });
        left_variable = next_left_variable;
    }

    Ok(Pattern {
        variable,
        shortest_path,
        start,
        chains,
    })
}

fn anonymous_chain_variable(index: usize) -> String {
    format!("__littlegraph_anon_{index}")
}

fn anonymous_relationship_variable(index: usize) -> String {
    format!("__littlegraph_anon_rel_{index}")
}

fn build_shortest_path_pattern(
    shortest_path_pattern: Pair<'_, Rule>,
) -> Result<(ShortestPathMode, Pair<'_, Rule>)> {
    let mut mode = None;
    let mut pattern = None;

    for pair in shortest_path_pattern.into_inner() {
        match pair.as_rule() {
            Rule::shortest_path_function => mode = Some(build_shortest_path_mode(pair)?),
            Rule::regular_pattern => pattern = Some(pair),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing shortest path pattern: {rule:?}"
                )))
            }
        }
    }

    Ok((
        mode.ok_or_else(|| Error::Parse("shortest path is missing function".to_string()))?,
        pattern.ok_or_else(|| Error::Parse("shortest path is missing pattern".to_string()))?,
    ))
}

fn build_shortest_path_mode(function: Pair<'_, Rule>) -> Result<ShortestPathMode> {
    let function = function
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("shortest path function is empty".to_string()))?;
    match function.as_rule() {
        Rule::kw_shortest_path => Ok(ShortestPathMode::Single),
        Rule::kw_all_shortest_paths => Ok(ShortestPathMode::All),
        rule => Err(Error::Parse(format!(
            "unexpected shortest path function: {rule:?}"
        ))),
    }
}

fn build_path_binding(path_binding: Pair<'_, Rule>) -> Result<String> {
    path_binding
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::identifier)
        .map(build_identifier)
        .transpose()?
        .ok_or_else(|| Error::Parse("path binding is missing variable".to_string()))
}

fn build_node_pattern(node: Pair<'_, Rule>) -> Result<NodePattern> {
    let mut variable = None;
    let mut labels = Vec::new();
    let mut properties = Vec::new();

    for pair in node.into_inner() {
        match pair.as_rule() {
            Rule::identifier => variable = Some(build_identifier(pair)?),
            Rule::label => {
                let label = pair
                    .into_inner()
                    .next()
                    .ok_or_else(|| Error::Parse("node label is missing a name".to_string()))?;
                labels.push(build_identifier(label)?);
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
            Rule::identifier => variable = Some(build_identifier(pair)?),
            Rule::relationship_types => {
                types = pair
                    .into_inner()
                    .filter(|pair| pair.as_rule() == Rule::identifier)
                    .map(build_identifier)
                    .collect::<Result<Vec<_>>>()?;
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
    let key = build_identifier(
        inner
            .next()
            .ok_or_else(|| Error::Parse("property entry is missing a key".to_string()))?,
    )?;
    let expression = inner
        .next()
        .ok_or_else(|| Error::Parse("property entry is missing a value".to_string()))
        .and_then(build_expression)?;

    Ok(PropertyPredicate { key, expression })
}

fn build_expression(expression: Pair<'_, Rule>) -> Result<Expression> {
    if expression.as_rule() == Rule::additive_expression {
        return build_additive_expression(expression).map(normalize_expression_atom);
    }

    let inner = expression
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("expression is empty".to_string()))?;

    match inner.as_rule() {
        Rule::additive_expression => {
            build_additive_expression(inner).map(normalize_expression_atom)
        }
        Rule::case_expression => build_case_expression(inner),
        Rule::parameter => {
            let parameter = inner
                .into_inner()
                .next()
                .ok_or_else(|| Error::Parse("parameter is missing a name".to_string()))?;
            Ok(Expression::Parameter(build_identifier(parameter)?))
        }
        Rule::literal => Ok(Expression::Literal(build_literal(inner)?)),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing expression: {rule:?}"
        ))),
    }
}

fn normalize_expression_atom(expression: Expression) -> Expression {
    match expression {
        Expression::Operand(Operand::Literal(value)) => Expression::Literal(value),
        Expression::Operand(Operand::Parameter(name)) => Expression::Parameter(name),
        expression => expression,
    }
}

fn build_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("predicate is empty".to_string()))?;
    build_or_predicate(inner)
}

fn build_scalar_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("scalar predicate is empty".to_string()))?;
    build_scalar_or_predicate(inner)
}

fn build_or_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::xor_predicate)
        .map(build_xor_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("OR predicate is empty".to_string()))??;

    for next in predicates {
        predicate = Predicate::Or(Box::new(predicate), Box::new(next?));
    }

    Ok(predicate)
}

fn build_scalar_or_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::scalar_xor_predicate)
        .map(build_scalar_xor_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("scalar OR predicate is empty".to_string()))??;

    for next in predicates {
        predicate = Predicate::Or(Box::new(predicate), Box::new(next?));
    }

    Ok(predicate)
}

fn build_xor_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::and_predicate)
        .map(build_and_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("XOR predicate is empty".to_string()))??;

    for next in predicates {
        predicate = Predicate::Xor(Box::new(predicate), Box::new(next?));
    }

    Ok(predicate)
}

fn build_scalar_xor_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::scalar_and_predicate)
        .map(build_scalar_and_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("scalar XOR predicate is empty".to_string()))??;

    for next in predicates {
        predicate = Predicate::Xor(Box::new(predicate), Box::new(next?));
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

fn build_scalar_and_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut predicates = pair
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::scalar_not_predicate)
        .map(build_scalar_not_predicate);
    let mut predicate = predicates
        .next()
        .ok_or_else(|| Error::Parse("scalar AND predicate is empty".to_string()))??;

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

fn build_scalar_not_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut negated = false;
    let mut child = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::kw_not => negated = true,
            Rule::scalar_not_predicate | Rule::scalar_comparison_predicate => child = Some(inner),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing scalar NOT predicate: {rule:?}"
                )))
            }
        }
    }

    let child = child.ok_or_else(|| Error::Parse("scalar NOT predicate is empty".to_string()))?;
    let predicate = match child.as_rule() {
        Rule::scalar_not_predicate => build_scalar_not_predicate(child)?,
        Rule::scalar_comparison_predicate => build_scalar_comparison_predicate(child)?,
        rule => {
            return Err(Error::Parse(format!(
                "unexpected scalar NOT predicate child rule: {rule:?}"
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
        Rule::exists_subquery_predicate => build_exists_subquery_predicate(inner),
        Rule::exists_predicate => build_exists_predicate(inner),
        Rule::pattern_predicate => build_pattern_predicate(inner),
        Rule::null_predicate => build_null_predicate(inner),
        Rule::in_predicate => build_in_predicate(inner),
        Rule::string_predicate => build_string_predicate(inner),
        Rule::comparison => build_comparison(inner),
        Rule::bare_expression_predicate => build_bare_expression_predicate(inner),
        rule => Err(Error::Parse(format!("unexpected predicate rule: {rule:?}"))),
    }
}

fn build_pattern_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut inner = pair.into_inner();
    let start = inner
        .next()
        .ok_or_else(|| Error::Parse("pattern predicate is missing start node".to_string()))
        .and_then(build_node_pattern)?;
    let relationship = inner
        .next()
        .ok_or_else(|| Error::Parse("pattern predicate is missing relationship".to_string()))
        .and_then(build_relationship_pattern)?;
    let node = inner
        .next()
        .ok_or_else(|| Error::Parse("pattern predicate is missing end node".to_string()))
        .and_then(build_node_pattern)?;
    let left_variable = start.variable.clone();

    Ok(Predicate::Pattern(Pattern {
        variable: None,
        shortest_path: None,
        start,
        chains: vec![PatternChain {
            left_variable,
            relationship,
            node,
        }],
    }))
}

fn build_scalar_comparison_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let inner = pair
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("scalar comparison predicate is empty".to_string()))?;

    match inner.as_rule() {
        Rule::scalar_grouped_predicate => {
            let predicate = inner
                .into_inner()
                .find(|pair| pair.as_rule() == Rule::scalar_predicate)
                .ok_or_else(|| Error::Parse("scalar grouped predicate is empty".to_string()))?;
            build_scalar_predicate(predicate)
        }
        Rule::exists_subquery_predicate => build_exists_subquery_predicate(inner),
        Rule::exists_predicate => build_exists_predicate(inner),
        Rule::null_predicate => build_null_predicate(inner),
        Rule::in_predicate => build_in_predicate(inner),
        Rule::string_predicate => build_string_predicate(inner),
        Rule::comparison => build_comparison(inner),
        Rule::bare_expression_predicate => build_bare_expression_predicate(inner),
        rule => Err(Error::Parse(format!(
            "unexpected scalar predicate rule: {rule:?}"
        ))),
    }
}

fn build_bare_expression_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let expression = pair
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("bare predicate is missing expression".to_string()))?;
    Ok(Predicate::Boolean(build_expression(expression)?))
}

fn build_exists_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let operand = pair
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::operand)
        .ok_or_else(|| Error::Parse("exists predicate is missing operand".to_string()))?;
    Ok(Predicate::Exists(build_operand(operand)?))
}

fn build_exists_subquery_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut matches = Vec::new();

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::match_with_where_clause => matches.push(build_match_clause(inner)?),
            Rule::exists_pattern_clause => matches.push(build_exists_pattern_clause(inner)?),
            Rule::kw_exists => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing EXISTS subquery: {rule:?}"
                )))
            }
        }
    }

    if matches.is_empty() {
        return Err(Error::Parse(
            "EXISTS subquery requires at least one MATCH clause".to_string(),
        ));
    }

    Ok(Predicate::ExistsSubquery(matches))
}

fn build_exists_pattern_clause(pair: Pair<'_, Rule>) -> Result<MatchClause> {
    let mut patterns = Vec::new();
    let mut predicate = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::pattern => patterns.push(build_pattern(inner)?),
            Rule::where_clause => {
                let predicate_pair = inner
                    .into_inner()
                    .find(|pair| pair.as_rule() == Rule::predicate)
                    .ok_or_else(|| {
                        Error::Parse("WHERE clause is missing a predicate".to_string())
                    })?;
                predicate = Some(build_predicate(predicate_pair)?);
            }
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing EXISTS pattern clause: {rule:?}"
                )))
            }
        }
    }

    let first_pattern = patterns
        .first()
        .cloned()
        .ok_or_else(|| Error::Parse("EXISTS pattern clause is missing pattern".to_string()))?;

    Ok(MatchClause {
        optional_match: false,
        pattern: first_pattern,
        patterns,
        predicate,
    })
}

fn build_in_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut item = None;
    let mut list = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::expression if item.is_none() => item = Some(build_expression(inner)?),
            Rule::expression => list = Some(build_expression(inner)?),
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

fn build_string_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut expressions = Vec::new();
    let mut operator = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::expression => expressions.push(build_expression(inner)?),
            Rule::string_operator => operator = Some(build_string_operator(inner)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing string predicate: {rule:?}"
                )));
            }
        }
    }

    if expressions.len() != 2 {
        return Err(Error::Parse(
            "string predicate requires two expressions".to_string(),
        ));
    }

    Ok(Predicate::StringMatch {
        left: expressions.remove(0),
        operator: operator
            .ok_or_else(|| Error::Parse("string predicate is missing operator".to_string()))?,
        right: expressions.remove(0),
    })
}

fn build_string_operator(pair: Pair<'_, Rule>) -> Result<StringOperator> {
    let text = pair.as_str().to_string();
    let rules = pair
        .into_inner()
        .map(|pair| pair.as_rule())
        .collect::<Vec<_>>();

    match rules.as_slice() {
        [Rule::kw_starts, Rule::kw_with] => Ok(StringOperator::StartsWith),
        [Rule::kw_ends, Rule::kw_with] => Ok(StringOperator::EndsWith),
        [Rule::kw_contains] => Ok(StringOperator::Contains),
        [] if text == "=~" => Ok(StringOperator::Regex),
        _ => Err(Error::Parse(
            "unknown string predicate operator".to_string(),
        )),
    }
}

fn build_null_predicate(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut expression = None;
    let mut negated = false;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::expression => expression = Some(build_expression(inner)?),
            Rule::kw_not => negated = true,
            _ => {}
        }
    }

    let expression = expression
        .ok_or_else(|| Error::Parse("null predicate is missing expression".to_string()))?;
    Ok(if negated {
        Predicate::IsNotNull(expression)
    } else {
        Predicate::IsNull(expression)
    })
}

fn build_comparison(pair: Pair<'_, Rule>) -> Result<Predicate> {
    let mut expressions = Vec::new();
    let mut operator = None;

    for inner in pair.into_inner() {
        match inner.as_rule() {
            Rule::expression => expressions.push(build_expression(inner)?),
            Rule::comparison_operator => operator = Some(build_comparison_operator(inner)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing comparison: {rule:?}"
                )))
            }
        }
    }

    if expressions.len() != 2 {
        return Err(Error::Parse(
            "comparison requires two expressions".to_string(),
        ));
    }

    Ok(Predicate::Comparison {
        left: expressions.remove(0),
        operator: operator
            .ok_or_else(|| Error::Parse("comparison is missing operator".to_string()))?,
        right: expressions.remove(0),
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
        Rule::dynamic_property_operand => {
            let mut parts = inner.into_inner();
            let variable = build_identifier(parts.next().ok_or_else(|| {
                Error::Parse("dynamic property operand is missing variable".to_string())
            })?)?;
            let key = parts
                .next()
                .ok_or_else(|| {
                    Error::Parse("dynamic property operand is missing key expression".to_string())
                })
                .and_then(build_additive_expression)?;
            Ok(Operand::DynamicProperty {
                variable,
                key: Box::new(key),
            })
        }
        Rule::property_operand => Ok(build_property_operand(inner)?),
        Rule::parameter => Ok(build_parameter_operand(inner)?),
        Rule::literal => Ok(Operand::Literal(build_literal(inner)?)),
        Rule::variable_operand => Ok(Operand::Variable(build_identifier_text(inner.as_str())?)),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing operand: {rule:?}"
        ))),
    }
}

fn build_property_operand(property_operand: Pair<'_, Rule>) -> Result<Operand> {
    let mut parts = property_operand.into_inner();
    let variable = build_identifier(
        parts
            .next()
            .ok_or_else(|| Error::Parse("property operand is missing variable".to_string()))?,
    )?;
    let key = build_identifier(
        parts
            .next()
            .ok_or_else(|| Error::Parse("property operand is missing key".to_string()))?,
    )?;
    Ok(Operand::Property { variable, key })
}

fn build_parameter_operand(parameter: Pair<'_, Rule>) -> Result<Operand> {
    let parameter = parameter
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("parameter is missing a name".to_string()))?;
    Ok(Operand::Parameter(build_identifier(parameter)?))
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
        Rule::expression => row_count_from_expression(build_expression(inner)?),
        rule => Err(Error::Parse(format!(
            "unexpected row count value: {rule:?}"
        ))),
    }
}

fn row_count_from_expression(expression: Expression) -> Result<RowCount> {
    match expression {
        Expression::Literal(Value::Integer(value))
        | Expression::Operand(Operand::Literal(Value::Integer(value))) => {
            Ok(RowCount::Literal(value))
        }
        Expression::Literal(value) | Expression::Operand(Operand::Literal(value)) => {
            Ok(RowCount::InvalidLiteral(scalar_literal_text(&value)))
        }
        Expression::Parameter(name) | Expression::Operand(Operand::Parameter(name)) => {
            Ok(RowCount::Parameter(name))
        }
        expression => Ok(RowCount::Expression(expression)),
    }
}

fn scalar_literal_text(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Boolean(value) => value.to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Float(value) => value.to_string(),
        Value::String(value) => value.clone(),
        Value::List(_)
        | Value::Map(_)
        | Value::Node(_)
        | Value::Relationship(_)
        | Value::Path(_) => format!("{value:?}"),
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
                alias = Some(build_identifier(pair)?);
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
            Ok(ReturnExpression::Variable(build_identifier(variable)?))
        }
        Rule::property_return => {
            let mut parts = expression.into_inner();
            let variable =
                build_identifier(parts.next().ok_or_else(|| {
                    Error::Parse("property return is missing variable".to_string())
                })?)?;
            let key = build_identifier(
                parts
                    .next()
                    .ok_or_else(|| Error::Parse("property return is missing key".to_string()))?,
            )?;
            Ok(ReturnExpression::Property { variable, key })
        }
        Rule::property_wildcard_return => {
            let variable = build_identifier(
                expression
                    .into_inner()
                    .find(|pair| pair.as_rule() == Rule::identifier)
                    .ok_or_else(|| {
                        Error::Parse("property wildcard return is missing variable".to_string())
                    })?,
            )?;
            Ok(ReturnExpression::PropertyWildcard(variable))
        }
        Rule::scalar_return => build_scalar_return(expression),
        Rule::count_expression => build_count_expression(expression),
        Rule::sum_expression => build_sum_expression(expression),
        Rule::avg_expression => build_avg_expression(expression),
        Rule::min_expression => build_min_expression(expression),
        Rule::max_expression => build_max_expression(expression),
        Rule::collect_expression => build_collect_expression(expression),
        Rule::graph_function_return => build_graph_function_return(expression),
        Rule::case_return => build_case_return(expression),
        Rule::exists_return => build_exists_return(expression),
        Rule::boolean_return => build_boolean_return(expression),
        Rule::arithmetic_return => build_arithmetic_return(expression),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing return expression: {rule:?}"
        ))),
    }
}

fn build_exists_return(exists_return: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let predicate = exists_return
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::exists_predicate)
        .ok_or_else(|| Error::Parse("exists return is missing predicate".to_string()))
        .and_then(build_exists_predicate)?;

    Ok(ReturnExpression::Scalar(Expression::Predicate(Box::new(
        predicate,
    ))))
}

fn build_boolean_return(boolean_return: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let predicate = boolean_return
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::scalar_predicate)
        .ok_or_else(|| Error::Parse("boolean expression is empty".to_string()))?;
    let predicate = build_scalar_predicate(predicate)?;
    if let Predicate::Boolean(expression) = predicate {
        return expression_to_return_expression(expression);
    }

    Ok(ReturnExpression::Scalar(Expression::Predicate(Box::new(
        predicate,
    ))))
}

fn build_case_return(case_return: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let case_expression = case_return
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::case_expression)
        .ok_or_else(|| Error::Parse("CASE return expression is empty".to_string()))?;

    Ok(ReturnExpression::Scalar(build_case_expression(
        case_expression,
    )?))
}

fn build_case_expression(case_expression: Pair<'_, Rule>) -> Result<Expression> {
    let case_expression = case_expression
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("CASE expression is empty".to_string()))?;

    match case_expression.as_rule() {
        Rule::searched_case_expression => build_searched_case_expression(case_expression),
        Rule::simple_case_expression => build_simple_case_expression(case_expression),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing CASE expression: {rule:?}"
        ))),
    }
}

fn build_searched_case_expression(case_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut alternatives = Vec::new();
    let mut else_expression = None;

    for pair in case_expression.into_inner() {
        match pair.as_rule() {
            Rule::searched_case_when => alternatives.push(build_searched_case_when(pair)?),
            Rule::expression => else_expression = Some(build_expression(pair)?),
            Rule::kw_case | Rule::kw_else | Rule::kw_end => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing CASE expression: {rule:?}"
                )))
            }
        }
    }

    if alternatives.is_empty() {
        return Err(Error::Parse(
            "CASE expression requires at least one WHEN".to_string(),
        ));
    }

    Ok(Expression::Case {
        alternatives,
        else_expression: Box::new(else_expression.unwrap_or(Expression::Literal(Value::Null))),
    })
}

fn build_searched_case_when(case_when: Pair<'_, Rule>) -> Result<CaseAlternative> {
    let mut predicate = None;
    let mut expression = None;

    for pair in case_when.into_inner() {
        match pair.as_rule() {
            Rule::predicate => predicate = Some(build_predicate(pair)?),
            Rule::expression => expression = Some(build_expression(pair)?),
            Rule::kw_when | Rule::kw_then => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing CASE WHEN: {rule:?}"
                )))
            }
        }
    }

    Ok(CaseAlternative {
        predicate: predicate
            .ok_or_else(|| Error::Parse("CASE WHEN is missing predicate".to_string()))?,
        expression: expression
            .ok_or_else(|| Error::Parse("CASE WHEN is missing expression".to_string()))?,
    })
}

fn build_simple_case_expression(case_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut operand = None;
    let mut alternatives = Vec::new();
    let mut else_expression = None;

    for pair in case_expression.into_inner() {
        match pair.as_rule() {
            Rule::expression if operand.is_none() => operand = Some(build_expression(pair)?),
            Rule::simple_case_when => alternatives.push(build_simple_case_when(pair)?),
            Rule::expression => else_expression = Some(build_expression(pair)?),
            Rule::kw_case | Rule::kw_else | Rule::kw_end => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing simple CASE expression: {rule:?}"
                )))
            }
        }
    }

    if alternatives.is_empty() {
        return Err(Error::Parse(
            "simple CASE expression requires at least one WHEN".to_string(),
        ));
    }

    Ok(Expression::SimpleCase {
        operand: Box::new(operand.ok_or_else(|| {
            Error::Parse("simple CASE expression is missing operand".to_string())
        })?),
        alternatives,
        else_expression: Box::new(else_expression.unwrap_or(Expression::Literal(Value::Null))),
    })
}

fn build_simple_case_when(case_when: Pair<'_, Rule>) -> Result<SimpleCaseAlternative> {
    let mut expressions = case_when
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression);
    let value = expressions
        .next()
        .ok_or_else(|| Error::Parse("simple CASE WHEN is missing value".to_string()))
        .and_then(build_expression)?;
    let expression = expressions
        .next()
        .ok_or_else(|| Error::Parse("simple CASE WHEN is missing expression".to_string()))
        .and_then(build_expression)?;

    Ok(SimpleCaseAlternative { value, expression })
}

fn build_arithmetic_return(arithmetic_return: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let additive = arithmetic_return
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::additive_expression)
        .ok_or_else(|| Error::Parse("arithmetic expression is empty".to_string()))?;
    expression_to_return_expression(build_additive_expression(additive)?)
}

fn expression_to_return_expression(expression: Expression) -> Result<ReturnExpression> {
    match expression {
        Expression::Operand(Operand::Variable(variable)) => {
            Ok(ReturnExpression::Variable(variable))
        }
        Expression::Operand(Operand::Property { variable, key }) => {
            Ok(ReturnExpression::Property { variable, key })
        }
        Expression::Operand(Operand::Parameter(name)) => {
            Ok(ReturnExpression::Scalar(Expression::Parameter(name)))
        }
        Expression::Operand(Operand::Literal(value)) => {
            Ok(ReturnExpression::Scalar(Expression::Literal(value)))
        }
        expression => Ok(ReturnExpression::Scalar(expression)),
    }
}

fn build_additive_expression(additive: Pair<'_, Rule>) -> Result<Expression> {
    let mut expression = None;
    let mut operator = None;

    for pair in additive.into_inner() {
        match pair.as_rule() {
            Rule::multiplicative_expression => {
                let right = build_multiplicative_expression(pair)?;
                expression = Some(match (expression.take(), operator.take()) {
                    (None, None) => right,
                    (Some(left), Some("+")) => Expression::Add(Box::new(left), Box::new(right)),
                    (Some(left), Some("-")) => {
                        Expression::Subtract(Box::new(left), Box::new(right))
                    }
                    _ => {
                        return Err(Error::Parse(
                            "additive expression is missing an operator".to_string(),
                        ))
                    }
                });
            }
            Rule::additive_operator => operator = Some(pair.as_str()),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing additive expression: {rule:?}"
                )))
            }
        }
    }

    expression.ok_or_else(|| Error::Parse("additive expression is empty".to_string()))
}

fn build_multiplicative_expression(multiplicative: Pair<'_, Rule>) -> Result<Expression> {
    let mut expression = None;
    let mut operator = None;

    for pair in multiplicative.into_inner() {
        match pair.as_rule() {
            Rule::unary_expression => {
                let right = build_unary_expression(pair)?;
                expression = Some(match (expression.take(), operator.take()) {
                    (None, None) => right,
                    (Some(left), Some("*")) => {
                        Expression::Multiply(Box::new(left), Box::new(right))
                    }
                    (Some(left), Some("/")) => Expression::Divide(Box::new(left), Box::new(right)),
                    (Some(left), Some("%")) => Expression::Modulo(Box::new(left), Box::new(right)),
                    _ => {
                        return Err(Error::Parse(
                            "multiplicative expression is missing an operator".to_string(),
                        ))
                    }
                });
            }
            Rule::multiplicative_operator => operator = Some(pair.as_str()),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing multiplicative expression: {rule:?}"
                )))
            }
        }
    }

    expression.ok_or_else(|| Error::Parse("multiplicative expression is empty".to_string()))
}

fn build_unary_expression(unary: Pair<'_, Rule>) -> Result<Expression> {
    let mut negate = false;
    let mut expression = None;

    for pair in unary.into_inner() {
        match pair.as_rule() {
            Rule::unary_operator => {
                if pair.as_str() == "-" {
                    negate = !negate;
                }
            }
            Rule::arithmetic_atom => expression = Some(build_arithmetic_atom(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing unary expression: {rule:?}"
                )))
            }
        }
    }

    let expression = expression
        .ok_or_else(|| Error::Parse("unary expression is missing operand".to_string()))?;
    if negate {
        Ok(negate_expression(expression))
    } else {
        Ok(expression)
    }
}

fn negate_expression(expression: Expression) -> Expression {
    match normalize_expression_atom(expression) {
        Expression::Literal(Value::Integer(value)) => Expression::Literal(Value::Integer(-value)),
        Expression::Literal(Value::Float(value)) => Expression::Literal(Value::Float(-value)),
        expression => Expression::Subtract(
            Box::new(Expression::Literal(Value::Integer(0))),
            Box::new(expression),
        ),
    }
}

fn build_arithmetic_atom(atom: Pair<'_, Rule>) -> Result<Expression> {
    let inner = atom
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("arithmetic atom is empty".to_string()))?;
    match inner.as_rule() {
        Rule::map_projection_expression => build_map_projection_expression(inner),
        Rule::map_expression => build_map_expression(inner),
        Rule::list_slice_expression => build_list_slice_expression(inner),
        Rule::list_index_expression => build_list_index_expression(inner),
        Rule::pattern_comprehension_expression => build_pattern_comprehension_expression(inner),
        Rule::list_comprehension_expression => build_list_comprehension_expression(inner),
        Rule::list_expression => build_list_expression(inner),
        Rule::reduce_expression => build_reduce_expression(inner),
        Rule::coalesce_expression => build_coalesce_expression(inner),
        Rule::list_predicate_expression => build_list_predicate_expression(inner),
        Rule::string_case_expression => build_string_case_expression(inner),
        Rule::to_string_or_null_expression => build_to_string_or_null_expression(inner),
        Rule::to_integer_or_null_expression => build_to_integer_or_null_expression(inner),
        Rule::to_float_or_null_expression => build_to_float_or_null_expression(inner),
        Rule::to_boolean_or_null_expression => build_to_boolean_or_null_expression(inner),
        Rule::to_string_expression => build_to_string_expression(inner),
        Rule::to_integer_expression => build_to_integer_expression(inner),
        Rule::to_float_expression => build_to_float_expression(inner),
        Rule::to_boolean_expression => build_to_boolean_expression(inner),
        Rule::is_empty_expression => build_is_empty_expression(inner),
        Rule::list_accessor_expression => build_list_accessor_expression(inner),
        Rule::range_expression => build_range_expression(inner),
        Rule::size_expression => build_size_expression(inner),
        Rule::substring_expression => build_substring_expression(inner),
        Rule::replace_expression => build_replace_expression(inner),
        Rule::trim_expression => build_trim_expression(inner),
        Rule::split_expression => build_split_expression(inner),
        Rule::string_slice_expression => build_string_slice_expression(inner),
        Rule::reverse_expression => build_reverse_expression(inner),
        Rule::abs_expression => build_abs_expression(inner),
        Rule::rounding_expression => build_rounding_expression(inner),
        Rule::sign_expression => build_sign_expression(inner),
        Rule::sqrt_expression => build_sqrt_expression(inner),
        Rule::round_expression => build_round_expression(inner),
        Rule::log10_expression => build_log10_expression(inner),
        Rule::log_expression => build_log_expression(inner),
        Rule::exp_expression => build_exp_expression(inner),
        Rule::pi_expression => Ok(Expression::Pi),
        Rule::e_expression => Ok(Expression::E),
        Rule::angle_conversion_expression => build_angle_conversion_expression(inner),
        Rule::trigonometric_expression => build_trigonometric_expression(inner),
        Rule::inverse_trigonometric_expression => build_inverse_trigonometric_expression(inner),
        Rule::atan2_expression => build_atan2_expression(inner),
        Rule::haversin_expression => build_haversin_expression(inner),
        Rule::operand => Ok(Expression::Operand(build_operand(inner)?)),
        Rule::expression => build_expression(inner),
        rule => Err(Error::Parse(format!(
            "unexpected rule while parsing arithmetic atom: {rule:?}"
        ))),
    }
}

fn build_coalesce_expression(coalesce_expression: Pair<'_, Rule>) -> Result<Expression> {
    let items = coalesce_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression)
        .collect::<Result<Vec<_>>>()?;

    if items.is_empty() {
        return Err(Error::Parse(
            "coalesce expression requires at least one argument".to_string(),
        ));
    }

    Ok(Expression::Coalesce(items))
}

fn build_reduce_expression(reduce_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut accumulator = None;
    let mut variable = None;
    let mut expressions = Vec::new();

    for pair in reduce_expression.into_inner() {
        match pair.as_rule() {
            Rule::identifier => {
                if accumulator.is_none() {
                    accumulator = Some(build_identifier(pair)?);
                } else if variable.is_none() {
                    variable = Some(build_identifier(pair)?);
                }
            }
            Rule::expression => expressions.push(build_expression(pair)?),
            Rule::kw_reduce | Rule::kw_in => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing reduce expression: {rule:?}"
                )))
            }
        }
    }

    let mut expressions = expressions.into_iter();
    let initial = expressions
        .next()
        .ok_or_else(|| Error::Parse("reduce expression is missing initial value".to_string()))?;
    let list = expressions
        .next()
        .ok_or_else(|| Error::Parse("reduce expression is missing list".to_string()))?;
    let expression = expressions
        .next()
        .ok_or_else(|| Error::Parse("reduce expression is missing projection".to_string()))?;
    if expressions.next().is_some() {
        return Err(Error::Parse(
            "reduce expression has too many expressions".to_string(),
        ));
    }

    Ok(Expression::Reduce {
        accumulator: accumulator
            .ok_or_else(|| Error::Parse("reduce expression is missing accumulator".to_string()))?,
        initial: Box::new(initial),
        variable: variable
            .ok_or_else(|| Error::Parse("reduce expression is missing variable".to_string()))?,
        list: Box::new(list),
        expression: Box::new(expression),
    })
}

fn build_list_predicate_expression(
    list_predicate_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let mut mode = None;
    let mut variable = None;
    let mut list = None;
    let mut predicate = None;

    for pair in list_predicate_expression.into_inner() {
        match pair.as_rule() {
            Rule::list_predicate_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "all" => ListPredicateMode::All,
                    "any" => ListPredicateMode::Any,
                    "none" => ListPredicateMode::None,
                    "single" => ListPredicateMode::Single,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported list predicate function `{function}`"
                        )))
                    }
                });
            }
            Rule::identifier => variable = Some(build_identifier(pair)?),
            Rule::expression => list = Some(build_expression(pair)?),
            Rule::predicate => predicate = Some(build_predicate(pair)?),
            Rule::kw_in | Rule::kw_where => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing list predicate expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::ListPredicate {
        mode: mode.ok_or_else(|| {
            Error::Parse("list predicate expression is missing function name".to_string())
        })?,
        variable: variable.ok_or_else(|| {
            Error::Parse("list predicate expression is missing variable".to_string())
        })?,
        list: Box::new(list.ok_or_else(|| {
            Error::Parse("list predicate expression is missing list".to_string())
        })?),
        predicate: Box::new(predicate.ok_or_else(|| {
            Error::Parse("list predicate expression is missing predicate".to_string())
        })?),
    })
}

fn build_list_comprehension_expression(
    list_comprehension_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let mut variable = None;
    let mut list = None;
    let mut predicate = None;
    let mut projection = None;

    for pair in list_comprehension_expression.into_inner() {
        match pair.as_rule() {
            Rule::identifier => variable = Some(build_identifier(pair)?),
            Rule::expression if list.is_none() => list = Some(build_expression(pair)?),
            Rule::expression => projection = Some(build_expression(pair)?),
            Rule::predicate => predicate = Some(build_predicate(pair)?),
            Rule::kw_in | Rule::kw_where => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing list comprehension expression: {rule:?}"
                )))
            }
        }
    }

    let variable = variable.ok_or_else(|| {
        Error::Parse("list comprehension expression is missing variable".to_string())
    })?;
    let list = list
        .ok_or_else(|| Error::Parse("list comprehension expression is missing list".to_string()))?;
    let projection =
        projection.unwrap_or_else(|| Expression::Operand(Operand::Variable(variable.clone())));

    Ok(Expression::ListComprehension {
        variable,
        list: Box::new(list),
        predicate: predicate.map(Box::new),
        projection: Box::new(projection),
    })
}

fn build_pattern_comprehension_expression(
    pattern_comprehension_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let mut pattern = None;
    let mut predicate = None;
    let mut projection = None;

    for pair in pattern_comprehension_expression.into_inner() {
        match pair.as_rule() {
            Rule::regular_pattern => pattern = Some(build_regular_pattern(None, None, pair)?),
            Rule::predicate => predicate = Some(build_predicate(pair)?),
            Rule::expression => projection = Some(build_expression(pair)?),
            Rule::kw_where => {}
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing pattern comprehension: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::PatternComprehension {
        pattern: pattern
            .ok_or_else(|| Error::Parse("pattern comprehension is missing pattern".to_string()))?,
        predicate: predicate.map(Box::new),
        projection: Box::new(projection.ok_or_else(|| {
            Error::Parse("pattern comprehension is missing projection".to_string())
        })?),
    })
}

fn build_string_case_expression(string_case_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut function = None;
    let mut expression = None;

    for pair in string_case_expression.into_inner() {
        match pair.as_rule() {
            Rule::string_case_function_name => function = Some(pair.as_str().to_ascii_lowercase()),
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing string case expression: {rule:?}"
                )))
            }
        }
    }

    let expression =
        Box::new(expression.ok_or_else(|| {
            Error::Parse("string case expression is missing argument".to_string())
        })?);

    match function.as_deref() {
        Some("tolower") => Ok(Expression::ToLower(expression)),
        Some("toupper") => Ok(Expression::ToUpper(expression)),
        Some(function) => Err(Error::Parse(format!(
            "unsupported string case function `{function}`"
        ))),
        None => Err(Error::Parse(
            "string case expression is missing function name".to_string(),
        )),
    }
}

fn build_to_string_expression(to_string_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = to_string_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toString expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToString(Box::new(expression)))
}

fn build_to_integer_expression(to_integer_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = to_integer_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toInteger expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToInteger(Box::new(expression)))
}

fn build_to_float_expression(to_float_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = to_float_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toFloat expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToFloat(Box::new(expression)))
}

fn build_to_boolean_expression(to_boolean_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = to_boolean_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toBoolean expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToBoolean(Box::new(expression)))
}

fn build_to_string_or_null_expression(
    to_string_or_null_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let expression = to_string_or_null_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toStringOrNull expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToStringOrNull(Box::new(expression)))
}

fn build_to_integer_or_null_expression(
    to_integer_or_null_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let expression = to_integer_or_null_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toIntegerOrNull expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToIntegerOrNull(Box::new(expression)))
}

fn build_to_float_or_null_expression(
    to_float_or_null_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let expression = to_float_or_null_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toFloatOrNull expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToFloatOrNull(Box::new(expression)))
}

fn build_to_boolean_or_null_expression(
    to_boolean_or_null_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let expression = to_boolean_or_null_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("toBooleanOrNull expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::ToBooleanOrNull(Box::new(expression)))
}

fn build_is_empty_expression(is_empty_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = is_empty_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("isEmpty expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::IsEmpty(Box::new(expression)))
}

fn build_list_accessor_expression(list_accessor_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut function = None;
    let mut expression = None;

    for pair in list_accessor_expression.into_inner() {
        match pair.as_rule() {
            Rule::list_accessor_function_name => {
                function = Some(pair.as_str().to_ascii_lowercase())
            }
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing list accessor expression: {rule:?}"
                )))
            }
        }
    }

    let expression =
        Box::new(expression.ok_or_else(|| {
            Error::Parse("list accessor expression is missing argument".to_string())
        })?);

    match function.as_deref() {
        Some("head") => Ok(Expression::Head(expression)),
        Some("last") => Ok(Expression::Last(expression)),
        Some("tail") => Ok(Expression::Tail(expression)),
        Some(function) => Err(Error::Parse(format!(
            "unsupported list accessor function `{function}`"
        ))),
        None => Err(Error::Parse(
            "list accessor expression is missing function name".to_string(),
        )),
    }
}

fn build_range_expression(range_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut expressions = range_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression);
    let start = expressions
        .next()
        .ok_or_else(|| Error::Parse("range expression is missing start".to_string()))??;
    let end = expressions
        .next()
        .ok_or_else(|| Error::Parse("range expression is missing end".to_string()))??;
    let step = expressions.next().transpose()?;
    if expressions.next().is_some() {
        return Err(Error::Parse(
            "range expression accepts at most three arguments".to_string(),
        ));
    }

    Ok(Expression::Range {
        start: Box::new(start),
        end: Box::new(end),
        step: step.map(Box::new),
    })
}

fn build_list_index_expression(list_index_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut value = None;
    let mut index = None;

    for pair in list_index_expression.into_inner() {
        match pair.as_rule() {
            Rule::list_index_base => {
                let base = pair.into_inner().next().ok_or_else(|| {
                    Error::Parse("list index expression is missing value".to_string())
                })?;
                value = Some(build_list_index_base(base)?);
            }
            Rule::expression => index = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing list index expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::ListIndex {
        value: Box::new(
            value.ok_or_else(|| {
                Error::Parse("list index expression is missing value".to_string())
            })?,
        ),
        index: Box::new(
            index.ok_or_else(|| {
                Error::Parse("list index expression is missing index".to_string())
            })?,
        ),
    })
}

fn build_list_slice_expression(list_slice_expression: Pair<'_, Rule>) -> Result<Expression> {
    let text = list_slice_expression.as_str().to_string();
    let mut value = None;
    let mut bounds = Vec::new();

    for pair in list_slice_expression.into_inner() {
        match pair.as_rule() {
            Rule::list_index_base => {
                let base = pair.into_inner().next().ok_or_else(|| {
                    Error::Parse("list slice expression is missing value".to_string())
                })?;
                value = Some(build_list_index_base(base)?);
            }
            Rule::expression => bounds.push(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing list slice expression: {rule:?}"
                )))
            }
        }
    }

    let (start, end) = match bounds.len() {
        0 => (None, None),
        1 => {
            if text.contains("[..") {
                (None, Some(Box::new(bounds.remove(0))))
            } else {
                (Some(Box::new(bounds.remove(0))), None)
            }
        }
        2 => (
            Some(Box::new(bounds.remove(0))),
            Some(Box::new(bounds.remove(0))),
        ),
        _ => {
            return Err(Error::Parse(
                "list slice expression accepts at most two bounds".to_string(),
            ))
        }
    };

    Ok(Expression::ListSlice {
        value: Box::new(
            value.ok_or_else(|| {
                Error::Parse("list slice expression is missing value".to_string())
            })?,
        ),
        start,
        end,
    })
}

fn build_list_index_base(base: Pair<'_, Rule>) -> Result<Expression> {
    match base.as_rule() {
        Rule::list_expression => build_list_expression(base),
        Rule::range_expression => build_range_expression(base),
        Rule::split_expression => build_split_expression(base),
        Rule::reverse_expression => build_reverse_expression(base),
        Rule::property_operand => Ok(Expression::Operand(build_property_operand(base)?)),
        Rule::parameter => Ok(Expression::Operand(build_parameter_operand(base)?)),
        rule => Err(Error::Parse(format!(
            "unexpected list index base rule: {rule:?}"
        ))),
    }
}

fn build_size_expression(size_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = size_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("size expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Size(Box::new(expression)))
}

fn build_substring_expression(substring_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut expressions = substring_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression);
    let value = expressions
        .next()
        .ok_or_else(|| Error::Parse("substring expression is missing value".to_string()))??;
    let start = expressions
        .next()
        .ok_or_else(|| Error::Parse("substring expression is missing start".to_string()))??;
    let length = expressions.next().transpose()?.map(Box::new);

    Ok(Expression::Substring {
        value: Box::new(value),
        start: Box::new(start),
        length,
    })
}

fn build_replace_expression(replace_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut expressions = replace_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression);
    let value = expressions
        .next()
        .ok_or_else(|| Error::Parse("replace expression is missing value".to_string()))??;
    let search = expressions
        .next()
        .ok_or_else(|| Error::Parse("replace expression is missing search".to_string()))??;
    let replacement = expressions
        .next()
        .ok_or_else(|| Error::Parse("replace expression is missing replacement".to_string()))??;

    Ok(Expression::Replace {
        value: Box::new(value),
        search: Box::new(search),
        replacement: Box::new(replacement),
    })
}

fn build_trim_expression(trim_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut mode = None;
    let mut expression = None;

    for pair in trim_expression.into_inner() {
        match pair.as_rule() {
            Rule::trim_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "trim" => TrimMode::Both,
                    "ltrim" => TrimMode::Left,
                    "rtrim" => TrimMode::Right,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported trim function `{function}`"
                        )))
                    }
                })
            }
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing trim expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::Trim {
        mode: mode
            .ok_or_else(|| Error::Parse("trim expression is missing function".to_string()))?,
        expression: Box::new(
            expression
                .ok_or_else(|| Error::Parse("trim expression is missing argument".to_string()))?,
        ),
    })
}

fn build_split_expression(split_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut expressions = split_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression);
    let value = expressions
        .next()
        .ok_or_else(|| Error::Parse("split expression is missing value".to_string()))??;
    let delimiter = expressions
        .next()
        .ok_or_else(|| Error::Parse("split expression is missing delimiter".to_string()))??;

    Ok(Expression::Split {
        value: Box::new(value),
        delimiter: Box::new(delimiter),
    })
}

fn build_string_slice_expression(string_slice_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut mode = None;
    let mut expressions = Vec::new();

    for pair in string_slice_expression.into_inner() {
        match pair.as_rule() {
            Rule::string_slice_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "left" => StringSliceMode::Left,
                    "right" => StringSliceMode::Right,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported string slice function `{function}`"
                        )))
                    }
                })
            }
            Rule::expression => expressions.push(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing string slice expression: {rule:?}"
                )))
            }
        }
    }

    let mut expressions = expressions.into_iter();
    let value = expressions
        .next()
        .ok_or_else(|| Error::Parse("string slice expression is missing value".to_string()))?;
    let length = expressions
        .next()
        .ok_or_else(|| Error::Parse("string slice expression is missing length".to_string()))?;

    Ok(Expression::StringSlice {
        mode: mode.ok_or_else(|| {
            Error::Parse("string slice expression is missing function".to_string())
        })?,
        value: Box::new(value),
        length: Box::new(length),
    })
}

fn build_reverse_expression(reverse_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = reverse_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("reverse expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Reverse(Box::new(expression)))
}

fn build_abs_expression(abs_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = abs_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("abs expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Abs(Box::new(expression)))
}

fn build_rounding_expression(rounding_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut mode = None;
    let mut expression = None;

    for pair in rounding_expression.into_inner() {
        match pair.as_rule() {
            Rule::rounding_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "ceil" => RoundingMode::Ceil,
                    "floor" => RoundingMode::Floor,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported rounding function `{function}`"
                        )))
                    }
                })
            }
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing rounding expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::Rounding {
        mode: mode
            .ok_or_else(|| Error::Parse("rounding expression is missing function".to_string()))?,
        expression: Box::new(
            expression.ok_or_else(|| {
                Error::Parse("rounding expression is missing argument".to_string())
            })?,
        ),
    })
}

fn build_sign_expression(sign_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = sign_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("sign expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Sign(Box::new(expression)))
}

fn build_sqrt_expression(sqrt_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = sqrt_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("sqrt expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Sqrt(Box::new(expression)))
}

fn build_round_expression(round_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = round_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("round expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Round(Box::new(expression)))
}

fn build_log_expression(log_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = log_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("log expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Log(Box::new(expression)))
}

fn build_log10_expression(log10_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = log10_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("log10 expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Log10(Box::new(expression)))
}

fn build_exp_expression(exp_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = exp_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("exp expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Exp(Box::new(expression)))
}

fn build_angle_conversion_expression(
    angle_conversion_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let mut mode = None;
    let mut expression = None;

    for pair in angle_conversion_expression.into_inner() {
        match pair.as_rule() {
            Rule::angle_conversion_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "degrees" => AngleConversionMode::Degrees,
                    "radians" => AngleConversionMode::Radians,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported angle conversion function `{function}`"
                        )))
                    }
                })
            }
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing angle conversion expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::AngleConversion {
        mode: mode.ok_or_else(|| {
            Error::Parse("angle conversion expression is missing function".to_string())
        })?,
        expression: Box::new(expression.ok_or_else(|| {
            Error::Parse("angle conversion expression is missing argument".to_string())
        })?),
    })
}

fn build_trigonometric_expression(trigonometric_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut mode = None;
    let mut expression = None;

    for pair in trigonometric_expression.into_inner() {
        match pair.as_rule() {
            Rule::trigonometric_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "sin" => TrigonometricMode::Sin,
                    "cos" => TrigonometricMode::Cos,
                    "tan" => TrigonometricMode::Tan,
                    "cot" => TrigonometricMode::Cot,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported trigonometric function `{function}`"
                        )))
                    }
                })
            }
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing trigonometric expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::Trigonometric {
        mode: mode.ok_or_else(|| {
            Error::Parse("trigonometric expression is missing function".to_string())
        })?,
        expression: Box::new(expression.ok_or_else(|| {
            Error::Parse("trigonometric expression is missing argument".to_string())
        })?),
    })
}

fn build_inverse_trigonometric_expression(
    inverse_trigonometric_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let mut mode = None;
    let mut expression = None;

    for pair in inverse_trigonometric_expression.into_inner() {
        match pair.as_rule() {
            Rule::inverse_trigonometric_function_name => {
                mode = Some(match pair.as_str().to_ascii_lowercase().as_str() {
                    "acos" => InverseTrigonometricMode::Acos,
                    "asin" => InverseTrigonometricMode::Asin,
                    "atan" => InverseTrigonometricMode::Atan,
                    function => {
                        return Err(Error::Parse(format!(
                            "unsupported inverse trigonometric function `{function}`"
                        )))
                    }
                })
            }
            Rule::expression => expression = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing inverse trigonometric expression: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::InverseTrigonometric {
        mode: mode.ok_or_else(|| {
            Error::Parse("inverse trigonometric expression is missing function".to_string())
        })?,
        expression: Box::new(expression.ok_or_else(|| {
            Error::Parse("inverse trigonometric expression is missing argument".to_string())
        })?),
    })
}

fn build_atan2_expression(atan2_expression: Pair<'_, Rule>) -> Result<Expression> {
    let mut expressions = atan2_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression);

    let y = expressions
        .next()
        .ok_or_else(|| Error::Parse("atan2 expression is missing y argument".to_string()))??;
    let x = expressions
        .next()
        .ok_or_else(|| Error::Parse("atan2 expression is missing x argument".to_string()))??;

    if expressions.next().is_some() {
        return Err(Error::Parse(
            "atan2 expression has too many arguments".to_string(),
        ));
    }

    Ok(Expression::Atan2 {
        y: Box::new(y),
        x: Box::new(x),
    })
}

fn build_haversin_expression(haversin_expression: Pair<'_, Rule>) -> Result<Expression> {
    let expression = haversin_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("haversin expression is missing argument".to_string()))
        .and_then(build_expression)?;

    Ok(Expression::Haversin(Box::new(expression)))
}

fn build_list_expression(list_expression: Pair<'_, Rule>) -> Result<Expression> {
    list_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::expression)
        .map(build_expression)
        .collect::<Result<Vec<_>>>()
        .map(Expression::List)
}

fn build_map_expression(map_expression: Pair<'_, Rule>) -> Result<Expression> {
    map_expression
        .into_inner()
        .filter(|pair| pair.as_rule() == Rule::map_entry)
        .map(build_map_entry)
        .collect::<Result<BTreeMap<_, _>>>()
        .map(Expression::Map)
}

fn build_map_entry(map_entry: Pair<'_, Rule>) -> Result<(String, Expression)> {
    let mut key = None;
    let mut value = None;

    for pair in map_entry.into_inner() {
        match pair.as_rule() {
            Rule::identifier => key = Some(build_identifier(pair)?),
            Rule::expression => value = Some(build_expression(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing map entry: {rule:?}"
                )))
            }
        }
    }

    Ok((
        key.ok_or_else(|| Error::Parse("map entry is missing key".to_string()))?,
        value.ok_or_else(|| Error::Parse("map entry is missing value".to_string()))?,
    ))
}

fn build_map_projection_expression(
    map_projection_expression: Pair<'_, Rule>,
) -> Result<Expression> {
    let mut variable = None;
    let mut items = Vec::new();

    for pair in map_projection_expression.into_inner() {
        match pair.as_rule() {
            Rule::identifier => variable = Some(build_identifier(pair)?),
            Rule::map_projection_item => items.push(build_map_projection_item(pair)?),
            rule => {
                return Err(Error::Parse(format!(
                    "unexpected rule while parsing map projection: {rule:?}"
                )))
            }
        }
    }

    Ok(Expression::MapProjection {
        variable: variable
            .ok_or_else(|| Error::Parse("map projection is missing variable".to_string()))?,
        items,
    })
}

fn build_map_projection_item(map_projection_item: Pair<'_, Rule>) -> Result<MapProjectionItem> {
    let item = map_projection_item
        .into_inner()
        .next()
        .ok_or_else(|| Error::Parse("map projection item is empty".to_string()))?;

    match item.as_rule() {
        Rule::map_projection_all_properties => Ok(MapProjectionItem::AllProperties),
        Rule::map_projection_property => {
            let property = item
                .into_inner()
                .find(|pair| pair.as_rule() == Rule::identifier)
                .map(build_identifier)
                .transpose()?
                .ok_or_else(|| {
                    Error::Parse("map projection property is missing name".to_string())
                })?;
            Ok(MapProjectionItem::Property(property))
        }
        Rule::map_projection_variable => {
            let variable = item
                .into_inner()
                .find(|pair| pair.as_rule() == Rule::identifier)
                .map(build_identifier)
                .transpose()?
                .ok_or_else(|| {
                    Error::Parse("map projection variable is missing name".to_string())
                })?;
            Ok(MapProjectionItem::Variable(variable))
        }
        Rule::map_projection_expression_item => {
            let mut key = None;
            let mut expression = None;
            for pair in item.into_inner() {
                match pair.as_rule() {
                    Rule::identifier => key = Some(build_identifier(pair)?),
                    Rule::expression => expression = Some(build_expression(pair)?),
                    rule => {
                        return Err(Error::Parse(format!(
                            "unexpected rule while parsing map projection expression item: {rule:?}"
                        )))
                    }
                }
            }

            Ok(MapProjectionItem::Expression {
                key: key.ok_or_else(|| {
                    Error::Parse("map projection expression item is missing key".to_string())
                })?,
                expression: expression.ok_or_else(|| {
                    Error::Parse("map projection expression item is missing expression".to_string())
                })?,
            })
        }
        rule => Err(Error::Parse(format!(
            "unexpected map projection item: {rule:?}"
        ))),
    }
}

fn build_sum_expression(sum_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    build_distinct_expression_aggregate(
        sum_expression,
        "sum",
        |variable, key| ReturnExpression::SumProperty { variable, key },
        ReturnExpression::SumExpression,
        ReturnExpression::SumDistinctExpression,
    )
}

fn build_avg_expression(avg_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    build_distinct_expression_aggregate(
        avg_expression,
        "avg",
        |variable, key| ReturnExpression::AvgProperty { variable, key },
        ReturnExpression::AvgExpression,
        ReturnExpression::AvgDistinctExpression,
    )
}

fn build_min_expression(min_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    build_distinct_expression_aggregate(
        min_expression,
        "min",
        |variable, key| ReturnExpression::MinProperty { variable, key },
        ReturnExpression::MinExpression,
        ReturnExpression::MinDistinctExpression,
    )
}

fn build_max_expression(max_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    build_distinct_expression_aggregate(
        max_expression,
        "max",
        |variable, key| ReturnExpression::MaxProperty { variable, key },
        ReturnExpression::MaxExpression,
        ReturnExpression::MaxDistinctExpression,
    )
}

fn build_distinct_expression_aggregate(
    aggregate_expression: Pair<'_, Rule>,
    function_name: &str,
    property_builder: fn(String, String) -> ReturnExpression,
    expression_builder: fn(Expression) -> ReturnExpression,
    distinct_builder: fn(Expression) -> ReturnExpression,
) -> Result<ReturnExpression> {
    let distinct = aggregate_expression
        .clone()
        .into_inner()
        .any(|pair| pair.as_rule() == Rule::aggregate_distinct_argument);
    let expression = aggregate_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse(format!("{function_name} expression is missing an argument")))
        .and_then(build_expression)?;

    if distinct {
        return Ok(distinct_builder(expression));
    }

    match expression {
        Expression::Operand(Operand::Property { variable, key }) => {
            Ok(property_builder(variable, key))
        }
        expression => Ok(expression_builder(expression)),
    }
}

fn build_collect_expression(collect_expression: Pair<'_, Rule>) -> Result<ReturnExpression> {
    let argument = collect_expression
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::collect_argument)
        .ok_or_else(|| Error::Parse("collect expression is missing an argument".to_string()))?;
    let distinct = argument
        .clone()
        .into_inner()
        .any(|pair| pair.as_rule() == Rule::collect_distinct_argument);
    let inner = argument
        .into_inner()
        .find(|pair| pair.as_rule() == Rule::expression)
        .ok_or_else(|| Error::Parse("collect expression is missing an argument".to_string()))?;
    let expression = build_expression(inner)?;

    match expression {
        Expression::Operand(Operand::Property { variable, key }) => {
            if distinct {
                Ok(ReturnExpression::CollectDistinctProperty { variable, key })
            } else {
                Ok(ReturnExpression::CollectProperty { variable, key })
            }
        }
        Expression::Operand(Operand::Variable(variable)) => {
            if distinct {
                Ok(ReturnExpression::CollectDistinctVariable(variable))
            } else {
                Ok(ReturnExpression::CollectVariable(variable))
            }
        }
        expression => {
            if distinct {
                Ok(ReturnExpression::CollectDistinctExpression(expression))
            } else {
                Ok(ReturnExpression::CollectExpression(expression))
            }
        }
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
                build_identifier(parameter)?,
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
    let variable =
        build_identifier(parts.next().ok_or_else(|| {
            Error::Parse("graph function return is missing argument".to_string())
        })?)?;

    match function.as_str() {
        "labels" => Ok(ReturnExpression::Labels(variable)),
        "type" => Ok(ReturnExpression::Type(variable)),
        "properties" => Ok(ReturnExpression::Properties(variable)),
        "keys" => Ok(ReturnExpression::Keys(variable)),
        "elementid" => Ok(ReturnExpression::ElementId(variable)),
        "id" => Ok(ReturnExpression::Id(variable)),
        "startnode" => Ok(ReturnExpression::StartNode(variable)),
        "endnode" => Ok(ReturnExpression::EndNode(variable)),
        "nodes" => Ok(ReturnExpression::Nodes(variable)),
        "relationships" => Ok(ReturnExpression::Relationships(variable)),
        "length" => Ok(ReturnExpression::Length(variable)),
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
                Rule::count_distinct_star_argument | Rule::count_argument | Rule::star_return
            )
        })
        .ok_or_else(|| Error::Parse("count expression is missing an argument".to_string()))?;

    match argument.as_rule() {
        Rule::count_distinct_star_argument => Ok(ReturnExpression::CountDistinctStar),
        Rule::count_argument => {
            let distinct = argument
                .clone()
                .into_inner()
                .any(|pair| pair.as_rule() == Rule::count_distinct_argument);
            let inner = argument
                .into_inner()
                .find(|pair| pair.as_rule() == Rule::expression)
                .ok_or_else(|| {
                    Error::Parse("count expression is missing an argument".to_string())
                })?;
            let expression = build_expression(inner)?;
            match expression {
                Expression::Operand(Operand::Property { variable, key }) => {
                    if distinct {
                        Ok(ReturnExpression::CountDistinctProperty { variable, key })
                    } else {
                        Ok(ReturnExpression::CountProperty { variable, key })
                    }
                }
                Expression::Operand(Operand::Variable(variable)) => {
                    if distinct {
                        Ok(ReturnExpression::CountDistinctVariable(variable))
                    } else {
                        Ok(ReturnExpression::CountVariable(variable))
                    }
                }
                expression => {
                    if distinct {
                        Ok(ReturnExpression::CountDistinctExpression(expression))
                    } else {
                        Ok(ReturnExpression::CountExpression(expression))
                    }
                }
            }
        }
        Rule::star_return => Ok(ReturnExpression::CountStar),
        rule => Err(Error::Parse(format!("unexpected count argument: {rule:?}"))),
    }
}

fn build_identifier(identifier: Pair<'_, Rule>) -> Result<String> {
    if identifier.as_rule() != Rule::identifier {
        return Err(Error::Parse(format!(
            "expected identifier, got {:?}",
            identifier.as_rule()
        )));
    }
    build_identifier_text(identifier.as_str())
}

fn build_identifier_text(text: &str) -> Result<String> {
    if !text.starts_with('`') {
        return Ok(text.to_string());
    }

    if !text.ends_with('`') || text.len() < 2 {
        return Err(Error::Parse("unterminated escaped identifier".to_string()));
    }

    let mut result = String::new();
    let mut chars = text[1..text.len() - 1].chars().peekable();
    while let Some(character) = chars.next() {
        if character == '`' {
            if chars.next_if_eq(&'`').is_some() {
                result.push('`');
            } else {
                return Err(Error::Parse(
                    "escaped identifier contains an unescaped backtick".to_string(),
                ));
            }
        } else {
            result.push(character);
        }
    }

    Ok(result)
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
    fn parses_return_without_match() {
        let query = parse_query("RETURN 1 AS one, [1, 2] AS xs").expect("parse query");

        assert!(!query.has_initial_match);
        assert!(query.extra_matches.is_empty());
        assert_eq!(
            return_items(&query),
            &[
                ReturnItem {
                    expression: ReturnExpression::Scalar(Expression::Literal(Value::Integer(1))),
                    alias: Some("one".to_string()),
                },
                ReturnItem {
                    expression: ReturnExpression::Scalar(Expression::List(vec![
                        Expression::Literal(Value::Integer(1)),
                        Expression::Literal(Value::Integer(2)),
                    ])),
                    alias: Some("xs".to_string()),
                },
            ]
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
                item: Expression::Operand(Operand::Property { .. }),
                list: Expression::List(_),
            })
        ));
    }

    #[test]
    fn parses_where_in_parameter() {
        let query = parse_query("MATCH (n) WHERE n.name IN $names RETURN n").expect("parse query");

        assert!(matches!(
            query.predicate,
            Some(Predicate::In {
                list: Expression::Parameter(ref name),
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
                list: Expression::List(ref values),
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
                right: Expression::Parameter(ref name),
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
    fn parses_where_bare_operand() {
        let query = parse_query("MATCH (n) WHERE n.active RETURN n").expect("bare operand");

        assert!(matches!(
            query.predicate,
            Some(Predicate::Boolean(Expression::Operand(
                Operand::Property { .. }
            )))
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
    fn parses_explicit_with_items() {
        let query = parse_query("MATCH (n) WITH n AS user RETURN user").expect("parse query");
        let with = query.with.expect("WITH projection");

        let ReturnProjection::Items(items) = with.projection else {
            panic!("expected WITH items");
        };
        assert_eq!(items[0].alias.as_deref(), Some("user"));
        assert_eq!(variable_expression(&items[0]), "n");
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
    fn parses_return_count_distinct_star() {
        let query =
            parse_query("MATCH (n) RETURN count(DISTINCT *) AS total").expect("parse query");
        let returns = return_items(&query);

        assert_eq!(returns[0].expression, ReturnExpression::CountDistinctStar);
        assert_eq!(returns[0].alias.as_deref(), Some("total"));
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
    fn parses_anonymous_intermediate_chain_nodes() {
        let query = parse_query("MATCH (a)-[r]->()-[s]->(b) RETURN b")
            .expect("anonymous intermediate node");

        assert_eq!(
            query.pattern.chains[0].node.variable.as_deref(),
            Some("__littlegraph_anon_1")
        );
        assert_eq!(
            query.pattern.chains[1].left_variable.as_deref(),
            Some("__littlegraph_anon_1")
        );
    }

    #[test]
    fn parses_anonymous_initial_chain_source_nodes() {
        let query = parse_query("MATCH ()-[r]->(b) RETURN b").expect("anonymous source");

        assert_eq!(
            query.pattern.start.variable.as_deref(),
            Some("__littlegraph_anon_0")
        );
        assert_eq!(
            query.pattern.chains[0].left_variable.as_deref(),
            Some("__littlegraph_anon_0")
        );
    }
}
