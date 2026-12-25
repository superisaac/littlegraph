use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::LazyLock;

use regex::Regex;

use cypher_rs_zk::{
    BinOp as CypherBinOp, CallClause as CypherCallClause, Clause,
    CreateClause as CypherCreateClause, DeleteClause as CypherDeleteClause,
    Direction as CypherDirection, Expr, FunctionArguments, Literal,
    MatchClause as CypherMatchClause, MergeAction as CypherMergeAction,
    MergeActionKind as CypherMergeActionKind, MergeClause as CypherMergeClause,
    NodePattern as CypherNodePattern, Pattern as CypherPattern, RelPattern as CypherRelPattern,
    ReturnClause, SetClause as CypherSetClause, SetItem as CypherSetItem, UnOp as CypherUnOp,
    UnwindClause as CypherUnwindClause,
};

use crate::cypher::ast::{
    AdminCommand, CallSubquery, ComparisonOperator, CreateRelationshipStatement, CreateStatement,
    DeleteStatement, Direction, Expression, ForeachStatement, LoadCsvClause, MatchClause,
    MergeAction, MergeBranch, MergeStatement, NodePattern, Operand, OrderDirection, OrderItem,
    Pattern, PatternChain, Predicate, ProcedureCall, ProcedureYield, PropertyPredicate, Query,
    QueryOptions, RelationshipPattern, RemoveItem, RemoveStatement,
    ReplaceMatchedRelationshipStatement, ReturnExpression, ReturnItem, ReturnProjection, RowCount,
    RowUpdate, SchemaCommand, SetItem, SetStatement, StartClause, StartEntity, StartLookup,
    Statement, StringOperator, TransactionDisjoint, TransactionErrorFallback, TransactionErrorMode,
    TransactionSubquery, UnwindClause, WhenBranch, WithProjection,
};
use crate::error::{Error, Result};
use crate::value::Value;

// Preserve byte offsets so captures over the mask can be copied from the input.
fn mask_quoted_text_and_comments(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut masked = bytes.to_vec();
    let mut start = 0;
    while let Some(&byte) = bytes.get(start) {
        let mut end = start + 1;
        match byte {
            b'\'' | b'"' | b'`' => {
                while let Some(&next) = bytes.get(end) {
                    end += 1;
                    if next == byte {
                        if byte == b'`' && bytes.get(end) == Some(&b'`') {
                            end += 1;
                        } else {
                            break;
                        }
                    } else if byte != b'`' && next == b'\\' && end < bytes.len() {
                        end += 1;
                    }
                }
            }
            b'/' if bytes.get(end) == Some(&b'/') => {
                while bytes
                    .get(end)
                    .is_some_and(|next| !matches!(next, b'\n' | b'\r'))
                {
                    end += 1;
                }
            }
            b'/' if bytes.get(end) == Some(&b'*') => {
                let content = end + 1;
                end = bytes[content..]
                    .windows(2)
                    .position(|pair| pair == b"*/")
                    .map_or(bytes.len(), |offset| content + offset + 2);
            }
            _ => {
                start = end;
                continue;
            }
        }
        masked[start..end].fill(b' ');
        start = end;
    }
    String::from_utf8(masked).expect("mask preserves UTF-8 byte boundaries")
}

fn quantified_range(quantifier: &str) -> Result<String> {
    let (min, max) = match quantifier {
        "+" => (Some(1), None),
        "*" => (Some(0), None),
        quantifier if quantifier.starts_with('{') => {
            let bounds = quantifier
                .strip_prefix('{')
                .and_then(|value| value.strip_suffix('}'))
                .expect("quantified path bounds");
            if let Some((start, end)) = bounds.split_once(',') {
                let start = start.trim();
                let end = end.trim();
                let min = if start.is_empty() {
                    None
                } else {
                    Some(start.parse::<u64>().map_err(|_| {
                        Error::UnsupportedQueryFeature(
                            "quantified path lower bound must be a non-negative integer".to_owned(),
                        )
                    })?)
                };
                let max = if end.is_empty() {
                    None
                } else {
                    Some(end.parse::<u64>().map_err(|_| {
                        Error::UnsupportedQueryFeature(
                            "quantified path upper bound must be a non-negative integer".to_owned(),
                        )
                    })?)
                };
                (min, max)
            } else {
                let bound = bounds.trim().parse::<u64>().map_err(|_| {
                    Error::UnsupportedQueryFeature(
                        "quantified path bound must be a non-negative integer".to_owned(),
                    )
                })?;
                (Some(bound), Some(bound))
            }
        }
        _ => {
            return Err(Error::UnsupportedQueryFeature(
                "quantified path requires a simple quantifier".to_owned(),
            ))
        }
    };
    if min.is_none() && max.is_none() {
        return Err(Error::Validation(
            "quantified path needs at least one bound".to_owned(),
        ));
    }
    if max == Some(0) {
        return Err(Error::Validation(
            "quantified path upper bound must be positive".to_owned(),
        ));
    }
    Ok(match (min, max) {
        (Some(min), Some(max)) => {
            if min > max {
                return Err(Error::UnsupportedQueryFeature(
                    "quantified path lower bound cannot exceed upper bound".to_owned(),
                ));
            }
            format!("{min}..{max}")
        }
        (Some(min), None) => format!("{min}.."),
        (None, Some(max)) => format!("0..{max}"),
        (None, None) => "0..".to_owned(),
    })
}

fn quantified_edge(input: &str, details: Option<regex::Match<'_>>, range: &str) -> Result<String> {
    let Some(part) = details else {
        return Ok(format!("[*{range}]"));
    };
    let split = part.as_str().find('{').unwrap_or(part.len());
    if part.as_str()[..split].contains('*') {
        return Err(Error::Validation(
            "relationship cannot have two quantifiers".to_owned(),
        ));
    }
    let (head, map) = input[part.range()].split_at(split);
    Ok(format!("[{head}*{range} {map}]"))
}

fn normalize_relationship_quantifiers(input: &str) -> Result<Cow<'_, str>> {
    static POSTFIX: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(\)\s*(?:<-|-))\s*(?:\[([^\]]*)\]\s*)?(->|-)\s*(\{[^}]*\}|[+*])\s*\(")
            .expect("relationship quantifier")
    });
    if !input.contains(['{', '+', '*']) {
        return Ok(Cow::Borrowed(input));
    }
    let mask = mask_quoted_text_and_comments(input);
    let mut output = String::new();
    let mut offset = 0;
    while let Some(captures) = POSTFIX.captures_at(&mask, offset) {
        let whole = captures.get(0).expect("quantified relationship");
        let left = captures.get(1).expect("relationship start");
        let right = &captures[3];
        let details = captures.get(2);
        if left.as_str().contains("<-") && right == "->" {
            return Err(Error::Validation(
                "a quantified relationship cannot point both ways".into(),
            ));
        }
        let range = quantified_range(&captures[4])?;
        output.push_str(&input[offset..left.end()]);
        let edge = quantified_edge(input, details, &range)?;
        output.push_str(&format!("{edge}{right}"));
        offset = whole.end() - 1;
    }
    if offset == 0 {
        return Ok(Cow::Borrowed(input));
    }
    output.push_str(&input[offset..]);
    Ok(Cow::Owned(output))
}

fn normalize_quantified_paths(input: &str) -> Result<Cow<'_, str>> {
    static QUANTIFIED_GROUP: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"\(\s*\(([^()]*)\)\s*(<-|-)\s*(?:\[([^\]]*)\]\s*)?(->|-)\s*\(([^()]*)\)\s*\)\s*(\{[^}]*\}|[+*])",
        )
        .expect("quantified path regex")
    });
    if !input.contains(['{', '+', '*']) {
        return Ok(Cow::Borrowed(input));
    }
    let mask = mask_quoted_text_and_comments(input);
    let mut output = String::new();
    let mut copied_until = 0;
    for captures in QUANTIFIED_GROUP.captures_iter(&mask) {
        let whole = captures.get(0).expect("quantified path match");
        let capture = |index| {
            captures
                .get(index)
                .map_or("", |value| &input[value.range()])
                .trim()
        };
        let start = capture(1);
        let left = capture(2);

        let right = capture(4);
        let end = capture(5);
        let quantifier = captures
            .get(6)
            .expect("quantified path bounds")
            .as_str()
            .trim();
        let range = quantified_range(quantifier)?;
        let direction = match (left, right) {
            ("-", "->") | ("<-", "-") => (left, right),
            ("-", "-") => ("-", "-"),
            _ => {
                return Err(Error::UnsupportedQueryFeature(
                    "quantified path requires a directed or undirected relationship group"
                        .to_owned(),
                ))
            }
        };
        let edge = quantified_edge(input, captures.get(3), &range)?;
        output.push_str(&input[copied_until..whole.start()]);
        let has_left_boundary = mask[..whole.start()].trim_end().ends_with(')');
        if !has_left_boundary || !start.is_empty() {
            output.push_str(&format!("({start})"));
        }
        output.push_str(&format!("{}{edge}{}", direction.0, direction.1));
        if !end.is_empty() || !mask[whole.end()..].trim_start().starts_with('(') {
            output.push_str(&format!("({end})"));
        }
        copied_until = whole.end();
    }
    if copied_until == 0 {
        return Ok(Cow::Borrowed(input));
    }
    output.push_str(&input[copied_until..]);
    Ok(Cow::Owned(output))
}

fn normalize_repeatable_elements(input: &str) -> Result<Cow<'_, str>> {
    static REPEATABLE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)\bmatch\s+(repeatable\s+elements?|different\s+relationships?)(?:\s+bindings)?\b",
        )
        .expect("match mode regex")
    });
    if input.contains('\0') {
        return Err(Error::Parse(
            "NUL is not a valid query character".to_owned(),
        ));
    }
    let mask = mask_quoted_text_and_comments(input);
    let mut output = String::new();
    let mut copied_until = 0;
    for captures in REPEATABLE.captures_iter(&mask) {
        let capture = captures.get(0).expect("matched mode");
        let mode = captures.get(1).expect("mode name");
        let after = mask[capture.end()..].trim_start();
        if !after.starts_with('(')
            && !after.split_once('=').is_some_and(|(name, body)| {
                !name.trim().is_empty()
                    && name.trim().chars().all(|c| c == '_' || c.is_alphanumeric())
                    && body.trim_start().starts_with('(')
            })
        {
            return Err(Error::UnsupportedQueryFeature(
                "match mode requires a simple path pattern".to_owned(),
            ));
        }
        output.push_str(&input[copied_until..mode.start()]);
        if mode.as_str().to_ascii_lowercase().starts_with("repeatable") {
            // The dependency has no match-mode field. Remove the private
            // zero-hop marker during clause conversion, before scope analysis.
            output.push_str("(`\0repeatable`), ");
        }
        copied_until = capture.end();
    }
    if copied_until == 0 {
        return Ok(Cow::Borrowed(input));
    }
    output.push_str(&input[copied_until..]);
    Ok(Cow::Owned(output))
}

#[cfg(test)]
pub fn parse_statement(input: &str) -> Result<Statement> {
    parse_statement_with_options(input).map(|(statement, _)| statement)
}

pub(crate) fn parse_statement_with_options(input: &str) -> Result<(Statement, QueryOptions)> {
    let postfix = normalize_relationship_quantifiers(input)?;
    let quantified = normalize_quantified_paths(&postfix)?;
    let input = normalize_repeatable_elements(quantified.as_ref())?;
    let query = cypher_rs_zk::parse(&input).map_err(|error| Error::Parse(error.to_string()))?;
    let options = convert_query_options(&query.options)?;
    let statement = build_query_statement(query.clauses, &options)?;
    if query.additional_statements.is_empty() {
        return Ok((statement, options));
    }
    let mut statements = vec![(statement, options.clone())];
    for (index, clauses) in query.additional_statements.into_iter().enumerate() {
        let statement_options = convert_query_options(
            query
                .additional_statement_options
                .get(index)
                .map(Vec::as_slice)
                .unwrap_or(&[]),
        )?;
        let statement = build_query_statement(clauses, &statement_options)?;
        statements.push((statement, statement_options));
    }
    Ok((Statement::Sequence(statements), options))
}

fn build_query_statement(clauses: Vec<Clause>, options: &QueryOptions) -> Result<Statement> {
    if clauses.iter().any(|clause| matches!(clause, Clause::Next)) {
        let built = build_query_from_clauses_with_options(clauses, options.clone(), false, true)?;
        return Ok(Statement::Single(built));
    }
    if clauses
        .iter()
        .any(|clause| matches!(clause, Clause::Union(_)))
    {
        return build_union_segment(clauses, options.clone(), false, false).map(Statement::Single);
    }
    build_statement(clauses, options.clone())
}

#[allow(dead_code)]
pub fn parse_query(input: &str) -> Result<Query> {
    let postfix = normalize_relationship_quantifiers(input)?;
    let quantified = normalize_quantified_paths(&postfix)?;
    let input = normalize_repeatable_elements(quantified.as_ref())?;
    let query = cypher_rs_zk::parse(&input).map_err(|error| Error::Parse(error.to_string()))?;
    let options = convert_query_options(&query.options)?;
    build_query_from_clauses(query.clauses, options)
}

fn build_query_from_clauses(clauses: Vec<Clause>, options: QueryOptions) -> Result<Query> {
    build_query_from_clauses_with_options(clauses, options, false, false)
}

fn build_subquery_expression_query(clauses: Vec<Clause>) -> Result<Query> {
    build_query_from_clauses_with_options(clauses, QueryOptions::default(), true, false)
}

fn build_query_from_clauses_with_options(
    clauses: Vec<Clause>,
    options: QueryOptions,
    allow_missing_return: bool,
    allow_row_updates: bool,
) -> Result<Query> {
    if clauses.iter().any(|clause| matches!(clause, Clause::Next)) {
        let mut segments = vec![Vec::new()];
        for clause in clauses {
            if matches!(clause, Clause::Next) {
                segments.push(Vec::new());
            } else {
                segments.last_mut().unwrap().push(clause);
            }
        }
        let mut parsed = segments
            .into_iter()
            .map(|clauses| {
                build_union_segment(
                    clauses,
                    options.clone(),
                    allow_missing_return,
                    allow_row_updates,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let mut first = parsed.remove(0);
        first.next = true;
        first.next_segments = parsed;
        return Ok(first);
    }
    let projection_count = clauses
        .iter()
        .filter(|clause| matches!(clause, Clause::With(_) | Clause::Let(_)))
        .count();
    if projection_count > 2 {
        return build_segmented_query(clauses, options, allow_missing_return, allow_row_updates);
    }
    build_union_segment(clauses, options, allow_missing_return, allow_row_updates)
}

fn build_segmented_query(
    clauses: Vec<Clause>,
    options: QueryOptions,
    allow_missing_return: bool,
    allow_row_updates: bool,
) -> Result<Query> {
    if clauses
        .iter()
        .any(|clause| matches!(clause, Clause::Union(_) | Clause::Next))
    {
        return Err(Error::UnsupportedQueryFeature(
            "multiple projection segments with UNION or NEXT".to_owned(),
        ));
    }
    let mut groups: Vec<Vec<Clause>> = Vec::new();
    let mut current = Vec::new();
    let mut index = 0;
    while index < clauses.len() {
        let clause = clauses[index].clone();
        let is_projection = matches!(clause, Clause::With(_) | Clause::Let(_));
        current.push(clause);
        if is_projection {
            while index + 1 < clauses.len()
                && matches!(
                    clauses[index + 1],
                    Clause::Where(_) | Clause::OrderBy(_) | Clause::Skip(_) | Clause::Limit(_)
                )
            {
                index += 1;
                current.push(clauses[index].clone());
            }
            groups.push(std::mem::take(&mut current));
        }
        index += 1;
    }
    if !current.is_empty() {
        groups.push(current);
    }
    let group_count = groups.len();
    let mut queries = Vec::with_capacity(group_count);
    for (index, group) in groups.into_iter().enumerate() {
        let builder = QueryBuilder {
            allow_missing_return: if index + 1 == group_count {
                allow_missing_return
            } else {
                true
            },
            allow_row_updates: allow_row_updates && index + 1 == group_count,
            ..QueryBuilder::default()
        };
        queries.push(builder.build_with_options(group, options.clone())?);
    }
    let mut iter = queries.into_iter();
    let mut first = iter
        .next()
        .ok_or_else(|| Error::Parse("query requires at least one query segment".to_owned()))?;
    first.next = true;
    first.next_segments = iter.collect();
    Ok(first)
}

fn build_union_segment(
    clauses: Vec<Clause>,
    options: QueryOptions,
    allow_missing_return: bool,
    allow_row_updates: bool,
) -> Result<Query> {
    let mut current = Vec::new();
    let mut arms = Vec::new();
    let mut operators = Vec::new();
    for clause in clauses {
        if let Clause::Union(union) = clause {
            arms.push(std::mem::take(&mut current));
            operators.push(union.all);
        } else {
            current.push(clause);
        }
    }
    arms.push(current);
    let is_union = !operators.is_empty();
    let mut queries = arms.into_iter().map(|clauses| {
        let builder = QueryBuilder {
            allow_missing_return,
            allow_row_updates: allow_row_updates && !is_union,
            ..QueryBuilder::default()
        };
        let query = builder.build_with_options(clauses, options.clone())?;
        if is_union
            && (query.has_row_update()
                || !query.transaction_subqueries.is_empty()
                || !query.schema_commands.is_empty()
                || !query.admin_commands.is_empty())
        {
            return Err(Error::UnsupportedQueryFeature(
                "UNION branches require a read query".to_owned(),
            ));
        }
        Ok(query)
    });
    let mut first = queries.next().expect("query has one or more arms")?;
    first.union_parts = queries
        .zip(operators)
        .map(|(query, all)| query.map(|query| crate::cypher::ast::UnionPart { all, query }))
        .collect::<Result<Vec<_>>>()?;
    Ok(first)
}

fn build_statement(clauses: Vec<Clause>, options: QueryOptions) -> Result<Statement> {
    let fallback_clauses = clauses.clone();
    match build_specialized_statement(clauses, options.clone()) {
        Ok(statement) => Ok(statement),
        Err(Error::UnsupportedWriteQuery(message)) => {
            match build_row_update_statement(fallback_clauses, options) {
                Ok(statement) => Ok(statement),
                Err(_) => Err(Error::UnsupportedWriteQuery(message)),
            }
        }
        Err(error) => Err(error),
    }
}

fn build_row_update_statement(clauses: Vec<Clause>, options: QueryOptions) -> Result<Statement> {
    let builder = QueryBuilder {
        allow_missing_return: false,
        allow_row_updates: true,
        ..QueryBuilder::default()
    };
    builder
        .build_with_options(clauses, options)
        .map(Statement::Single)
}

fn build_specialized_statement(clauses: Vec<Clause>, options: QueryOptions) -> Result<Statement> {
    let write_indexes = clauses
        .iter()
        .enumerate()
        .filter_map(|(index, clause)| {
            matches!(
                clause,
                Clause::Create(_)
                    | Clause::Insert(_)
                    | Clause::Replace(_)
                    | Clause::Merge(_)
                    | Clause::Set(_)
                    | Clause::Remove(_)
                    | Clause::Delete(_)
                    | Clause::Foreach(_)
            )
            .then_some(index)
        })
        .collect::<Vec<_>>();

    let Some(&write_index) = write_indexes.first() else {
        let projection_count = clauses
            .iter()
            .filter(|clause| matches!(clause, Clause::With(_) | Clause::Let(_)))
            .count();
        if projection_count > 2 {
            return build_segmented_query(clauses, options, false, false).map(Statement::Single);
        }
        return QueryBuilder::default()
            .build_with_options(clauses, options)
            .map(Statement::Single);
    };
    if write_indexes.len() != 1 {
        if write_indexes.len() == clauses.len() {
            let statements = clauses
                .into_iter()
                .map(|clause| build_statement(vec![clause], options.clone()))
                .collect::<Result<Vec<_>>>()?;
            return Ok(Statement::WriteSequence(statements));
        }
        return Err(Error::UnsupportedWriteQuery(
            "multiple write clauses require a supported row scope".to_string(),
        ));
    }

    let mut clauses = clauses;
    let trailing = clauses.split_off(write_index + 1);
    let write = clauses
        .pop()
        .ok_or_else(|| Error::Parse("write clause is missing".to_string()))?;
    let matches = convert_write_prefix(clauses)?;

    match write {
        Clause::Create(create) => build_create_statement(matches, create, trailing),
        Clause::Insert(create) => {
            build_create_statement(matches, create, trailing).map(|statement| match statement {
                Statement::Create(value) => Statement::Insert(value),
                Statement::CreateRelationship(value) => Statement::InsertRelationship(value),
                other => other,
            })
        }
        Clause::Replace(create) => {
            if !matches.is_empty() {
                let returns = convert_write_return(trailing.clone())?;
                let mut patterns = create.patterns.clone();
                if patterns.len() != 1 {
                    return Err(Error::UnsupportedWriteQuery(
                        "REPLACE currently supports one pattern".to_owned(),
                    ));
                }
                let pattern = convert_pattern(patterns.remove(0))?;
                if pattern.chains.is_empty() {
                    if pattern.start.variable.is_none() {
                        return Err(Error::Validation(
                            "matched REPLACE requires a node variable".to_owned(),
                        ));
                    }
                    return Ok(Statement::ReplaceMatchedNode(
                        crate::cypher::ast::ReplaceMatchedNodeStatement {
                            matches,
                            node: pattern.start,
                            returns,
                        },
                    ));
                }
                if pattern.chains.len() == 1 && pattern.chains[0].relationship.variable.is_some() {
                    let relationship_variable = matches
                        .iter()
                        .flat_map(|clause| clause.patterns.iter())
                        .flat_map(|matched| matched.chains.iter())
                        .find_map(|chain| chain.relationship.variable.clone())
                        .ok_or_else(|| {
                            Error::Validation(
                                "matched relationship REPLACE requires a relationship variable"
                                    .to_owned(),
                            )
                        })?;
                    return Ok(Statement::ReplaceMatchedRelationship(
                        ReplaceMatchedRelationshipStatement {
                            matches,
                            pattern,
                            relationship_variable,
                            returns,
                        },
                    ));
                }
            }
            build_create_statement(matches, create, trailing).map(|statement| match statement {
                Statement::Create(value) => Statement::Replace(value),
                Statement::CreateRelationship(value) => Statement::ReplaceRelationship(value),
                other => other,
            })
        }
        Clause::Merge(merge_clause) => {
            build_merge_statement(matches, merge_clause, trailing, false)
        }
        Clause::Set(set) => build_set_statement(matches, set, trailing),
        Clause::Foreach(foreach) => build_foreach_statement(matches, foreach, trailing),
        Clause::Remove(remove) => {
            if matches.is_empty() {
                return Err(Error::UnsupportedWriteQuery(
                    "REMOVE without MATCH".to_owned(),
                ));
            }
            let items = remove
                .items
                .into_iter()
                .map(convert_remove_item)
                .collect::<Result<Vec<_>>>()?;
            Ok(Statement::Remove(RemoveStatement {
                matches,
                items,
                returns: convert_write_return(trailing)?,
            }))
        }
        Clause::Delete(delete) => build_delete_statement(matches, delete, trailing),
        _ => unreachable!(),
    }
}

fn convert_schema_command(command: cypher_rs_zk::SchemaCommand) -> SchemaCommand {
    use crate::storage_interface::SchemaEntityType;
    use cypher_rs_zk::SchemaCommand as Command;

    let property_key = |expression: Expr| -> Result<String> {
        match expression {
            Expr::Property { base, key } => match *base {
                Expr::Variable(_) => Ok(key),
                _ => Err(Error::UnsupportedQueryFeature(
                    "schema constraint requires a property expression".to_owned(),
                )),
            },
            _ => Err(Error::UnsupportedQueryFeature(
                "schema constraint requires a property expression".to_owned(),
            )),
        }
    };
    let convert_options = |value: Option<Expr>| -> Result<Option<Expression>> {
        value.map(convert_expression).transpose()
    };
    let result = match command {
        Command::CreateIndex { label, properties } => SchemaCommand::CreateIndex {
            name: format!("index_{label}_{}", properties.join("_")),
            index_type: "RANGE".to_owned(),
            entity_type: SchemaEntityType::Node,
            entity_token: label,
            property_keys: properties,
            if_not_exists: false,
            options: None,
        },
        Command::CreateNamedIndex {
            name,
            label,
            properties,
            if_not_exists,
            options,
            ..
        } => SchemaCommand::CreateIndex {
            name,
            index_type: "RANGE".to_owned(),
            entity_type: SchemaEntityType::Node,
            entity_token: label,
            property_keys: properties,
            if_not_exists,
            options: match convert_options(options) {
                Ok(value) => value,
                Err(error) => return error_schema_command(error),
            },
        },
        Command::CreateRangeIndex {
            name,
            label,
            properties,
            if_not_exists,
            options,
            ..
        } => SchemaCommand::CreateIndex {
            name,
            index_type: "RANGE".to_owned(),
            entity_type: SchemaEntityType::Node,
            entity_token: label,
            property_keys: properties,
            if_not_exists,
            options: match convert_options(options) {
                Ok(value) => value,
                Err(error) => return error_schema_command(error),
            },
        },
        Command::CreateTextIndex {
            name,
            label,
            property,
            if_not_exists,
            options,
            ..
        } => SchemaCommand::CreateIndex {
            name,
            index_type: "TEXT".to_owned(),
            entity_type: SchemaEntityType::Node,
            entity_token: label,
            property_keys: vec![property],
            if_not_exists,
            options: match convert_options(options) {
                Ok(value) => value,
                Err(error) => return error_schema_command(error),
            },
        },
        Command::CreatePointIndex {
            name,
            label,
            property,
            if_not_exists,
            options,
            ..
        } => SchemaCommand::CreateIndex {
            name,
            index_type: "POINT".to_owned(),
            entity_type: SchemaEntityType::Node,
            entity_token: label,
            property_keys: vec![property],
            if_not_exists,
            options: match convert_options(options) {
                Ok(value) => value,
                Err(error) => return error_schema_command(error),
            },
        },
        Command::CreateVectorIndex {
            name,
            label,
            property,
            dimensions,
            similarity_function,
            if_not_exists,
            options,
            ..
        } => {
            let mut legacy = BTreeMap::new();
            if let Some(dimensions) = dimensions {
                legacy.insert(
                    "dimensions".to_owned(),
                    Expression::Literal(Value::Integer(dimensions as i64)),
                );
            }
            if let Some(similarity_function) = similarity_function {
                legacy.insert(
                    "similarity_function".to_owned(),
                    Expression::Literal(Value::String(similarity_function)),
                );
            }
            let options = if legacy.is_empty() {
                match convert_options(options) {
                    Ok(value) => value,
                    Err(error) => return error_schema_command(error),
                }
            } else {
                Some(Expression::Map(legacy))
            };
            SchemaCommand::CreateIndex {
                name,
                index_type: "VECTOR".to_owned(),
                entity_type: SchemaEntityType::Node,
                entity_token: label,
                property_keys: vec![property],
                if_not_exists,
                options,
            }
        }
        Command::CreateFulltextIndex {
            name,
            relationship_type,
            properties,
            if_not_exists,
            options,
            ..
        } => SchemaCommand::CreateIndex {
            name,
            index_type: "FULLTEXT".to_owned(),
            entity_type: SchemaEntityType::Relationship,
            entity_token: relationship_type,
            property_keys: properties,
            if_not_exists,
            options: match convert_options(options) {
                Ok(value) => value,
                Err(error) => return error_schema_command(error),
            },
        },
        Command::CreateNamedNodeConstraint {
            name,
            label,
            property,
            mode,
            ..
        } => SchemaCommand::CreateConstraint {
            name,
            entity_type: SchemaEntityType::Node,
            entity_token: label,
            property_keys: vec![property],
            constraint_type: match mode {
                cypher_rs_zk::NamedConstraintMode::Unique => "UNIQUE".to_owned(),
                cypher_rs_zk::NamedConstraintMode::NodeKey => "UNIQUE_EXISTS".to_owned(),
                cypher_rs_zk::NamedConstraintMode::NotNull => "EXISTS".to_owned(),
            },
        },
        Command::CreateNamedRelationshipConstraint {
            name,
            relationship_type,
            property,
            ..
        } => SchemaCommand::CreateConstraint {
            name,
            entity_type: SchemaEntityType::Relationship,
            entity_token: relationship_type,
            property_keys: vec![property],
            constraint_type: "EXISTS".to_owned(),
        },
        Command::CreateNodeConstraint {
            label,
            expression,
            unique,
            ..
        } => match property_key(expression) {
            Ok(key) => SchemaCommand::CreateConstraint {
                name: format!("constraint_{label}_{key}"),
                entity_type: SchemaEntityType::Node,
                entity_token: label,
                property_keys: vec![key],
                constraint_type: if unique { "UNIQUE" } else { "EXISTS" }.to_owned(),
            },
            Err(error) => return error_schema_command(error),
        },
        Command::CreateRelationshipConstraint {
            relationship_type,
            expression,
            ..
        } => match property_key(expression) {
            Ok(key) => SchemaCommand::CreateConstraint {
                name: format!("constraint_{relationship_type}_{key}"),
                entity_type: SchemaEntityType::Relationship,
                entity_token: relationship_type,
                property_keys: vec![key],
                constraint_type: "EXISTS".to_owned(),
            },
            Err(error) => return error_schema_command(error),
        },
        Command::DropIndex { label, properties } => SchemaCommand::DropIndex {
            name: format!("index_{label}_{}", properties.join("_")),
            if_exists: false,
        },
        Command::DropNamedIndex {
            name, if_exists, ..
        } => SchemaCommand::DropIndex { name, if_exists },
        Command::DropNamedConstraint { name, if_exists } => {
            SchemaCommand::DropConstraint { name, if_exists }
        }
        Command::DropNodeConstraint {
            label, expression, ..
        } => match property_key(expression) {
            Ok(key) => SchemaCommand::DropConstraint {
                name: format!("constraint_{label}_{key}"),
                if_exists: false,
            },
            Err(error) => return error_schema_command(error),
        },
        Command::DropRelationshipConstraint {
            relationship_type,
            expression,
            ..
        } => match property_key(expression) {
            Ok(key) => SchemaCommand::DropConstraint {
                name: format!("constraint_{relationship_type}_{key}"),
                if_exists: false,
            },
            Err(error) => return error_schema_command(error),
        },
    };
    result
}

fn error_schema_command(error: Error) -> SchemaCommand {
    match error {
        Error::UnsupportedQueryFeature(message) => SchemaCommand::Unsupported(message),
        other => SchemaCommand::Unsupported(other.to_string()),
    }
}
fn convert_admin_command(
    command: cypher_rs_zk::AdminCommand,
    options: &QueryOptions,
) -> Result<AdminCommand> {
    Ok(match command {
        cypher_rs_zk::AdminCommand::ShowWithYield {
            kind,
            database_target,
            alias_target: _,
            transaction_targets: _,
            setting_targets: _,
            function_category,
            index_type,
            constraint_filter,
            role_options: _,
            privilege_options: _,
            executable_by: _,
            yield_all,
            yields,
            yield_page,
            predicate,
            projection,
            order_by,
            skip,
            limit,
        } => {
            let filter = convert_show_filter(
                database_target,
                index_type,
                constraint_filter,
                function_category,
            );
            let mut clauses = Vec::new();
            if yield_all || !yields.is_empty() || yield_page.is_some() {
                clauses.push(Clause::With(ReturnClause {
                    distinct: false,
                    include_existing: yield_all || yields.is_empty(),
                    items: yields
                        .iter()
                        .map(|item| cypher_rs_zk::ReturnItem {
                            expr: Expr::Variable(item.field.clone()),
                            alias: item.alias.clone(),
                        })
                        .collect(),
                }));
            }
            if let Some(page) = yield_page {
                let mut order = page.order_by;
                for item in &mut order {
                    if let Expr::Variable(name) = &mut item.expr {
                        if let Some(alias) = yields.iter().find_map(|item| {
                            (item.field == *name)
                                .then_some(item.alias.as_ref())
                                .flatten()
                        }) {
                            name.clone_from(alias);
                        }
                    }
                }
                if !order.is_empty() {
                    clauses.push(Clause::OrderBy(order));
                }
                clauses.extend(page.skip.map(Clause::Skip));
                clauses.extend(page.limit.map(Clause::Limit));
            }
            if let Some(predicate) = predicate {
                clauses.push(Clause::With(show_wildcard_projection()));
                clauses.push(Clause::Where(predicate));
            }
            clauses.push(Clause::Return(
                projection.unwrap_or_else(show_wildcard_projection),
            ));
            if !order_by.is_empty() {
                clauses.push(Clause::OrderBy(order_by));
            }
            clauses.extend(skip.map(Clause::Skip));
            clauses.extend(limit.map(Clause::Limit));
            AdminCommand::Show(Box::new(crate::cypher::ast::ShowCommand {
                source: convert_show_source(kind),
                filter,
                projection: build_query_from_clauses(clauses, options.clone())?,
            }))
        }
        cypher_rs_zk::AdminCommand::ShowDatabases => AdminCommand::ShowDatabases,
        cypher_rs_zk::AdminCommand::ShowIndexes => AdminCommand::ShowIndexes,
        cypher_rs_zk::AdminCommand::ShowConstraints => AdminCommand::ShowConstraints,
        cypher_rs_zk::AdminCommand::ShowProcedures => AdminCommand::ShowProcedures,
        cypher_rs_zk::AdminCommand::ShowFunctions => AdminCommand::ShowFunctions,
        cypher_rs_zk::AdminCommand::ShowSupportedPrivileges => {
            AdminCommand::ShowSupportedPrivileges
        }
        cypher_rs_zk::AdminCommand::ShowServers => AdminCommand::ShowServers,
        cypher_rs_zk::AdminCommand::ShowCurrentUser => AdminCommand::ShowCurrentUser,
        cypher_rs_zk::AdminCommand::ShowTransactions => AdminCommand::ShowTransactions,
        cypher_rs_zk::AdminCommand::ShowAliases => AdminCommand::ShowAliases,
        cypher_rs_zk::AdminCommand::ShowUsers => AdminCommand::ShowUsers,
        cypher_rs_zk::AdminCommand::ShowUsersWithAuth => AdminCommand::ShowUsersWithAuth,
        cypher_rs_zk::AdminCommand::ShowRoles => AdminCommand::ShowRoles,
        cypher_rs_zk::AdminCommand::ShowSettings => AdminCommand::ShowSettings,
        cypher_rs_zk::AdminCommand::ShowPrivileges => AdminCommand::ShowPrivileges,
        _ => AdminCommand::Unsupported(
            "administration command requires an embedded backend capability".to_owned(),
        ),
    })
}

fn show_wildcard_projection() -> ReturnClause {
    ReturnClause {
        distinct: false,
        include_existing: true,
        items: Vec::new(),
    }
}

fn convert_show_source(kind: cypher_rs_zk::ast::AdminCommandKind) -> AdminCommand {
    use cypher_rs_zk::ast::AdminCommandKind as Kind;

    match kind {
        Kind::Databases => AdminCommand::ShowDatabases,
        Kind::Transactions => AdminCommand::ShowTransactions,
        Kind::Indexes => AdminCommand::ShowIndexes,
        Kind::Constraints => AdminCommand::ShowConstraints,
        Kind::Users => AdminCommand::ShowUsers,
        Kind::UsersWithAuth => AdminCommand::ShowUsersWithAuth,
        Kind::CurrentUser => AdminCommand::ShowCurrentUser,
        Kind::Roles => AdminCommand::ShowRoles,
        Kind::Aliases => AdminCommand::ShowAliases,
        Kind::Settings => AdminCommand::ShowSettings,
        Kind::Privileges => AdminCommand::ShowPrivileges,
        Kind::SupportedPrivileges => AdminCommand::ShowSupportedPrivileges,
        Kind::Procedures => AdminCommand::ShowProcedures,
        Kind::Functions => AdminCommand::ShowFunctions,
        Kind::Servers => AdminCommand::ShowServers,
    }
}

fn convert_show_filter(
    database: Option<cypher_rs_zk::ast::ShowDatabaseTarget>,
    index_type: Option<cypher_rs_zk::ast::ShowIndexType>,
    constraint_filter: Option<cypher_rs_zk::ast::ShowConstraintFilter>,
    function_category: Option<cypher_rs_zk::ast::ShowFunctionCategory>,
) -> Option<crate::cypher::ast::ShowFilter> {
    use crate::cypher::ast::ShowFilter;
    use crate::storage_interface::SchemaEntityType;
    use cypher_rs_zk::ast::{
        ConstraintEntity, ShowConstraintFilter, ShowConstraintType, ShowDatabaseTarget,
        ShowFunctionCategory, ShowIndexType,
    };

    if let Some(database) = database {
        return match database {
            ShowDatabaseTarget::Name(parts) => Some(ShowFilter::Database(Expression::Literal(
                Value::String(parts.join(".")),
            ))),
            ShowDatabaseTarget::Parameter(parameter) => {
                Some(ShowFilter::Database(Expression::Parameter(parameter)))
            }
            ShowDatabaseTarget::Default | ShowDatabaseTarget::Home => None,
        };
    }
    if let Some(index_type) = index_type {
        return Some(ShowFilter::IndexType(match index_type {
            ShowIndexType::All => return None,
            ShowIndexType::Range => "RANGE",
            ShowIndexType::Lookup => "LOOKUP",
            ShowIndexType::Fulltext => "FULLTEXT",
            ShowIndexType::Text => "TEXT",
            ShowIndexType::Point => "POINT",
            ShowIndexType::Vector => "VECTOR",
        }));
    }
    if let Some(ShowConstraintFilter::ByType {
        constraint_type,
        entity,
    }) = constraint_filter
    {
        return Some(ShowFilter::ConstraintType {
            kind: match constraint_type {
                ShowConstraintType::Uniqueness => "UNIQUE",
                ShowConstraintType::Key => "UNIQUE_EXISTS",
                ShowConstraintType::PropertyExistence => "EXISTS",
                ShowConstraintType::PropertyType => "PROPERTY_TYPE",
            },
            entity: entity.map(|entity| match entity {
                ConstraintEntity::Node => SchemaEntityType::Node,
                ConstraintEntity::Relationship => SchemaEntityType::Relationship,
            }),
        });
    }
    if function_category == Some(ShowFunctionCategory::UserDefined) {
        return Some(ShowFilter::UserDefinedFunctions);
    }
    None
}

fn convert_start_point(point: cypher_rs_zk::StartPoint) -> StartClause {
    let lookup = match point.lookup {
        cypher_rs_zk::StartLookup::All => StartLookup::All,
        cypher_rs_zk::StartLookup::Ids(ids) => StartLookup::Ids(ids),
        _ => StartLookup::Unsupported(
            "START lookup requires a supported embedded record lookup".to_owned(),
        ),
    };
    StartClause {
        variable: point.variable,
        entity: match point.entity {
            cypher_rs_zk::StartEntity::Node => StartEntity::Node,
            cypher_rs_zk::StartEntity::Relationship => StartEntity::Relationship,
        },
        lookup,
    }
}

fn build_foreach_statement(
    matches: Vec<MatchClause>,
    foreach: cypher_rs_zk::ForeachClause,
    trailing: Vec<Clause>,
) -> Result<Statement> {
    let mut items = Vec::new();
    for clause in foreach.clauses {
        match clause {
            Clause::Set(set) => items.extend(
                set.items
                    .into_iter()
                    .map(convert_set_item)
                    .collect::<Result<Vec<_>>>()?,
            ),
            _ => {
                return Err(Error::UnsupportedWriteQuery(
                    "FOREACH currently supports SET items".to_string(),
                ))
            }
        }
    }
    Ok(Statement::Foreach(ForeachStatement {
        matches,
        variable: foreach.variable,
        expression: convert_expression(foreach.expression)?,
        items,
        returns: convert_write_return(trailing)?,
    }))
}

fn build_create_statement(
    matches: Vec<MatchClause>,
    create: CypherCreateClause,
    trailing: Vec<Clause>,
) -> Result<Statement> {
    let returns = convert_write_return(trailing)?;
    let mut patterns = create.patterns;
    if patterns.len() != 1 {
        return Err(Error::UnsupportedWriteQuery(
            "CREATE currently supports one pattern".to_string(),
        ));
    }
    let pattern = convert_pattern(patterns.remove(0))?;

    if pattern.chains.is_empty() {
        if !matches.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "CREATE node after MATCH".to_string(),
            ));
        }
        return Ok(Statement::Create(CreateStatement {
            node: pattern.start,
            returns,
        }));
    }
    if matches.is_empty() {
        return Err(Error::UnsupportedWriteQuery(
            "relationship CREATE without MATCH".to_string(),
        ));
    }
    Ok(Statement::CreateRelationship(CreateRelationshipStatement {
        matches,
        pattern,
        returns,
    }))
}

fn build_merge_statement(
    matches: Vec<MatchClause>,
    merge_clause: CypherMergeClause,
    trailing: Vec<Clause>,
    allow_relationship_without_match: bool,
) -> Result<Statement> {
    let returns = convert_write_return(trailing)?;
    let pattern = convert_pattern(merge_clause.pattern)?;
    let actions = merge_clause
        .actions
        .into_iter()
        .map(convert_merge_action)
        .collect::<Result<Vec<_>>>()?;

    if pattern.chains.is_empty() {
        if !matches.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "MERGE node after MATCH".to_string(),
            ));
        }
        return Ok(Statement::Merge(MergeStatement::Node {
            node: pattern.start,
            actions,
            returns,
        }));
    }
    if matches.is_empty() && !allow_relationship_without_match {
        return Err(Error::UnsupportedWriteQuery(
            "relationship MERGE without MATCH".to_string(),
        ));
    }
    Ok(Statement::Merge(MergeStatement::Relationship {
        matches,
        pattern,
        actions,
        returns,
    }))
}

fn build_set_statement(
    matches: Vec<MatchClause>,
    set: CypherSetClause,
    trailing: Vec<Clause>,
) -> Result<Statement> {
    if matches.is_empty() {
        return Err(Error::UnsupportedWriteQuery(
            "SET without MATCH".to_string(),
        ));
    }
    Ok(Statement::Set(SetStatement {
        matches,
        items: set
            .items
            .into_iter()
            .map(convert_set_item)
            .collect::<Result<Vec<_>>>()?,
        returns: convert_write_return(trailing)?,
    }))
}

fn build_delete_statement(
    matches: Vec<MatchClause>,
    delete: CypherDeleteClause,
    trailing: Vec<Clause>,
) -> Result<Statement> {
    if matches.is_empty() {
        return Err(Error::UnsupportedWriteQuery(
            "DELETE without MATCH".to_string(),
        ));
    }
    if !trailing.is_empty() {
        return Err(Error::UnsupportedWriteQuery(
            "clauses after DELETE".to_string(),
        ));
    }
    let variables = delete
        .expressions
        .into_iter()
        .map(|expression| match expression {
            Expr::Variable(variable) => Ok(variable),
            _ => Err(Error::UnsupportedWriteQuery(
                "DELETE currently supports variables".to_string(),
            )),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Statement::Delete(DeleteStatement {
        matches,
        variables,
        detach: delete.detach,
    }))
}

fn convert_write_prefix(clauses: Vec<Clause>) -> Result<Vec<MatchClause>> {
    let mut matches = Vec::<MatchClause>::new();
    for clause in clauses {
        match clause {
            Clause::Match(clause) => matches.push(convert_match(clause)?),
            Clause::Where(expression) => {
                let clause = matches.last_mut().ok_or_else(|| {
                    Error::Parse("WHERE must immediately follow MATCH".to_string())
                })?;
                if clause.predicate.is_some() {
                    return Err(Error::Parse(
                        "MATCH contains multiple WHERE clauses".to_string(),
                    ));
                }
                clause.predicate = Some(convert_predicate(expression)?);
            }
            _ => {
                return Err(Error::UnsupportedWriteQuery(
                    "write clauses currently support a MATCH prefix".to_string(),
                ));
            }
        }
    }
    Ok(matches)
}

fn convert_write_return(clauses: Vec<Clause>) -> Result<ReturnProjection> {
    let mut clauses = clauses.into_iter();
    match (clauses.next(), clauses.next()) {
        (None, None) => Ok(ReturnProjection::Items(Vec::new())),
        (Some(Clause::Return(clause)), None) => convert_projection(clause),
        _ => Err(Error::UnsupportedWriteQuery(
            "write clause may only be followed by RETURN".to_string(),
        )),
    }
}

fn convert_merge_action(action: CypherMergeAction) -> Result<MergeAction> {
    Ok(MergeAction {
        branch: match action.kind {
            CypherMergeActionKind::OnCreate => MergeBranch::OnCreate,
            CypherMergeActionKind::OnMatch => MergeBranch::OnMatch,
        },
        items: action
            .items
            .into_iter()
            .map(convert_set_item)
            .collect::<Result<Vec<_>>>()?,
    })
}

fn property_path(expression: Expr) -> Option<(String, Vec<String>)> {
    let Expr::Property { base, key } = expression else {
        return None;
    };
    match *base {
        Expr::Variable(variable) => Some((variable, vec![key])),
        base => {
            let (variable, mut path) = property_path(base)?;
            path.push(key);
            Some((variable, path))
        }
    }
}

fn convert_set_item(item: CypherSetItem) -> Result<SetItem> {
    match item {
        CypherSetItem::Property { property, value } => {
            let Some((variable, mut path)) = property_path(property.clone()) else {
                return Err(Error::Parse("SET property target is invalid".to_string()));
            };
            let expression = convert_expression(value)?;
            if path.len() == 1 {
                Ok(SetItem::Property {
                    variable,
                    key: path.remove(0),
                    expression,
                })
            } else {
                Ok(SetItem::NestedProperty {
                    variable,
                    path,
                    expression,
                })
            }
        }
        CypherSetItem::AllProperties { variable, value } => Ok(SetItem::PropertiesReplace {
            variable,
            expression: convert_expression(value)?,
        }),
        CypherSetItem::MergeProperties { variable, value } => Ok(SetItem::PropertiesMerge {
            variable,
            expression: convert_expression(value)?,
        }),
        CypherSetItem::Labels { variable, labels } => Ok(SetItem::Label { variable, labels }),
    }
}

fn convert_remove_item(item: cypher_rs_zk::ast::RemoveItem) -> Result<RemoveItem> {
    match item {
        cypher_rs_zk::ast::RemoveItem::Property(expression) => {
            let Some((variable, mut path)) = property_path(expression) else {
                return Err(Error::Parse("REMOVE property target is invalid".to_owned()));
            };
            if path.len() == 1 {
                Ok(RemoveItem::Property {
                    variable,
                    key: path.remove(0),
                })
            } else {
                Ok(RemoveItem::NestedProperty { variable, path })
            }
        }
        cypher_rs_zk::ast::RemoveItem::Labels { variable, labels } => {
            Ok(RemoveItem::Label { variable, labels })
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Scope {
    #[default]
    Initial,
    AfterWith,
    AfterSecondWith,
    Returned,
}

#[derive(Clone, Copy)]
enum MatchTarget {
    Initial,
    PostUnwind,
    PostProcedure,
    PostWith,
    PostWithProcedure,
    PostSecondWith,
    PostSecondWithProcedure,
}

#[derive(Clone, Copy)]
enum PredicateTarget {
    Match(MatchTarget, usize),
    With(Scope),
}

#[derive(Default)]
struct QueryBuilder {
    options: QueryOptions,
    allow_missing_return: bool,
    allow_row_updates: bool,
    update: Option<RowUpdate>,
    scope: Scope,
    initial_matches: Vec<MatchClause>,
    unwinds: Vec<UnwindClause>,
    load_csv: Vec<LoadCsvClause>,
    start: Vec<StartClause>,
    post_unwind_matches: Vec<MatchClause>,
    procedure_calls: Vec<ProcedureCall>,
    post_procedure_unwinds: Vec<UnwindClause>,
    post_procedure_matches: Vec<MatchClause>,
    saw_procedure_call: bool,
    post_with_unwinds: Vec<UnwindClause>,
    post_with_matches: Vec<MatchClause>,
    post_with_procedure_calls: Vec<ProcedureCall>,
    post_with_procedure_unwinds: Vec<UnwindClause>,
    post_with_procedure_matches: Vec<MatchClause>,
    post_second_with_unwinds: Vec<UnwindClause>,
    post_second_with_matches: Vec<MatchClause>,
    post_second_with_procedure_calls: Vec<ProcedureCall>,
    post_second_with_procedure_unwinds: Vec<UnwindClause>,
    post_second_with_procedure_matches: Vec<MatchClause>,
    calls: Vec<CallSubquery>,
    post_with_with_calls: Vec<CallSubquery>,
    with: Option<WithProjection>,
    with_predicate: Option<Predicate>,
    with_order_by: Vec<OrderItem>,
    with_skip: Option<RowCount>,
    with_limit: Option<RowCount>,
    second_with: Option<WithProjection>,
    second_with_predicate: Option<Predicate>,
    second_with_order_by: Vec<OrderItem>,
    second_with_skip: Option<RowCount>,
    second_with_limit: Option<RowCount>,
    returns: Option<ReturnProjection>,
    distinct: bool,
    order_by: Vec<OrderItem>,
    skip: Option<RowCount>,
    limit: Option<RowCount>,
    predicate_target: Option<PredicateTarget>,
    graph_selection: Option<Expression>,
    finish: bool,
    next: bool,
    when: bool,
    when_branches: Vec<WhenBranch>,
    transaction_subqueries: Vec<TransactionSubquery>,
    schema_commands: Vec<SchemaCommand>,
    admin_commands: Vec<AdminCommand>,
}

impl QueryBuilder {
    fn build_with_options(mut self, clauses: Vec<Clause>, options: QueryOptions) -> Result<Query> {
        self.options = options.clone();
        for clause in clauses {
            self.push(clause)?;
        }

        if self.update.is_some() && self.returns.is_none() {
            self.finish = true;
        }
        let implicit_return = self.returns.is_none();
        if implicit_return
            && !self.allow_missing_return
            && self.procedure_calls.is_empty()
            && self.post_with_procedure_calls.is_empty()
            && self.post_second_with_procedure_calls.is_empty()
            && self.calls.is_empty()
            && self.post_with_with_calls.is_empty()
            && !self.finish
            && !self.when
            && self.transaction_subqueries.is_empty()
            && self.schema_commands.is_empty()
            && self.admin_commands.is_empty()
        {
            return Err(Error::Parse(
                "RETURN clause is missing projection".to_string(),
            ));
        }
        let returns = self
            .returns
            .take()
            .unwrap_or_else(|| ReturnProjection::Items(Vec::new()));
        let has_initial_match = !self.initial_matches.is_empty();
        let first_match = self
            .initial_matches
            .first()
            .cloned()
            .unwrap_or_else(empty_match_clause);

        Ok(Query {
            options,
            graph_selection: self.graph_selection,
            finish: self.finish,
            next: self.next,
            next_segments: Vec::new(),
            union_parts: Vec::new(),
            when: self.when,
            when_branches: self.when_branches,
            update: self.update,
            transaction_subqueries: self.transaction_subqueries,
            schema_commands: self.schema_commands,
            admin_commands: self.admin_commands,
            has_initial_match,
            optional_match: first_match.optional_match,
            pattern: first_match.pattern,
            patterns: first_match.patterns,
            predicate: first_match.predicate,
            extra_matches: self.initial_matches.into_iter().skip(1).collect(),
            unwinds: self.unwinds,
            load_csv: self.load_csv,
            start: self.start,
            post_unwind_matches: self.post_unwind_matches,
            procedure_calls: self.procedure_calls,
            post_procedure_unwinds: self.post_procedure_unwinds,
            post_procedure_matches: self.post_procedure_matches,
            with: self.with,
            with_predicate: self.with_predicate,
            with_order_by: self.with_order_by,
            with_skip: self.with_skip,
            with_limit: self.with_limit,
            post_with_unwinds: self.post_with_unwinds,
            post_with_matches: self.post_with_matches,
            post_with_procedure_calls: self.post_with_procedure_calls,
            post_with_procedure_unwinds: self.post_with_procedure_unwinds,
            post_with_procedure_matches: self.post_with_procedure_matches,
            post_with_with: self.second_with,
            post_with_with_predicate: self.second_with_predicate,
            post_with_with_order_by: self.second_with_order_by,
            post_with_with_skip: self.second_with_skip,
            post_with_with_limit: self.second_with_limit,
            post_with_with_unwinds: self.post_second_with_unwinds,
            post_with_with_matches: self.post_second_with_matches,
            post_with_with_procedure_calls: self.post_second_with_procedure_calls,
            post_with_with_procedure_unwinds: self.post_second_with_procedure_unwinds,
            post_with_with_procedure_matches: self.post_second_with_procedure_matches,
            post_with_with_calls: self.post_with_with_calls,
            calls: self.calls,
            post_call_unwinds: Vec::new(),
            post_call_matches: Vec::new(),
            post_call_with: None,
            post_call_with_predicate: None,
            post_call_with_order_by: Vec::new(),
            post_call_with_skip: None,
            post_call_with_limit: None,
            post_call_with_unwinds: Vec::new(),
            post_call_with_matches: Vec::new(),
            distinct: self.distinct,
            returns,
            implicit_return,
            order_by: self.order_by,
            skip: self.skip,
            limit: self.limit,
        })
    }

    fn push(&mut self, clause: Clause) -> Result<()> {
        if self.allow_row_updates
            && self.update.is_some()
            && self.returns.is_none()
            && !self.finish
            && matches!(
                clause,
                Clause::Create(_)
                    | Clause::Insert(_)
                    | Clause::Set(_)
                    | Clause::Remove(_)
                    | Clause::Merge(_)
                    | Clause::Delete(_)
                    | Clause::Foreach(_)
                    | Clause::Replace(_)
            )
        {
            let previous = self.update.take().expect("preceding update");
            self.push(clause)?;
            let next = self.update.take().expect("following update");
            let mut updates = match previous {
                RowUpdate::Sequence(updates) => updates,
                update => vec![update],
            };
            updates.push(next);
            self.update = Some(RowUpdate::Sequence(updates));
            return Ok(());
        }
        if (self.update.is_some() || !self.transaction_subqueries.is_empty())
            && !matches!(
                clause,
                Clause::Return(_)
                    | Clause::OrderBy(_)
                    | Clause::Skip(_)
                    | Clause::Limit(_)
                    | Clause::Finish
            )
        {
            return Err(Error::UnsupportedWriteQuery(
                "a row update or transaction subquery may only be followed by RETURN or FINISH"
                    .to_owned(),
            ));
        }
        match clause {
            Clause::Match(clause) => self.push_match(clause),
            Clause::Where(expression) => self.push_where(expression),
            Clause::With(clause) => self.push_with(clause),
            Clause::Let(items) => self.push_let(items),
            Clause::Return(clause) => self.push_return(clause),
            Clause::OrderBy(items) => self.push_order_by(items),
            Clause::Skip(expression) => self.push_row_count(expression, false),
            Clause::Limit(expression) => self.push_row_count(expression, true),
            Clause::Unwind(clause) => self.push_unwind(clause),
            Clause::Create(create) if self.allow_row_updates => {
                self.push_row_create(create, RowUpdate::CreateNode, RowUpdate::CreateRelationship)
            }
            Clause::Insert(insert) if self.allow_row_updates => {
                self.push_row_create(insert, RowUpdate::InsertNode, RowUpdate::InsertRelationship)
            }
            Clause::Delete(delete) if self.allow_row_updates => self.push_row_delete(delete),
            Clause::Set(set) if self.allow_row_updates => self.push_row_set(set),
            Clause::Remove(remove) if self.allow_row_updates => self.push_row_remove(remove),
            Clause::Foreach(foreach) if self.allow_row_updates => self.push_row_foreach(foreach),
            Clause::Merge(merge) if self.allow_row_updates => self.push_row_merge(merge),
            Clause::Replace(replace) if self.allow_row_updates => self.push_row_replace(replace),
            Clause::Create(_) => Err(Error::UnsupportedWriteQuery("CREATE".to_string())),
            Clause::Insert(_) => Err(Error::UnsupportedWriteQuery("INSERT".to_string())),
            Clause::Replace(_) => Err(Error::UnsupportedWriteQuery("REPLACE".to_string())),
            Clause::Merge(_) => Err(Error::UnsupportedWriteQuery("MERGE".to_string())),
            Clause::Set(_) => Err(Error::UnsupportedWriteQuery("SET".to_string())),
            Clause::Remove(_) => Err(Error::UnsupportedWriteQuery("REMOVE".to_string())),
            Clause::Delete(_) => Err(Error::UnsupportedWriteQuery("DELETE".to_string())),
            Clause::Foreach(_) => Err(Error::UnsupportedWriteQuery("FOREACH".to_string())),
            Clause::SchemaCommand(command) => {
                self.schema_commands.push(convert_schema_command(command));
                Ok(())
            }
            Clause::AdminCommand(command) => {
                self.admin_commands
                    .push(convert_admin_command(command, &self.options)?);
                Ok(())
            }
            Clause::Start(clause) => {
                for point in clause.points {
                    self.start.push(convert_start_point(point));
                }
                Ok(())
            }
            Clause::LoadCsv(clause) => {
                self.load_csv.push(LoadCsvClause {
                    with_headers: clause.with_headers,
                    url: convert_expression(clause.url)?,
                    variable: clause.variable,
                    field_terminator: clause.field_terminator,
                });
                Ok(())
            }
            Clause::Call(clause) => self.push_procedure_call(clause),
            Clause::Subquery(clauses) => self.push_subquery(clauses, false),
            Clause::OptionalSubquery(clauses) => self.push_subquery(clauses, true),
            Clause::SubqueryScope(_) => {
                Err(Error::UnsupportedQueryFeature("subquery scope".to_string()))
            }
            Clause::SubqueryInTransactions {
                clauses,
                concurrent,
                batch_size,
                batch_size_parameter,
                concurrency,
                concurrency_parameter,
                on_error,
                status_variable,
                disjoint,
                ..
            } => {
                let (imports, nested_clauses) = match clauses.split_first() {
                    Some((Clause::SubqueryScope(scope), body)) => {
                        let imports = match scope {
                            cypher_rs_zk::SubqueryImports::All => None,
                            cypher_rs_zk::SubqueryImports::Named(names) => Some(names.clone()),
                        };
                        (imports, body)
                    }
                    Some((Clause::With(projection), _)) => {
                        let imports = projection
                            .items
                            .iter()
                            .filter_map(|item| match (&item.expr, &item.alias) {
                                (Expr::Variable(name), None) => Some(name.clone()),
                                _ => None,
                            })
                            .collect();
                        (Some(imports), clauses.as_slice())
                    }
                    _ => (Some(Vec::new()), clauses.as_slice()),
                };
                let nested = build_query_from_clauses_with_options(
                    nested_clauses.to_vec(),
                    self.options.clone(),
                    false,
                    true,
                )?;
                let disjoint = match disjoint {
                    Some(cypher_rs_zk::ast::TransactionDisjoint::Expressions(expressions)) => {
                        Some(TransactionDisjoint::Expressions(
                            expressions
                                .into_iter()
                                .map(convert_expression)
                                .collect::<Result<Vec<_>>>()?,
                        ))
                    }
                    Some(cypher_rs_zk::ast::TransactionDisjoint::Auto) => {
                        Some(TransactionDisjoint::Auto)
                    }
                    Some(cypher_rs_zk::ast::TransactionDisjoint::None) => {
                        Some(TransactionDisjoint::None)
                    }
                    None => None,
                };
                self.transaction_subqueries.push(TransactionSubquery {
                    query: Box::new(nested),
                    imports,
                    concurrent,
                    batch_size,
                    batch_size_parameter,
                    concurrency,
                    concurrency_parameter,
                    on_error: on_error.map(convert_transaction_error_mode).transpose()?,
                    status_variable,
                    disjoint,
                });
                Ok(())
            }
            Clause::Use(expression) => self.push_use(expression),
            Clause::When(when) => self.push_when(when),
            Clause::Finish => self.push_finish(),
            Clause::QueryBlock(clauses) => {
                self.push_subquery(clauses, false)?;
                if self.returns.is_none() {
                    self.returns = Some(ReturnProjection::Star);
                }
                Ok(())
            }
            Clause::Next => self.push_next(),
            Clause::Union(_) => Err(Error::UnsupportedQueryFeature("UNION".to_string())),
        }
    }

    fn push_match(&mut self, clause: CypherMatchClause) -> Result<()> {
        if self.scope == Scope::Returned {
            return Err(Error::Parse("MATCH cannot appear after RETURN".to_string()));
        }
        let clause = convert_match(clause)?;
        let (target, matches) = match (self.scope, self.saw_procedure_call) {
            (Scope::Initial, true) => {
                (MatchTarget::PostProcedure, &mut self.post_procedure_matches)
            }
            (Scope::AfterWith, true) => (
                MatchTarget::PostWithProcedure,
                &mut self.post_with_procedure_matches,
            ),
            (Scope::AfterSecondWith, true) => (
                MatchTarget::PostSecondWithProcedure,
                &mut self.post_second_with_procedure_matches,
            ),
            (Scope::Initial, false) if self.unwinds.is_empty() => {
                (MatchTarget::Initial, &mut self.initial_matches)
            }
            (Scope::Initial, false) => (MatchTarget::PostUnwind, &mut self.post_unwind_matches),
            (Scope::AfterWith, false) => (MatchTarget::PostWith, &mut self.post_with_matches),
            (Scope::AfterSecondWith, false) => (
                MatchTarget::PostSecondWith,
                &mut self.post_second_with_matches,
            ),
            (Scope::Returned, _) => unreachable!(),
        };
        matches.push(clause);
        self.predicate_target = Some(PredicateTarget::Match(target, matches.len() - 1));
        Ok(())
    }

    fn push_unwind(&mut self, clause: CypherUnwindClause) -> Result<()> {
        let unwind = UnwindClause {
            expression: convert_expression(clause.expr)?,
            variable: clause.alias,
        };
        match (self.scope, self.saw_procedure_call) {
            (Scope::Initial, true) if !self.post_procedure_matches.is_empty() => {
                return Err(Error::UnsupportedQueryFeature(
                    "UNWIND after a post-procedure MATCH".to_string(),
                ));
            }
            (Scope::Initial, true) => self.post_procedure_unwinds.push(unwind),
            (Scope::AfterWith, true) if !self.post_with_procedure_matches.is_empty() => {
                return Err(Error::UnsupportedQueryFeature(
                    "UNWIND after a post-procedure MATCH in a WITH scope".to_string(),
                ));
            }
            (Scope::AfterWith, true) => self.post_with_procedure_unwinds.push(unwind),
            (Scope::AfterSecondWith, true)
                if !self.post_second_with_procedure_matches.is_empty() =>
            {
                return Err(Error::UnsupportedQueryFeature(
                    "UNWIND after a post-procedure MATCH in a second WITH scope".to_string(),
                ));
            }
            (Scope::AfterSecondWith, true) => self.post_second_with_procedure_unwinds.push(unwind),
            (Scope::Initial, false) if !self.post_unwind_matches.is_empty() => {
                return Err(Error::UnsupportedQueryFeature(
                    "UNWIND after a post-UNWIND MATCH".to_string(),
                ));
            }
            (Scope::Initial, false) => self.unwinds.push(unwind),
            (Scope::AfterWith, false) if !self.post_with_matches.is_empty() => {
                return Err(Error::UnsupportedQueryFeature(
                    "UNWIND after MATCH in a WITH scope".to_string(),
                ));
            }
            (Scope::AfterWith, false) => self.post_with_unwinds.push(unwind),
            (Scope::AfterSecondWith, false) if !self.post_second_with_matches.is_empty() => {
                return Err(Error::UnsupportedQueryFeature(
                    "UNWIND after MATCH in a second WITH scope".to_string(),
                ));
            }
            (Scope::AfterSecondWith, false) => self.post_second_with_unwinds.push(unwind),
            (Scope::Returned, _) => {
                return Err(Error::Parse(
                    "UNWIND cannot appear after RETURN".to_string(),
                ));
            }
        }
        self.predicate_target = None;
        Ok(())
    }

    fn push_procedure_call(&mut self, clause: CypherCallClause) -> Result<()> {
        if self.returns.is_some() {
            return Err(Error::Parse(
                "procedure CALL cannot appear after RETURN".to_string(),
            ));
        }
        let has_post_procedure_clause = match self.scope {
            Scope::Initial => {
                !self.post_procedure_unwinds.is_empty() || !self.post_procedure_matches.is_empty()
            }
            Scope::AfterWith => {
                !self.post_with_procedure_unwinds.is_empty()
                    || !self.post_with_procedure_matches.is_empty()
            }
            Scope::AfterSecondWith => {
                !self.post_second_with_procedure_unwinds.is_empty()
                    || !self.post_second_with_procedure_matches.is_empty()
            }
            Scope::Returned => false,
        };
        if has_post_procedure_clause {
            return Err(Error::UnsupportedQueryFeature(
                "procedure CALL after a post-procedure MATCH or UNWIND".to_string(),
            ));
        }
        let call = ProcedureCall {
            name: clause.name,
            arguments: clause
                .arguments
                .into_iter()
                .map(convert_expression)
                .collect::<Result<Vec<_>>>()?,
            yields: clause
                .yields
                .into_iter()
                .map(|item| ProcedureYield {
                    field: item.field,
                    alias: item.alias,
                })
                .collect(),
            predicate: clause.predicate.map(convert_predicate).transpose()?,
        };
        match self.scope {
            Scope::Initial => self.procedure_calls.push(call),
            Scope::AfterWith => self.post_with_procedure_calls.push(call),
            Scope::AfterSecondWith => self.post_second_with_procedure_calls.push(call),
            Scope::Returned => unreachable!(),
        }
        self.saw_procedure_call = true;
        self.predicate_target = None;
        Ok(())
    }

    fn push_where(&mut self, expression: Expr) -> Result<()> {
        let predicate = convert_predicate(expression)?;
        match self.predicate_target.take() {
            Some(PredicateTarget::Match(target, index)) => {
                let matches = match target {
                    MatchTarget::Initial => &mut self.initial_matches,
                    MatchTarget::PostUnwind => &mut self.post_unwind_matches,
                    MatchTarget::PostProcedure => &mut self.post_procedure_matches,
                    MatchTarget::PostWith => &mut self.post_with_matches,
                    MatchTarget::PostWithProcedure => &mut self.post_with_procedure_matches,
                    MatchTarget::PostSecondWith => &mut self.post_second_with_matches,
                    MatchTarget::PostSecondWithProcedure => {
                        &mut self.post_second_with_procedure_matches
                    }
                };
                matches[index].predicate = Some(predicate);
            }
            Some(PredicateTarget::With(Scope::AfterWith)) => {
                self.with_predicate = Some(predicate);
            }
            Some(PredicateTarget::With(Scope::AfterSecondWith)) => {
                self.second_with_predicate = Some(predicate);
            }
            _ => {
                return Err(Error::Parse(
                    "WHERE must immediately follow MATCH or WITH".to_string(),
                ));
            }
        }
        Ok(())
    }

    fn push_with(&mut self, clause: ReturnClause) -> Result<()> {
        let projection = WithProjection {
            distinct: clause.distinct,
            projection: convert_projection(clause)?,
            is_let: false,
        };
        match self.scope {
            Scope::Initial => {
                self.with = Some(projection);
                self.scope = Scope::AfterWith;
            }
            Scope::AfterWith => {
                self.second_with = Some(projection);
                self.scope = Scope::AfterSecondWith;
            }
            Scope::AfterSecondWith => {
                return Err(Error::UnsupportedQueryFeature(
                    "more than two WITH clauses".to_string(),
                ));
            }
            Scope::Returned => {
                return Err(Error::Parse("WITH cannot appear after RETURN".to_string()));
            }
        }
        self.saw_procedure_call = false;
        self.predicate_target = Some(PredicateTarget::With(self.scope));
        Ok(())
    }

    fn push_let(&mut self, items: Vec<cypher_rs_zk::ReturnItem>) -> Result<()> {
        let projection = WithProjection {
            distinct: false,
            projection: convert_let_projection(items)?,
            is_let: true,
        };
        match self.scope {
            Scope::Initial => {
                self.with = Some(projection);
                self.scope = Scope::AfterWith;
            }
            Scope::AfterWith => {
                self.second_with = Some(projection);
                self.scope = Scope::AfterSecondWith;
            }
            Scope::AfterSecondWith => {
                return Err(Error::UnsupportedQueryFeature(
                    "more than two LET/WITH clauses".to_string(),
                ));
            }
            Scope::Returned => {
                return Err(Error::Parse("LET cannot appear after RETURN".to_string()));
            }
        }
        self.saw_procedure_call = false;
        self.predicate_target = Some(PredicateTarget::With(self.scope));
        Ok(())
    }

    fn push_use(&mut self, expression: Expr) -> Result<()> {
        if self.scope != Scope::Initial || self.graph_selection.is_some() {
            return Err(Error::Parse(
                "USE must be the first query clause".to_string(),
            ));
        }
        self.graph_selection = Some(convert_expression(expression)?);
        Ok(())
    }

    fn push_finish(&mut self) -> Result<()> {
        if self.scope == Scope::Returned || self.finish {
            return Err(Error::Parse(
                "FINISH must terminate a query once".to_string(),
            ));
        }
        self.finish = true;
        Ok(())
    }

    fn push_next(&mut self) -> Result<()> {
        if self.scope != Scope::Returned || self.next {
            return Err(Error::Parse(
                "NEXT must follow a completed query segment".to_string(),
            ));
        }
        self.next = true;
        self.returns = None;
        self.scope = Scope::Initial;
        Ok(())
    }

    fn push_when(&mut self, when: cypher_rs_zk::WhenClause) -> Result<()> {
        if self.when || self.scope == Scope::Returned {
            return Err(Error::Parse(
                "WHEN must occur once before RETURN".to_string(),
            ));
        }
        self.when = true;
        for branch in when.branches {
            self.when_branches.push(WhenBranch {
                predicate: convert_expression(branch.predicate)?,
                query: Box::new(build_query_from_clauses_with_options(
                    branch.clauses,
                    self.options.clone(),
                    false,
                    true,
                )?),
            });
        }
        if let Some(else_branch) = when.else_branch {
            self.when_branches.push(WhenBranch {
                predicate: Expression::Literal(Value::Boolean(true)),
                query: Box::new(build_query_from_clauses_with_options(
                    else_branch,
                    self.options.clone(),
                    false,
                    true,
                )?),
            });
        }
        Ok(())
    }

    fn push_row_replace(&mut self, replace: CypherCreateClause) -> Result<()> {
        let mut updates = Vec::new();
        for raw in replace.patterns {
            let pattern = convert_pattern(raw)?;
            if pattern.chains.is_empty()
                && pattern.variable.is_none()
                && pattern.shortest_path.is_none()
            {
                updates.push(RowUpdate::ReplaceNode(pattern.start));
            } else {
                if pattern.chains.len() != 1 || pattern.chains[0].relationship.variable.is_none() {
                    return Err(Error::UnsupportedWriteQuery(
                        "conditional REPLACE supports a node or one bound relationship".to_owned(),
                    ));
                }
                updates.push(RowUpdate::ReplaceRelationship(pattern));
            }
        }
        self.update = Some(match updates.len() {
            0 => return Err(Error::Validation("REPLACE requires a pattern".to_owned())),
            1 => updates.pop().expect("one pattern"),
            _ => RowUpdate::Sequence(updates),
        });
        Ok(())
    }

    fn push_row_create(
        &mut self,
        create: CypherCreateClause,
        node_update: fn(NodePattern) -> RowUpdate,
        relationship_update: fn(Pattern) -> RowUpdate,
    ) -> Result<()> {
        let mut updates = Vec::new();
        for raw in create.patterns {
            let pattern = convert_pattern(raw)?;
            if pattern.chains.is_empty()
                && pattern.variable.is_none()
                && pattern.shortest_path.is_none()
            {
                updates.push(node_update(pattern.start));
            } else {
                updates.push(relationship_update(pattern));
            }
        }
        self.update = Some(match updates.len() {
            0 => return Err(Error::Validation("CREATE requires a pattern".to_owned())),
            1 => updates.pop().expect("one pattern"),
            _ => RowUpdate::Sequence(updates),
        });
        Ok(())
    }

    fn push_row_delete(&mut self, delete: cypher_rs_zk::DeleteClause) -> Result<()> {
        if delete.expressions.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "conditional DELETE requires at least one variable".to_owned(),
            ));
        }
        let variables = delete
            .expressions
            .into_iter()
            .map(|expression| match expression {
                Expr::Variable(variable) => Ok(variable),
                _ => Err(Error::UnsupportedWriteQuery(
                    "conditional DELETE supports variables".to_owned(),
                )),
            })
            .collect::<Result<Vec<_>>>()?;
        self.update = Some(RowUpdate::DeleteItems {
            variables,
            detach: delete.detach,
        });
        Ok(())
    }

    fn push_row_set(&mut self, set: cypher_rs_zk::SetClause) -> Result<()> {
        if set.items.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "conditional SET requires at least one assignment".to_owned(),
            ));
        }
        let items = set
            .items
            .into_iter()
            .map(convert_set_item)
            .collect::<Result<Vec<_>>>()?;
        self.update = if items.len() == 1 {
            Some(RowUpdate::Set(
                items.into_iter().next().expect("one SET item"),
            ))
        } else {
            Some(RowUpdate::SetItems(items))
        };
        Ok(())
    }

    fn push_row_remove(&mut self, remove: cypher_rs_zk::RemoveClause) -> Result<()> {
        if remove.items.is_empty() {
            return Err(Error::UnsupportedWriteQuery(
                "conditional REMOVE requires at least one item".to_owned(),
            ));
        }
        let items = remove
            .items
            .into_iter()
            .map(convert_remove_item)
            .collect::<Result<Vec<_>>>()?;
        self.update = if items.len() == 1 {
            Some(RowUpdate::Remove(
                items.into_iter().next().expect("one REMOVE item"),
            ))
        } else {
            Some(RowUpdate::RemoveItems(items))
        };
        Ok(())
    }

    fn push_row_foreach(&mut self, foreach: cypher_rs_zk::ForeachClause) -> Result<()> {
        let mut updates = Vec::new();
        for clause in foreach.clauses {
            match clause {
                Clause::Insert(insert) => self.push_row_create(
                    insert,
                    RowUpdate::InsertNode,
                    RowUpdate::InsertRelationship,
                )?,
                Clause::Create(create) => self.push_row_create(
                    create,
                    RowUpdate::CreateNode,
                    RowUpdate::CreateRelationship,
                )?,
                Clause::Replace(replace) => self.push_row_replace(replace)?,
                Clause::Merge(merge) => self.push_row_merge(merge)?,
                Clause::Foreach(nested) => self.push_row_foreach(nested)?,
                Clause::Delete(delete) => self.push_row_delete(delete)?,
                Clause::Set(set) => self.push_row_set(set)?,
                Clause::Remove(remove) => self.push_row_remove(remove)?,
                _ => {
                    return Err(Error::UnsupportedWriteQuery(
                        "unsupported update in conditional FOREACH".to_owned(),
                    ))
                }
            }
            updates.push(self.update.take().expect("converted FOREACH update"));
        }
        if updates.is_empty() {
            return Err(Error::Validation("FOREACH requires an update".to_owned()));
        }
        self.update = Some(RowUpdate::Foreach {
            variable: foreach.variable,
            expression: convert_expression(foreach.expression)?,
            updates,
        });
        Ok(())
    }

    fn push_row_merge(&mut self, merge: cypher_rs_zk::MergeClause) -> Result<()> {
        let statement = build_merge_statement(Vec::new(), merge, Vec::new(), true)?;
        let Statement::Merge(merge) = statement else {
            return Err(Error::UnsupportedWriteQuery(
                "conditional MERGE requires a graph pattern".to_owned(),
            ));
        };
        self.update = Some(RowUpdate::Merge(merge));
        Ok(())
    }

    fn push_subquery(&mut self, clauses: Vec<Clause>, _optional: bool) -> Result<()> {
        let (imports, body) = match clauses.split_first() {
            Some((Clause::SubqueryScope(scope), body)) => (scope, body),
            _ => (&cypher_rs_zk::SubqueryImports::All, clauses.as_slice()),
        };
        let nested = build_query_from_clauses_with_options(
            body.to_vec(),
            self.options.clone(),
            false,
            true,
        )?;
        let call = query_to_call_subquery(nested, imports, _optional)?;
        match self.scope {
            Scope::Initial => self.calls.push(call),
            Scope::AfterWith => self.post_with_with_calls.push(call),
            Scope::AfterSecondWith => self.post_with_with_calls.push(call),
            Scope::Returned => {
                return Err(Error::Parse(
                    "subquery cannot appear after RETURN".to_string(),
                ))
            }
        }
        Ok(())
    }

    fn push_return(&mut self, clause: ReturnClause) -> Result<()> {
        if self.returns.is_some() {
            return Err(Error::Parse(
                "query contains multiple RETURN clauses".to_string(),
            ));
        }
        self.distinct = clause.distinct;
        let projection = convert_projection(clause)?;
        if let Some(RowUpdate::Merge(merge)) = self.update.as_mut() {
            match merge {
                MergeStatement::Node { returns, .. }
                | MergeStatement::Relationship { returns, .. } => {
                    *returns = projection.clone();
                }
            }
        }
        self.returns = Some(projection);
        self.scope = Scope::Returned;
        self.predicate_target = None;
        Ok(())
    }

    fn push_order_by(&mut self, items: Vec<cypher_rs_zk::OrderItem>) -> Result<()> {
        let items = items
            .into_iter()
            .map(|item| {
                Ok(OrderItem {
                    item: convert_return_item(item.expr, None)?,
                    direction: if item.desc {
                        OrderDirection::Descending
                    } else {
                        OrderDirection::Ascending
                    },
                })
            })
            .collect::<Result<Vec<_>>>()?;
        match self.scope {
            Scope::AfterWith => self.with_order_by = items,
            Scope::AfterSecondWith => self.second_with_order_by = items,
            Scope::Returned => self.order_by = items,
            Scope::Initial => {
                return Err(Error::Parse(
                    "ORDER BY requires a preceding WITH or RETURN".to_string(),
                ));
            }
        }
        self.predicate_target = None;
        Ok(())
    }

    fn push_row_count(&mut self, expression: Expr, is_limit: bool) -> Result<()> {
        let row_count = convert_row_count(expression)?;
        let target = match (self.scope, is_limit) {
            (Scope::AfterWith, false) => &mut self.with_skip,
            (Scope::AfterWith, true) => &mut self.with_limit,
            (Scope::AfterSecondWith, false) => &mut self.second_with_skip,
            (Scope::AfterSecondWith, true) => &mut self.second_with_limit,
            (Scope::Returned, false) => &mut self.skip,
            (Scope::Returned, true) => &mut self.limit,
            (Scope::Initial, _) => {
                return Err(Error::Parse(
                    "SKIP or LIMIT requires a preceding WITH or RETURN".to_string(),
                ));
            }
        };
        *target = Some(row_count);
        self.predicate_target = None;
        Ok(())
    }
}

fn convert_query_options(options: &[cypher_rs_zk::QueryOption]) -> Result<QueryOptions> {
    let mut converted = QueryOptions::default();
    for option in options {
        match option {
            cypher_rs_zk::QueryOption::Explain => converted.explain = true,
            cypher_rs_zk::QueryOption::Profile => converted.profile = true,
            cypher_rs_zk::QueryOption::Cypher { version, settings } => {
                converted.cypher_version = version.clone();
                converted.settings.extend(settings.iter().cloned());
            }
            cypher_rs_zk::QueryOption::UsingPeriodicCommit { limit } => {
                converted.periodic_commit =
                    Some(crate::cypher::ast::PeriodicCommit { limit: *limit });
            }
        }
    }
    Ok(converted)
}

fn query_to_call_subquery(
    query: Query,
    imports: &cypher_rs_zk::SubqueryImports,
    optional: bool,
) -> Result<CallSubquery> {
    if !query.transaction_subqueries.is_empty() {
        return Err(Error::UnsupportedQueryFeature(
            "transaction subqueries inside CALL require a transaction-stage executor".to_owned(),
        ));
    }
    let import_all = matches!(imports, cypher_rs_zk::SubqueryImports::All);
    let imports = match imports {
        cypher_rs_zk::SubqueryImports::All => Vec::new(),
        cypher_rs_zk::SubqueryImports::Named(names) => names.clone(),
    };
    Ok(CallSubquery {
        optional,
        import_all,
        imports,
        query: Box::new(query),
    })
}

fn convert_transaction_error_mode(
    mode: cypher_rs_zk::ast::TransactionErrorMode,
) -> Result<TransactionErrorMode> {
    use cypher_rs_zk::ast::{TransactionErrorMode as Mode, TransactionRetryFallback as Fallback};
    Ok(match mode {
        Mode::Fail => TransactionErrorMode::Fail,
        Mode::Continue => TransactionErrorMode::Continue,
        Mode::Break => TransactionErrorMode::Break,
        Mode::Retry { seconds, fallback } => TransactionErrorMode::Retry {
            seconds: seconds.map(convert_expression).transpose()?,
            fallback: match fallback {
                Fallback::Fail => TransactionErrorFallback::Fail,
                Fallback::Continue => TransactionErrorFallback::Continue,
                Fallback::Break => TransactionErrorFallback::Break,
            },
        },
    })
}

fn convert_match(clause: CypherMatchClause) -> Result<MatchClause> {
    let mut patterns = clause
        .patterns
        .into_iter()
        .map(convert_pattern)
        .collect::<Result<Vec<_>>>()?;
    if patterns
        .first()
        .is_some_and(|part| part.start.variable.as_deref() == Some("\0repeatable"))
    {
        if patterns.iter().any(|part| part.shortest_path.is_some()) {
            return Err(Error::UnsupportedQueryFeature(
                "REPEATABLE ELEMENTS with shortestPath requires a walk selector".to_owned(),
            ));
        }
        if patterns.iter().flat_map(|part| &part.chains).any(|chain| {
            chain.relationship.variable_length && chain.relationship.max_hops.is_none()
        }) {
            return Err(Error::UnsupportedQueryFeature(
                "REPEATABLE ELEMENTS requires a finite upper bound".to_owned(),
            ));
        }
        patterns.remove(0);
        for part in &mut patterns {
            part.repeatable = true;
        }
    }
    let pattern = patterns
        .first()
        .cloned()
        .ok_or_else(|| Error::Parse("MATCH clause has no patterns".to_string()))?;
    Ok(MatchClause {
        optional_match: clause.optional,
        pattern,
        patterns,
        predicate: None,
    })
}

fn convert_pattern(pattern: CypherPattern) -> Result<Pattern> {
    let path_variable = pattern.path_variable;
    let mut left_variable = pattern.anchor.var.clone();
    let start = convert_node(pattern.anchor)?;
    let mut chains = Vec::with_capacity(pattern.chain.len());
    for chain in pattern.chain {
        let node_variable = chain.node.var.clone();
        chains.push(PatternChain {
            left_variable,
            relationship: convert_relationship(chain.rel)?,
            node: convert_node(chain.node)?,
        });
        left_variable = node_variable;
    }
    let shortest_path = pattern.shortest.map(|mode| match mode {
        cypher_rs_zk::ShortestPathMode::Single => crate::cypher::ast::ShortestPathMode::Single,
        cypher_rs_zk::ShortestPathMode::All => crate::cypher::ast::ShortestPathMode::All,
    });
    Ok(Pattern {
        repeatable: false,
        variable: path_variable,
        shortest_path,
        start,
        chains,
    })
}

fn convert_node(node: CypherNodePattern) -> Result<NodePattern> {
    Ok(NodePattern {
        variable: node.var,
        labels: node.labels,
        properties: convert_properties(node.properties)?,
        property_map: node
            .property_map
            .map(|value| convert_expression(value).map(Box::new))
            .transpose()?,
    })
}

fn convert_relationship(relationship: CypherRelPattern) -> Result<RelationshipPattern> {
    let (variable_length, min_hops, max_hops) = match relationship.range {
        Some(range) => (
            true,
            range.start.unwrap_or(0) as usize,
            range.end.map(|value| value as usize),
        ),
        None => (false, 1, Some(1)),
    };
    Ok(RelationshipPattern {
        variable: relationship.var,
        types: relationship.types,
        direction: match relationship.direction {
            CypherDirection::Outgoing => Direction::Outgoing,
            CypherDirection::Incoming => Direction::Incoming,
            CypherDirection::Undirected => Direction::Undirected,
        },
        variable_length,
        min_hops,
        max_hops,
        properties: convert_properties(relationship.properties)?,
        property_map: relationship
            .property_map
            .map(|value| convert_expression(value).map(Box::new))
            .transpose()?,
    })
}

fn convert_properties(properties: Vec<(String, Expr)>) -> Result<Vec<PropertyPredicate>> {
    properties
        .into_iter()
        .map(|(key, expression)| {
            Ok(PropertyPredicate {
                key,
                expression: convert_expression(expression)?,
            })
        })
        .collect()
}

fn convert_projection(clause: ReturnClause) -> Result<ReturnProjection> {
    let mut items = Vec::new();
    if clause.include_existing {
        items.push(ReturnItem {
            expression: ReturnExpression::Star,
            alias: None,
        });
    }
    items.extend(
        clause
            .items
            .into_iter()
            .map(|item| convert_return_item(item.expr, item.alias))
            .collect::<Result<Vec<_>>>()?,
    );
    Ok(ReturnProjection::Items(items))
}

fn convert_let_projection(items: Vec<cypher_rs_zk::ReturnItem>) -> Result<ReturnProjection> {
    let mut projection = vec![ReturnItem {
        expression: ReturnExpression::Star,
        alias: None,
    }];
    projection.extend(
        items
            .into_iter()
            .map(|item| convert_return_item(item.expr, item.alias))
            .collect::<Result<Vec<_>>>()?,
    );
    Ok(ReturnProjection::Items(projection))
}

fn convert_return_item(expression: Expr, alias: Option<String>) -> Result<ReturnItem> {
    let expression = match expression {
        Expr::Variable(variable) => ReturnExpression::Variable(variable),
        Expr::FunctionCall {
            name,
            distinct,
            arguments: FunctionArguments::Wildcard,
        } if name.eq_ignore_ascii_case("count") => {
            if distinct {
                ReturnExpression::CountDistinctStar
            } else {
                ReturnExpression::CountStar
            }
        }
        Expr::FunctionCall {
            name,
            distinct,
            arguments: FunctionArguments::Expressions(mut arguments),
        } if matches!(
            name.to_ascii_lowercase().as_str(),
            "count" | "collect" | "sum" | "avg" | "min" | "max"
        ) && arguments.len() == 1 =>
        {
            let argument = arguments.remove(0);
            let scalar = match argument {
                Expr::Variable(variable) => match name.to_ascii_lowercase().as_str() {
                    "count" => {
                        if distinct {
                            ReturnExpression::CountDistinctVariable(variable)
                        } else {
                            ReturnExpression::CountVariable(variable)
                        }
                    }
                    "collect" => {
                        if distinct {
                            ReturnExpression::CollectDistinctVariable(variable)
                        } else {
                            ReturnExpression::CollectVariable(variable)
                        }
                    }
                    "sum" => {
                        if distinct {
                            ReturnExpression::SumDistinctExpression(Expression::Operand(
                                Operand::Variable(variable),
                            ))
                        } else {
                            ReturnExpression::SumExpression(Expression::Operand(Operand::Variable(
                                variable,
                            )))
                        }
                    }
                    "avg" => {
                        if distinct {
                            ReturnExpression::AvgDistinctExpression(Expression::Operand(
                                Operand::Variable(variable),
                            ))
                        } else {
                            ReturnExpression::AvgExpression(Expression::Operand(Operand::Variable(
                                variable,
                            )))
                        }
                    }
                    "min" => {
                        if distinct {
                            ReturnExpression::MinDistinctExpression(Expression::Operand(
                                Operand::Variable(variable),
                            ))
                        } else {
                            ReturnExpression::MinExpression(Expression::Operand(Operand::Variable(
                                variable,
                            )))
                        }
                    }
                    "max" => {
                        if distinct {
                            ReturnExpression::MaxDistinctExpression(Expression::Operand(
                                Operand::Variable(variable),
                            ))
                        } else {
                            ReturnExpression::MaxExpression(Expression::Operand(Operand::Variable(
                                variable,
                            )))
                        }
                    }
                    _ => {
                        return Err(Error::UnsupportedQueryFeature(format!(
                            "aggregate `{name}` on variable"
                        )))
                    }
                },
                Expr::Property { base, key } => {
                    let Expr::Variable(variable) = *base else {
                        return Err(Error::UnsupportedQueryFeature(format!(
                            "aggregate `{name}` target"
                        )));
                    };
                    match name.to_ascii_lowercase().as_str() {
                        "count" => {
                            if distinct {
                                ReturnExpression::CountDistinctProperty { variable, key }
                            } else {
                                ReturnExpression::CountProperty { variable, key }
                            }
                        }
                        "collect" => {
                            if distinct {
                                ReturnExpression::CollectDistinctProperty { variable, key }
                            } else {
                                ReturnExpression::CollectProperty { variable, key }
                            }
                        }
                        "sum" => {
                            if distinct {
                                ReturnExpression::SumDistinctExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            } else {
                                ReturnExpression::SumExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            }
                        }
                        "avg" => {
                            if distinct {
                                ReturnExpression::AvgDistinctExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            } else {
                                ReturnExpression::AvgExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            }
                        }
                        "min" => {
                            if distinct {
                                ReturnExpression::MinDistinctExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            } else {
                                ReturnExpression::MinExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            }
                        }
                        "max" => {
                            if distinct {
                                ReturnExpression::MaxDistinctExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            } else {
                                ReturnExpression::MaxExpression(Expression::Operand(
                                    Operand::Property { variable, key },
                                ))
                            }
                        }
                        _ => {
                            return Err(Error::UnsupportedQueryFeature(format!(
                                "aggregate `{name}` on property"
                            )))
                        }
                    }
                }
                expression => match name.to_ascii_lowercase().as_str() {
                    "count" => {
                        if distinct {
                            ReturnExpression::CountDistinctExpression(convert_expression(
                                expression,
                            )?)
                        } else {
                            ReturnExpression::CountExpression(convert_expression(expression)?)
                        }
                    }
                    "collect" => {
                        if distinct {
                            ReturnExpression::CollectDistinctExpression(convert_expression(
                                expression,
                            )?)
                        } else {
                            ReturnExpression::CollectExpression(convert_expression(expression)?)
                        }
                    }
                    "sum" => {
                        let expression = convert_expression(expression)?;
                        if distinct {
                            ReturnExpression::SumDistinctExpression(expression)
                        } else {
                            ReturnExpression::SumExpression(expression)
                        }
                    }
                    "avg" => {
                        let expression = convert_expression(expression)?;
                        if distinct {
                            ReturnExpression::AvgDistinctExpression(expression)
                        } else {
                            ReturnExpression::AvgExpression(expression)
                        }
                    }
                    "min" => {
                        let expression = convert_expression(expression)?;
                        if distinct {
                            ReturnExpression::MinDistinctExpression(expression)
                        } else {
                            ReturnExpression::MinExpression(expression)
                        }
                    }
                    "max" => {
                        let expression = convert_expression(expression)?;
                        if distinct {
                            ReturnExpression::MaxDistinctExpression(expression)
                        } else {
                            ReturnExpression::MaxExpression(expression)
                        }
                    }
                    _ => unreachable!(),
                },
            };
            scalar
        }
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } if name.eq_ignore_ascii_case("elementId")
            && matches!(arguments.as_slice(), [Expr::Variable(_)]) =>
        {
            let [Expr::Variable(variable)] = arguments.as_slice() else {
                return Err(Error::Validation(
                    "elementId() requires one node or relationship variable".to_owned(),
                ));
            };
            ReturnExpression::ElementId(variable.clone())
        }
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } if matches!(
            name.to_ascii_lowercase().as_str(),
            "date"
                | "datetime"
                | "localdatetime"
                | "time"
                | "localtime"
                | "duration"
                | "point"
                | "vector"
        ) =>
        {
            let mut values = BTreeMap::new();
            values.insert(
                "__littlegraph_type".to_owned(),
                Expression::Literal(Value::String(name.to_ascii_lowercase())),
            );
            values.insert(
                "value".to_owned(),
                Expression::List(
                    arguments
                        .into_iter()
                        .map(convert_expression)
                        .collect::<Result<Vec<_>>>()?,
                ),
            );
            ReturnExpression::Scalar(Expression::Map(values))
        }
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } if matches!(arguments.as_slice(), [Expr::Variable(_)])
            && matches!(
                name.to_ascii_lowercase().as_str(),
                "labels"
                    | "type"
                    | "properties"
                    | "keys"
                    | "id"
                    | "startnode"
                    | "endnode"
                    | "nodes"
                    | "relationships"
                    | "length"
            ) =>
        {
            let [Expr::Variable(variable)] = arguments.as_slice() else {
                return Err(Error::Validation(format!("{name}() requires one variable")));
            };
            match name.to_ascii_lowercase().as_str() {
                "labels" => ReturnExpression::Labels(variable.clone()),
                "type" => ReturnExpression::Type(variable.clone()),
                "properties" => ReturnExpression::Properties(variable.clone()),
                "keys" => ReturnExpression::Keys(variable.clone()),
                "id" => ReturnExpression::Id(variable.clone()),
                "startnode" => ReturnExpression::StartNode(variable.clone()),
                "endnode" => ReturnExpression::EndNode(variable.clone()),
                "nodes" => ReturnExpression::Nodes(variable.clone()),
                "relationships" => ReturnExpression::Relationships(variable.clone()),
                "length" => ReturnExpression::Length(variable.clone()),
                _ => unreachable!(),
            }
        }
        Expr::Property { base, key } => match *base {
            Expr::Variable(variable) => ReturnExpression::Property { variable, key },
            base => ReturnExpression::Scalar(convert_expression(Expr::Property {
                base: Box::new(base),
                key,
            })?),
        },
        expression => ReturnExpression::Scalar(convert_expression(expression)?),
    };
    Ok(ReturnItem { expression, alias })
}

fn convert_expression(expression: Expr) -> Result<Expression> {
    match expression {
        Expr::Literal(literal) => Ok(Expression::Literal(convert_literal(literal))),
        Expr::List(items) => items
            .into_iter()
            .map(convert_expression)
            .collect::<Result<Vec<_>>>()
            .map(Expression::List),
        Expr::Map(entries) => entries
            .into_iter()
            .map(|(key, value)| Ok((key, convert_expression(value)?)))
            .collect::<Result<BTreeMap<_, _>>>()
            .map(Expression::Map),
        Expr::MapProjection { base, items } => {
            let items = items
                .into_iter()
                .map(|item| match item {
                    cypher_rs_zk::MapProjectionItem::AllProperties => {
                        Ok(crate::cypher::ast::MapProjectionItem::AllProperties)
                    }
                    cypher_rs_zk::MapProjectionItem::Property(key) => {
                        Ok(crate::cypher::ast::MapProjectionItem::Property(key))
                    }
                    cypher_rs_zk::MapProjectionItem::Variable(name) => {
                        Ok(crate::cypher::ast::MapProjectionItem::Variable(name))
                    }
                    cypher_rs_zk::MapProjectionItem::Literal { key, value } => {
                        Ok(crate::cypher::ast::MapProjectionItem::Expression {
                            key,
                            expression: convert_expression(value)?,
                        })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            match *base {
                Expr::Variable(variable) => Ok(Expression::MapProjection { variable, items }),
                base => Ok(Expression::MapProjectionExpression {
                    base: Box::new(convert_expression(base)?),
                    items,
                }),
            }
        }
        Expr::Filter {
            variable,
            source,
            predicate,
        } => {
            let predicate = predicate
                .map(|value| convert_predicate(*value).map(Box::new))
                .transpose()?;
            Ok(Expression::ListComprehension {
                variable: variable.clone(),
                list: Box::new(convert_expression(*source)?),
                predicate,
                projection: Box::new(Expression::Operand(Operand::Variable(variable))),
            })
        }
        Expr::Extract {
            variable,
            source,
            projection,
        } => Ok(Expression::ListComprehension {
            variable: variable.clone(),
            list: Box::new(convert_expression(*source)?),
            predicate: None,
            projection: Box::new(
                projection
                    .map(|value| convert_expression(*value))
                    .transpose()?
                    .unwrap_or_else(|| Expression::Operand(Operand::Variable(variable))),
            ),
        }),
        Expr::LabelPredicate { expression, labels } => {
            Ok(Expression::Predicate(Box::new(Predicate::LabelPredicate {
                expression: convert_expression(*expression)?,
                labels,
            })))
        }
        Expr::PatternExpression { pattern } => Ok(Expression::PatternExpression(Box::new(
            convert_pattern(*pattern)?,
        ))),
        Expr::PatternComprehension {
            pattern,
            predicate,
            projection,
            ..
        } => {
            let predicate = predicate
                .map(|value| convert_predicate(*value))
                .transpose()?
                .map(Box::new);
            Ok(Expression::PatternComprehension {
                pattern: convert_pattern(*pattern)?,
                predicate,
                projection: Box::new(convert_expression(*projection)?),
            })
        }
        Expr::Reduce {
            accumulator,
            initial,
            variable,
            source,
            expression,
        } => {
            let expression = expression
                .map(|value| convert_expression(*value))
                .transpose()?
                .unwrap_or_else(|| Expression::Operand(Operand::Variable(accumulator.clone())));
            Ok(Expression::Reduce {
                accumulator,
                initial: Box::new(convert_expression(*initial)?),
                variable,
                list: Box::new(convert_expression(*source)?),
                expression: Box::new(expression),
            })
        }
        Expr::Subquery {
            kind: cypher_rs_zk::SubqueryExprKind::Count,
            clauses,
        } => Ok(Expression::CountSubquery(Box::new(
            build_subquery_expression_query(clauses)?,
        ))),
        Expr::Subquery {
            kind: cypher_rs_zk::SubqueryExprKind::Exists,
            clauses,
        } => Ok(Expression::Predicate(Box::new(Predicate::ExistsSubquery(
            Box::new(build_subquery_expression_query(clauses)?),
        )))),
        Expr::Variable(variable) => Ok(Expression::Operand(Operand::Variable(variable))),
        Expr::Param(parameter) => Ok(Expression::Parameter(parameter)),
        Expr::ListComprehension {
            variable,
            source,
            predicate,
            projection,
        } => {
            let predicate = predicate
                .map(|value| convert_predicate(*value).map(Box::new))
                .transpose()?;
            Ok(Expression::ListComprehension {
                variable: variable.clone(),
                list: Box::new(convert_expression(*source)?),
                predicate,
                projection: projection
                    .map(|value| convert_expression(*value))
                    .transpose()?
                    .map(Box::new)
                    .unwrap_or_else(|| {
                        Box::new(Expression::Operand(Operand::Variable(variable.clone())))
                    }),
            })
        }
        Expr::CollectionPredicate {
            kind,
            variable,
            source,
            predicate,
        } => {
            let mode = match kind {
                cypher_rs_zk::CollectionPredicateKind::All => {
                    crate::cypher::ast::ListPredicateMode::All
                }
                cypher_rs_zk::CollectionPredicateKind::Any => {
                    crate::cypher::ast::ListPredicateMode::Any
                }
                cypher_rs_zk::CollectionPredicateKind::None => {
                    crate::cypher::ast::ListPredicateMode::None
                }
                cypher_rs_zk::CollectionPredicateKind::Single => {
                    crate::cypher::ast::ListPredicateMode::Single
                }
            };
            let predicate = predicate
                .map(|value| convert_predicate(*value))
                .transpose()?
                .unwrap_or(Predicate::Boolean(Expression::Literal(Value::Boolean(
                    true,
                ))));
            Ok(Expression::ListPredicate {
                mode,
                variable,
                list: Box::new(convert_expression(*source)?),
                predicate: Box::new(predicate),
            })
        }
        Expr::Case {
            operand,
            alternatives,
            else_expr,
        } => {
            if let Some(operand) = operand {
                let alternatives = alternatives
                    .into_iter()
                    .map(|alternative| {
                        Ok(crate::cypher::ast::SimpleCaseAlternative {
                            value: convert_expression(alternative.when)?,
                            expression: convert_expression(alternative.then)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Expression::SimpleCase {
                    operand: Box::new(convert_expression(*operand)?),
                    alternatives,
                    else_expression: Box::new(
                        else_expr
                            .map(|value| convert_expression(*value))
                            .transpose()?
                            .unwrap_or(Expression::Literal(Value::Null)),
                    ),
                })
            } else {
                let alternatives = alternatives
                    .into_iter()
                    .map(|alternative| {
                        Ok(crate::cypher::ast::CaseAlternative {
                            predicate: convert_predicate(alternative.when)?,
                            expression: convert_expression(alternative.then)?,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Expression::Case {
                    alternatives,
                    else_expression: Box::new(
                        else_expr
                            .map(|value| convert_expression(*value))
                            .transpose()?
                            .unwrap_or(Expression::Literal(Value::Null)),
                    ),
                })
            }
        }
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } if name.eq_ignore_ascii_case("elementId")
            && matches!(arguments.as_slice(), [Expr::Variable(_)]) =>
        {
            let [Expr::Variable(variable)] = arguments.as_slice() else {
                return Err(Error::Validation(
                    "elementId() requires one node or relationship variable".to_owned(),
                ));
            };
            Ok(Expression::Operand(Operand::Property {
                variable: variable.clone(),
                key: "__littlegraph_element_id".to_owned(),
            }))
        }
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } if name.eq_ignore_ascii_case("exists")
            && matches!(arguments.as_slice(), [Expr::PatternExpression { .. }]) =>
        {
            let [Expr::PatternExpression { pattern }] = arguments.as_slice() else {
                unreachable!();
            };
            Ok(Expression::Predicate(Box::new(Predicate::Pattern(
                convert_pattern((**pattern).clone())?,
            ))))
        }
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } => {
            let name_lower = name.to_ascii_lowercase();
            if matches!(
                name_lower.as_str(),
                "date"
                    | "datetime"
                    | "localdatetime"
                    | "time"
                    | "localtime"
                    | "duration"
                    | "point"
                    | "vector"
            ) {
                let mut values = BTreeMap::new();
                values.insert(
                    "__littlegraph_type".to_owned(),
                    Expression::Literal(Value::String(name_lower)),
                );
                values.insert(
                    "value".to_owned(),
                    Expression::List(
                        arguments
                            .into_iter()
                            .map(convert_expression)
                            .collect::<Result<Vec<_>>>()?,
                    ),
                );
                return Ok(Expression::Map(values));
            }
            if name_lower == "range" && (2..=3).contains(&arguments.len()) {
                let mut values = arguments.into_iter().map(convert_expression);
                let start = Box::new(values.next().expect("range start")?);
                let end = Box::new(values.next().expect("range end")?);
                let step = values.next().map(|value| value.map(Box::new)).transpose()?;
                return Ok(Expression::Range { start, end, step });
            }
            if name_lower == "substring" && (2..=3).contains(&arguments.len()) {
                let mut values = arguments.into_iter().map(convert_expression);
                let value = Box::new(values.next().expect("substring value")?);
                let start = Box::new(values.next().expect("substring start")?);
                let length = values.next().map(|value| value.map(Box::new)).transpose()?;
                return Ok(Expression::Substring {
                    value,
                    start,
                    length,
                });
            }
            if name_lower == "replace" && arguments.len() == 3 {
                let mut values = arguments.into_iter().map(convert_expression);
                return Ok(Expression::Replace {
                    value: Box::new(values.next().expect("replace value")?),
                    search: Box::new(values.next().expect("replace search")?),
                    replacement: Box::new(values.next().expect("replace replacement")?),
                });
            }
            if matches!(name_lower.as_str(), "left" | "right") && arguments.len() == 2 {
                return Ok(Expression::StringSlice {
                    mode: if name_lower == "left" {
                        crate::cypher::ast::StringSliceMode::Left
                    } else {
                        crate::cypher::ast::StringSliceMode::Right
                    },
                    value: Box::new(convert_expression(arguments[0].clone())?),
                    length: Box::new(convert_expression(arguments[1].clone())?),
                });
            }
            if name_lower == "split" && arguments.len() == 2 {
                let mut values = arguments.into_iter().map(convert_expression);
                return Ok(Expression::Split {
                    value: Box::new(values.next().expect("split value")?),
                    delimiter: Box::new(values.next().expect("split delimiter")?),
                });
            }
            if name_lower == "pi" && arguments.is_empty() {
                return Ok(Expression::Pi);
            }
            if name_lower == "e" && arguments.is_empty() {
                return Ok(Expression::E);
            }
            if name_lower == "coalesce" && !arguments.is_empty() {
                return Ok(Expression::Coalesce(
                    arguments
                        .into_iter()
                        .map(convert_expression)
                        .collect::<Result<Vec<_>>>()?,
                ));
            }
            if matches!(
                name_lower.as_str(),
                "radians"
                    | "degrees"
                    | "sin"
                    | "cos"
                    | "tan"
                    | "cot"
                    | "acos"
                    | "asin"
                    | "atan"
                    | "haversin"
            ) && arguments.len() == 1
            {
                let argument = Box::new(convert_expression(arguments[0].clone())?);
                return Ok(match name_lower.as_str() {
                    "radians" => Expression::AngleConversion {
                        mode: crate::cypher::ast::AngleConversionMode::Radians,
                        expression: argument,
                    },
                    "degrees" => Expression::AngleConversion {
                        mode: crate::cypher::ast::AngleConversionMode::Degrees,
                        expression: argument,
                    },
                    "sin" => Expression::Trigonometric {
                        mode: crate::cypher::ast::TrigonometricMode::Sin,
                        expression: argument,
                    },
                    "cos" => Expression::Trigonometric {
                        mode: crate::cypher::ast::TrigonometricMode::Cos,
                        expression: argument,
                    },
                    "tan" => Expression::Trigonometric {
                        mode: crate::cypher::ast::TrigonometricMode::Tan,
                        expression: argument,
                    },
                    "cot" => Expression::Trigonometric {
                        mode: crate::cypher::ast::TrigonometricMode::Cot,
                        expression: argument,
                    },
                    "acos" => Expression::InverseTrigonometric {
                        mode: crate::cypher::ast::InverseTrigonometricMode::Acos,
                        expression: argument,
                    },
                    "asin" => Expression::InverseTrigonometric {
                        mode: crate::cypher::ast::InverseTrigonometricMode::Asin,
                        expression: argument,
                    },
                    "atan" => Expression::InverseTrigonometric {
                        mode: crate::cypher::ast::InverseTrigonometricMode::Atan,
                        expression: argument,
                    },
                    "haversin" => Expression::Haversin(argument),
                    _ => unreachable!(),
                });
            }
            if name_lower == "atan2" && arguments.len() == 2 {
                return Ok(Expression::Atan2 {
                    y: Box::new(convert_expression(arguments[0].clone())?),
                    x: Box::new(convert_expression(arguments[1].clone())?),
                });
            }
            let [argument] = arguments.as_slice() else {
                return Err(Error::UnsupportedQueryFeature(format!("function `{name}`")));
            };
            let argument = Box::new(convert_expression(argument.clone())?);
            match name_lower.as_str() {
                "tolower" => Ok(Expression::ToLower(argument)),
                "toupper" => Ok(Expression::ToUpper(argument)),
                "tostring" => Ok(Expression::ToString(argument)),
                "tointeger" => Ok(Expression::ToInteger(argument)),
                "tofloat" => Ok(Expression::ToFloat(argument)),
                "toboolean" => Ok(Expression::ToBoolean(argument)),
                "tostringornull" => Ok(Expression::ToStringOrNull(argument)),
                "tointegerornull" => Ok(Expression::ToIntegerOrNull(argument)),
                "tofloatornull" => Ok(Expression::ToFloatOrNull(argument)),
                "tobooleanornull" => Ok(Expression::ToBooleanOrNull(argument)),
                "isempty" => Ok(Expression::IsEmpty(argument)),
                "char_length" | "charlength" => Ok(Expression::Size(argument)),
                "head" => Ok(Expression::Head(argument)),
                "last" => Ok(Expression::Last(argument)),
                "tail" => Ok(Expression::Tail(argument)),
                "size" => Ok(Expression::Size(argument)),
                "reverse" => Ok(Expression::Reverse(argument)),
                "type" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Type,
                    argument,
                )),
                "startnode" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::StartNode,
                    argument,
                )),
                "endnode" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::EndNode,
                    argument,
                )),
                "length" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Length,
                    argument,
                )),
                "nodes" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Nodes,
                    argument,
                )),
                "relationships" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Relationships,
                    argument,
                )),
                "labels" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Labels,
                    argument,
                )),
                "properties" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Properties,
                    argument,
                )),
                "keys" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Keys,
                    argument,
                )),
                "id" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::Id,
                    argument,
                )),
                "elementid" => Ok(Expression::GraphFunction(
                    crate::cypher::ast::GraphFunction::ElementId,
                    argument,
                )),
                "abs" => Ok(Expression::Abs(argument)),
                "sqrt" => Ok(Expression::Sqrt(argument)),
                "round" => Ok(Expression::Round(argument)),
                "sign" => Ok(Expression::Sign(argument)),
                "log" => Ok(Expression::Log(argument)),
                "log10" => Ok(Expression::Log10(argument)),
                "exp" => Ok(Expression::Exp(argument)),
                "ceil" => Ok(Expression::Rounding {
                    mode: crate::cypher::ast::RoundingMode::Ceil,
                    expression: argument,
                }),
                "floor" => Ok(Expression::Rounding {
                    mode: crate::cypher::ast::RoundingMode::Floor,
                    expression: argument,
                }),
                "trim" => Ok(Expression::Trim {
                    mode: crate::cypher::ast::TrimMode::Both,
                    expression: argument,
                }),
                "ltrim" => Ok(Expression::Trim {
                    mode: crate::cypher::ast::TrimMode::Left,
                    expression: argument,
                }),
                "rtrim" => Ok(Expression::Trim {
                    mode: crate::cypher::ast::TrimMode::Right,
                    expression: argument,
                }),
                _ => Err(Error::UnsupportedQueryFeature(format!("function `{name}`"))),
            }
        }
        Expr::Property { base, key } => match *base {
            Expr::Variable(variable) => {
                Ok(Expression::Operand(Operand::Property { variable, key }))
            }
            base => Ok(Expression::PropertyAccess(
                Box::new(convert_expression(base)?),
                key,
            )),
        },
        Expr::Subscript { base, index } => {
            let Expr::Variable(variable) = *base else {
                return Ok(Expression::ListIndex {
                    value: Box::new(convert_expression(*base)?),
                    index: Box::new(convert_expression(*index)?),
                });
            };
            Ok(Expression::Operand(Operand::DynamicProperty {
                variable,
                key: Box::new(convert_expression(*index)?),
            }))
        }
        Expr::Slice { base, start, end } => Ok(Expression::ListSlice {
            value: Box::new(convert_expression(*base)?),
            start: start
                .map(|value| convert_expression(*value))
                .transpose()?
                .map(Box::new),
            end: end
                .map(|value| convert_expression(*value))
                .transpose()?
                .map(Box::new),
        }),
        Expr::ComparisonChain {
            operators,
            arguments,
        } => {
            let mut arguments = arguments.into_iter();
            let mut left = convert_expression(arguments.next().ok_or_else(|| {
                Error::Parse("comparison chain requires at least two operands".to_string())
            })?)?;
            let mut predicate: Option<Predicate> = None;
            for (operator, argument) in operators.into_iter().zip(arguments) {
                let right = convert_expression(argument)?;
                let comparison = Predicate::Comparison {
                    left: left.clone(),
                    operator: comparison_operator(operator)?,
                    right: right.clone(),
                };
                predicate = Some(match predicate {
                    Some(previous) => Predicate::And(Box::new(previous), Box::new(comparison)),
                    None => comparison,
                });
                left = right;
            }
            Ok(Expression::Predicate(Box::new(predicate.ok_or_else(
                || Error::Parse("comparison chain requires at least one operator".to_string()),
            )?)))
        }
        Expr::Binary { op, lhs, rhs } if is_predicate_binary(op) => Ok(Expression::Predicate(
            Box::new(convert_binary_predicate(op, *lhs, *rhs)?),
        )),
        Expr::Binary { op, lhs, rhs } => {
            let lhs = Box::new(convert_expression(*lhs)?);
            let rhs = Box::new(convert_expression(*rhs)?);
            match op {
                CypherBinOp::Add => Ok(Expression::Add(lhs, rhs)),
                CypherBinOp::Sub => Ok(Expression::Subtract(lhs, rhs)),
                CypherBinOp::Mul => Ok(Expression::Multiply(lhs, rhs)),
                CypherBinOp::Div => Ok(Expression::Divide(lhs, rhs)),
                CypherBinOp::Mod => Ok(Expression::Modulo(lhs, rhs)),
                CypherBinOp::Pow => Ok(Expression::Power(lhs, rhs)),
                _ => Err(Error::Parse(format!(
                    "unexpected binary operator `{op:?}` in scalar expression"
                ))),
            }
        }
        Expr::Unary { op, operand } => match op {
            CypherUnOp::Pos => convert_expression(*operand),
            CypherUnOp::Neg => Ok(Expression::Subtract(
                Box::new(Expression::Literal(Value::Integer(0))),
                Box::new(convert_expression(*operand)?),
            )),
            CypherUnOp::Not | CypherUnOp::IsNull | CypherUnOp::IsNotNull => Ok(
                Expression::Predicate(Box::new(convert_unary_predicate(op, *operand)?)),
            ),
        },
        expression => Err(Error::UnsupportedQueryFeature(format!(
            "expression `{expression:?}`"
        ))),
    }
}

fn convert_predicate(expression: Expr) -> Result<Predicate> {
    match expression {
        Expr::FunctionCall {
            name,
            arguments: FunctionArguments::Expressions(arguments),
            ..
        } if name.eq_ignore_ascii_case("exists") && arguments.len() == 1 => {
            match arguments.into_iter().next().expect("exists argument") {
                Expr::PatternExpression { pattern } => {
                    Ok(Predicate::Pattern(convert_pattern(*pattern)?))
                }
                Expr::Variable(variable) => Ok(Predicate::Exists(Operand::Variable(variable))),
                Expr::Property { base, key } => {
                    let Expr::Variable(variable) = *base else {
                        return Err(Error::Validation(
                            "exists() requires a variable property".to_string(),
                        ));
                    };
                    Ok(Predicate::Exists(Operand::Property { variable, key }))
                }
                _ => Err(Error::Validation(
                    "exists() requires a property or pattern expression".to_string(),
                )),
            }
        }
        Expr::Subquery {
            kind: cypher_rs_zk::SubqueryExprKind::Exists,
            clauses,
        } => Ok(Predicate::ExistsSubquery(Box::new(
            build_subquery_expression_query(clauses)?,
        ))),
        Expr::Subquery {
            kind: cypher_rs_zk::SubqueryExprKind::Count,
            clauses,
        } => Ok(Predicate::Boolean(Expression::CountSubquery(Box::new(
            build_subquery_expression_query(clauses)?,
        )))),
        Expr::PatternExpression { pattern } => Ok(Predicate::Pattern(convert_pattern(*pattern)?)),
        Expr::LabelPredicate { expression, labels } => Ok(Predicate::LabelPredicate {
            expression: convert_expression(*expression)?,
            labels,
        }),
        Expr::ComparisonChain {
            operators,
            arguments,
        } => {
            let mut arguments = arguments.into_iter();
            let mut left = convert_expression(arguments.next().ok_or_else(|| {
                Error::Parse("comparison chain requires at least two operands".to_string())
            })?)?;
            let mut predicate: Option<Predicate> = None;
            for (operator, argument) in operators.into_iter().zip(arguments) {
                let right = convert_expression(argument)?;
                let comparison = Predicate::Comparison {
                    left: left.clone(),
                    operator: comparison_operator(operator)?,
                    right: right.clone(),
                };
                predicate = Some(match predicate {
                    Some(previous) => Predicate::And(Box::new(previous), Box::new(comparison)),
                    None => comparison,
                });
                left = right;
            }
            predicate.ok_or_else(|| {
                Error::Parse("comparison chain requires at least one operator".to_string())
            })
        }
        Expr::Binary { op, lhs, rhs } if is_predicate_binary(op) => {
            convert_binary_predicate(op, *lhs, *rhs)
        }
        Expr::Unary { op, operand }
            if matches!(
                op,
                CypherUnOp::Not | CypherUnOp::IsNull | CypherUnOp::IsNotNull
            ) =>
        {
            convert_unary_predicate(op, *operand)
        }
        expression => Ok(Predicate::Boolean(convert_expression(expression)?)),
    }
}

fn comparison_operator(op: CypherBinOp) -> Result<ComparisonOperator> {
    Ok(match op {
        CypherBinOp::Eq => ComparisonOperator::Equal,
        CypherBinOp::Neq => ComparisonOperator::NotEqual,
        CypherBinOp::Lt => ComparisonOperator::LessThan,
        CypherBinOp::Lte => ComparisonOperator::LessThanOrEqual,
        CypherBinOp::Gt => ComparisonOperator::GreaterThan,
        CypherBinOp::Gte => ComparisonOperator::GreaterThanOrEqual,
        _ => {
            return Err(Error::Parse(format!(
                "operator `{op:?}` cannot form a comparison chain"
            )))
        }
    })
}

fn convert_binary_predicate(op: CypherBinOp, lhs: Expr, rhs: Expr) -> Result<Predicate> {
    match op {
        CypherBinOp::And => Ok(Predicate::And(
            Box::new(convert_predicate(lhs)?),
            Box::new(convert_predicate(rhs)?),
        )),
        CypherBinOp::Or => Ok(Predicate::Or(
            Box::new(convert_predicate(lhs)?),
            Box::new(convert_predicate(rhs)?),
        )),
        CypherBinOp::Xor => Ok(Predicate::Xor(
            Box::new(convert_predicate(lhs)?),
            Box::new(convert_predicate(rhs)?),
        )),
        CypherBinOp::RegexMatch => Ok(Predicate::StringMatch {
            left: convert_expression(lhs)?,
            operator: StringOperator::Regex,
            right: convert_expression(rhs)?,
        }),
        CypherBinOp::In => Ok(Predicate::In {
            item: convert_expression(lhs)?,
            list: convert_expression(rhs)?,
        }),
        CypherBinOp::StartsWith | CypherBinOp::EndsWith | CypherBinOp::Contains => {
            let operator = match op {
                CypherBinOp::StartsWith => StringOperator::StartsWith,
                CypherBinOp::EndsWith => StringOperator::EndsWith,
                CypherBinOp::Contains => StringOperator::Contains,
                _ => unreachable!(),
            };
            Ok(Predicate::StringMatch {
                left: convert_expression(lhs)?,
                operator,
                right: convert_expression(rhs)?,
            })
        }
        CypherBinOp::Eq
        | CypherBinOp::Neq
        | CypherBinOp::Lt
        | CypherBinOp::Lte
        | CypherBinOp::Gt
        | CypherBinOp::Gte => {
            let operator = match op {
                CypherBinOp::Eq => ComparisonOperator::Equal,
                CypherBinOp::Neq => ComparisonOperator::NotEqual,
                CypherBinOp::Lt => ComparisonOperator::LessThan,
                CypherBinOp::Lte => ComparisonOperator::LessThanOrEqual,
                CypherBinOp::Gt => ComparisonOperator::GreaterThan,
                CypherBinOp::Gte => ComparisonOperator::GreaterThanOrEqual,
                _ => unreachable!(),
            };
            Ok(Predicate::Comparison {
                left: convert_expression(lhs)?,
                operator,
                right: convert_expression(rhs)?,
            })
        }
        _ => Err(Error::Parse("expected a predicate expression".to_string())),
    }
}

fn convert_unary_predicate(op: CypherUnOp, operand: Expr) -> Result<Predicate> {
    match op {
        CypherUnOp::Not => Ok(Predicate::Not(Box::new(convert_predicate(operand)?))),
        CypherUnOp::IsNull => Ok(Predicate::IsNull(convert_expression(operand)?)),
        CypherUnOp::IsNotNull => Ok(Predicate::IsNotNull(convert_expression(operand)?)),
        CypherUnOp::Pos | CypherUnOp::Neg => {
            Err(Error::Parse("expected a predicate expression".to_string()))
        }
    }
}

fn is_predicate_binary(op: CypherBinOp) -> bool {
    matches!(
        op,
        CypherBinOp::Eq
            | CypherBinOp::Neq
            | CypherBinOp::Lt
            | CypherBinOp::Lte
            | CypherBinOp::Gt
            | CypherBinOp::Gte
            | CypherBinOp::And
            | CypherBinOp::Or
            | CypherBinOp::Xor
            | CypherBinOp::RegexMatch
            | CypherBinOp::In
            | CypherBinOp::StartsWith
            | CypherBinOp::EndsWith
            | CypherBinOp::Contains
    )
}

fn convert_row_count(expression: Expr) -> Result<RowCount> {
    match expression {
        Expr::Literal(Literal::Int(value)) => Ok(RowCount::Literal(value)),
        Expr::Param(parameter) => Ok(RowCount::Parameter(parameter)),
        expression => Ok(RowCount::Expression(convert_expression(expression)?)),
    }
}

fn convert_literal(literal: Literal) -> Value {
    match literal {
        Literal::Int(value) => Value::Integer(value),
        Literal::Float(value) => Value::Float(value),
        Literal::String(value) => Value::String(value),
        Literal::Bool(value) => Value::Boolean(value),
        Literal::Null => Value::Null,
    }
}

fn empty_match_clause() -> MatchClause {
    let pattern = Pattern {
        repeatable: false,
        variable: None,
        shortest_path: None,
        start: NodePattern {
            variable: None,
            labels: Vec::new(),
            properties: Vec::new(),
            property_map: None,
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

#[cfg(test)]
mod tests {
    use super::{parse_query, parse_statement};
    use crate::cypher::ast::{
        Expression, Operand, Predicate, ReturnExpression, ReturnProjection, SchemaCommand,
        Statement,
    };

    fn return_items(query: &crate::cypher::ast::Query) -> &[crate::cypher::ast::ReturnItem] {
        match &query.returns {
            ReturnProjection::Items(items) => items,
            ReturnProjection::Star => panic!("expected explicit return items"),
        }
    }

    #[test]
    fn converts_cypher_rs_patterns_and_predicates() {
        let query = parse_query(
            "MATCH (u:User {active: true})-[:FOLLOWS]->(f) \
             WHERE u.id = $id AND f.name STARTS WITH 'A' RETURN f.name AS name",
        )
        .expect("parse query");

        assert_eq!(query.pattern.start.variable.as_deref(), Some("u"));
        assert_eq!(query.pattern.chains.len(), 1);
        assert!(matches!(query.predicate, Some(Predicate::And(_, _))));
        let ReturnExpression::Property { variable, key } = &return_items(&query)[0].expression
        else {
            panic!("expected property return")
        };
        assert_eq!((variable.as_str(), key.as_str()), ("f", "name"));
    }

    #[test]
    fn converts_arithmetic_and_collections() {
        let query = parse_query("RETURN 1 + 2 * 3 AS n, [1, $x] AS xs").expect("parse query");
        let items = return_items(&query);
        assert!(matches!(
            items[0].expression,
            ReturnExpression::Scalar(Expression::Add(_, _))
        ));
        assert!(matches!(
            items[1].expression,
            ReturnExpression::Scalar(Expression::List(_))
        ));
    }

    #[test]
    fn attaches_where_to_with_scope() {
        let query =
            parse_query("MATCH (u:User) WITH u.name AS name WHERE name = 'Alice' RETURN name")
                .expect("parse query");
        assert!(matches!(
            query.with_predicate,
            Some(Predicate::Comparison {
                left: Expression::Operand(Operand::Variable(_)),
                ..
            })
        ));
    }

    #[test]
    fn parses_cypher25_let_as_scope_preserving_projection() {
        let query =
            parse_query("CYPHER 25 LET 1 AS seed RETURN seed").expect("parse Cypher 25 LET");
        let with = query.with.expect("LET is represented as a projection");
        assert!(with.is_let);
        let ReturnProjection::Items(items) = with.projection else {
            panic!("expected LET projection items");
        };
        assert!(matches!(
            items.first().map(|item| &item.expression),
            Some(ReturnExpression::Star)
        ));
        assert!(matches!(
            items.get(1).map(|item| &item.expression),
            Some(ReturnExpression::Scalar(Expression::Literal(_)))
        ));
        assert_eq!(
            items.get(1).and_then(|item| item.alias.as_deref()),
            Some("seed")
        );
        assert_eq!(query.options.cypher_version.as_deref(), Some("25"));
    }

    #[test]
    fn parses_cypher25_subquery_into_existing_call_ir() {
        let query = parse_query("CYPHER 25 CALL () { RETURN 1 AS value } RETURN value")
            .expect("parse Cypher 25 subquery");
        assert_eq!(query.calls.len(), 1);
        assert!(query.calls[0].imports.is_empty());
        assert_eq!(
            query.calls[0].query.returns,
            ReturnProjection::Items(vec![crate::cypher::ast::ReturnItem {
                expression: ReturnExpression::Scalar(Expression::Literal(
                    crate::value::Value::Integer(1)
                )),
                alias: Some("value".to_string()),
            }])
        );
    }

    #[test]
    fn retains_schema_and_admin_boundaries_after_cypher25_upgrade() {
        let schema = parse_query(
            "CYPHER 25 CREATE VECTOR INDEX movie_embedding FOR (m:Movie) ON (m.embedding)",
        )
        .expect("schema AST");
        let schema_plan = crate::cypher::planner::plan(schema).expect("schema plan");
        assert_eq!(schema_plan.schema_commands.len(), 1);

        let admin = parse_query("CYPHER 25 SHOW DATABASES").expect("administration AST");
        assert!(crate::cypher::planner::plan(admin).is_ok());
    }

    #[test]
    fn preserves_use_graph_selection_until_planning() {
        let query = parse_query("CYPHER 25 USE 'neo4j' RETURN 1 AS value").expect("parse USE");
        assert!(query.graph_selection.is_some());
        let plan = crate::cypher::planner::plan(query).expect("plan USE");
        assert!(plan.graph_selection.is_some());
    }

    #[test]
    fn preserves_finish_until_planning() {
        let query = parse_query("CYPHER 25 MATCH (n) FINISH").expect("parse FINISH");
        assert!(query.finish);
        let plan = crate::cypher::planner::plan(query).expect("plan FINISH");
        assert!(plan.finish);
    }

    #[test]
    fn preserves_next_segment_boundary_until_planning() {
        let query =
            parse_query("CYPHER 25 RETURN 1 AS value NEXT RETURN 2 AS value").expect("parse NEXT");
        assert!(query.next);
        assert_eq!(query.next_segments.len(), 1);
        crate::cypher::planner::plan(query).expect("plan NEXT segments");
        let error = parse_query("CYPHER 25 RETURN 1 AS value NEXT NEXT RETURN value")
            .expect_err("duplicate NEXT");
        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn parses_union_branches_into_statement_union() {
        let statement =
            parse_statement("RETURN 1 AS value UNION ALL RETURN 2 AS value").expect("parse UNION");
        let Statement::Single(first) = statement else {
            panic!("expected UNION statement");
        };
        assert_eq!(first.union_parts.len(), 1);
        assert!(first.union_parts[0].all);
        assert_eq!(first.options, crate::cypher::ast::QueryOptions::default());
    }

    #[test]
    fn retains_optional_call_and_when_boundaries() {
        let query = parse_query("CYPHER 25 OPTIONAL CALL () { RETURN 1 AS value } RETURN value")
            .expect("parse OPTIONAL CALL");
        assert!(query.calls[0].optional);
        let query = parse_query("CYPHER 25 WHEN true THEN RETURN 1 AS value").expect("parse WHEN");
        assert!(query.when);
        assert!(crate::cypher::planner::plan(query).is_ok());
        let duplicate = parse_query(
            "CYPHER 25 WHEN true THEN RETURN 1 AS value WHEN false THEN RETURN 2 AS value",
        )
        .expect("multiple WHEN branches");
        assert!(crate::cypher::planner::plan(duplicate).is_ok());
    }

    #[test]
    fn retains_transaction_subquery_options() {
        let query = parse_query(concat!(
            "CYPHER 25 UNWIND [1, 2] AS value CALL (value) { RETURN value AS output } ",
            "IN TRANSACTIONS OF 1 ROW",
        ))
        .expect("parse transaction subquery");
        assert_eq!(query.transaction_subqueries.len(), 1);
        assert_eq!(query.transaction_subqueries[0].batch_size, Some(1));
        assert!(!query.transaction_subqueries[0].concurrent);
        assert!(crate::cypher::planner::plan(query).is_ok());
    }

    #[test]
    fn retains_schema_and_admin_commands_in_query_ast() {
        let schema = parse_query(
            "CYPHER 25 CREATE VECTOR INDEX movie_embedding FOR (m:Movie) ON (m.embedding)",
        )
        .expect("parse schema command");
        assert_eq!(schema.schema_commands.len(), 1);
        assert!(crate::cypher::planner::plan(schema).is_ok());

        let admin = parse_query("CYPHER 25 SHOW DATABASES").expect("parse admin command");
        assert_eq!(admin.admin_commands.len(), 1);
        assert!(crate::cypher::planner::plan(admin).is_ok());
    }

    #[test]
    fn parses_query_blocks_into_subquery_scope() {
        let query = parse_query("{ RETURN 1 AS value }").expect("query block");
        assert_eq!(query.calls.len(), 1);
        assert!(crate::cypher::planner::plan(query).is_ok());
    }

    #[test]
    fn carries_query_options_into_the_plan() {
        let query = parse_query("CYPHER 25 EXPLAIN RETURN 1 AS value").expect("parse options");
        let plan = crate::cypher::planner::plan(query).expect("plan options");
        assert_eq!(plan.options.cypher_version.as_deref(), Some("25"));
        assert!(plan.options.explain);
    }

    #[test]
    fn converts_list_comprehension_expression() {
        let query = parse_query("RETURN [x IN [1, 2] | x + 1] AS values")
            .expect("parse list comprehension");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::ListComprehension { .. })
        ));
    }

    #[test]
    fn converts_collection_predicate_expression() {
        let query = parse_query("RETURN all(x IN [1, 2] WHERE x > 0) AS valid")
            .expect("parse collection predicate");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::ListPredicate { .. })
        ));
    }

    #[test]
    fn converts_all_any_none_single_collection_predicates() {
        let query = parse_query("RETURN all(x IN [1] WHERE x > 0) AS all_ok, any(x IN [1] WHERE x > 0) AS any_ok, none(x IN [1] WHERE x < 0) AS none_ok, single(x IN [1] WHERE x = 1) AS single_ok")
            .expect("parse collection predicates");
        for item in return_items(&query) {
            assert!(matches!(
                item.expression,
                ReturnExpression::Scalar(Expression::ListPredicate { .. })
            ));
        }
    }

    #[test]
    fn converts_case_expression() {
        let query =
            parse_query("RETURN CASE WHEN true THEN 1 ELSE 0 END AS value").expect("parse CASE");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Case { .. })
        ));
    }

    #[test]
    fn converts_simple_case_expression() {
        let query = parse_query("RETURN CASE 1 WHEN 1 THEN 'one' ELSE 'other' END AS value")
            .expect("parse simple CASE");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::SimpleCase { .. })
        ));
    }

    #[test]
    fn converts_map_projection_expression() {
        let query = parse_query("MATCH (n) RETURN n { .name, score: 1 } AS value")
            .expect("parse map projection");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::MapProjection { .. })
        ));
    }

    #[test]
    fn converts_map_projection_wildcard() {
        let query = parse_query("MATCH (n) RETURN n { .* } AS value")
            .expect("parse map projection wildcard");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::MapProjection { .. })
        ));
    }

    #[test]
    fn converts_pattern_comprehension_expression() {
        let query = parse_query("MATCH (n) RETURN [(n)-->(m) | m] AS values")
            .expect("parse pattern comprehension");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::PatternComprehension { .. })
        ));
    }

    #[test]
    fn converts_pattern_comprehension_with_predicate() {
        let query = parse_query("MATCH (n) RETURN [(n)-->(m) WHERE m.id > 0 | m] AS values")
            .expect("parse filtered pattern comprehension");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::PatternComprehension {
                predicate: Some(_),
                ..
            })
        ));
    }

    #[test]
    fn converts_reduce_expression() {
        let query = parse_query("RETURN reduce(total = 0, x IN [1, 2] | total + x) AS total")
            .expect("parse REDUCE");
        let ReturnExpression::Scalar(Expression::Reduce {
            accumulator,
            variable,
            ..
        }) = &return_items(&query)[0].expression
        else {
            panic!("expected REDUCE expression");
        };
        assert_eq!(accumulator, "total");
        assert_eq!(variable, "x");
    }

    #[test]
    fn converts_reduce_with_parameter_source() {
        let query = parse_query("RETURN reduce(total = 0, x IN $values | total + x) AS total")
            .expect("parse parameter reduce");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Reduce { .. })
        ));
    }

    #[test]
    fn converts_exists_subquery_predicate() {
        let query = parse_query("MATCH (n) WHERE EXISTS { MATCH (n)-->(m) } RETURN n")
            .expect("parse EXISTS subquery");
        assert!(matches!(
            query.predicate,
            Some(Predicate::ExistsSubquery(_))
        ));
        let query = parse_query("MATCH (n) WHERE exists(n.name) RETURN n")
            .expect("parse property exists predicate");
        assert!(matches!(
            query.predicate,
            Some(Predicate::Exists(Operand::Property { .. }))
        ));
        let count = parse_query("RETURN COUNT { MATCH (n) RETURN n } AS total")
            .expect("parse COUNT subquery");
        assert!(matches!(
            return_items(&count)[0].expression,
            ReturnExpression::Scalar(Expression::CountSubquery(_))
        ));
    }

    #[test]
    fn converts_scalar_function_expressions() {
        let query = parse_query("RETURN toLower('Alice') AS name, size([1, 2]) AS count")
            .expect("parse scalar functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::ToLower(_))
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::Size(_))
        ));
    }

    #[test]
    fn converts_range_string_and_constant_functions() {
        let query = parse_query(
            "RETURN range(1, 3) AS numbers, substring('abcd', 1, 2) AS text, pi() AS circle",
        )
        .expect("parse scalar functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Range { .. })
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::Substring { .. })
        ));
        assert!(matches!(
            return_items(&query)[2].expression,
            ReturnExpression::Scalar(Expression::Pi)
        ));
    }

    #[test]
    fn converts_coalesce_function() {
        let query = parse_query("RETURN coalesce(null, 'value') AS value").expect("parse coalesce");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Coalesce(_))
        ));
    }

    #[test]
    fn converts_aggregate_projections() {
        let query = parse_query("MATCH (n) RETURN count(n) AS total, collect(n) AS nodes")
            .expect("parse aggregates");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::CountVariable(_)
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::CollectVariable(_)
        ));
        let query = parse_query("MATCH (n) RETURN sum(n.score) AS total, avg(n.score) AS average")
            .expect("parse numeric aggregates");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::SumProperty { .. } | ReturnExpression::SumExpression(_)
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::AvgProperty { .. } | ReturnExpression::AvgExpression(_)
        ));
        let query = parse_query("MATCH (n) RETURN sum(DISTINCT n.score) AS total")
            .expect("parse distinct aggregate");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::SumDistinctExpression(_)
        ));
        let query = parse_query(
            "MATCH (n) RETURN count(DISTINCT n) AS total, collect(DISTINCT n) AS nodes",
        )
        .expect("parse distinct count collect");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::CountDistinctVariable(_)
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::CollectDistinctVariable(_)
        ));
    }

    #[test]
    fn preserves_return_wildcard_projection() {
        let query = parse_query("MATCH (n) RETURN *").expect("parse RETURN wildcard");
        assert!(
            matches!(query.returns, ReturnProjection::Items(ref items) if matches!(items.first().map(|item| &item.expression), Some(ReturnExpression::Star)))
        );
    }

    #[test]
    fn preserves_with_wildcard_projection() {
        let query = parse_query("MATCH (n) WITH * RETURN n").expect("parse WITH wildcard");
        let projection = query.with.expect("WITH projection").projection;
        assert!(
            matches!(projection, ReturnProjection::Items(ref items) if matches!(items.first().map(|item| &item.expression), Some(ReturnExpression::Star)))
        );
    }

    #[test]
    fn rejects_cypher25_syntax_under_old_version() {
        let error = parse_query("CYPHER 5 LET 1 AS value RETURN value")
            .expect_err("old Cypher version must reject LET");
        assert!(error
            .to_string()
            .contains("Cypher 25 syntax requires CYPHER 25"));
    }

    #[test]
    fn rejects_unknown_cypher_version() {
        let error = parse_query("CYPHER 99 RETURN 1").expect_err("unknown version");
        assert!(error.to_string().contains("unsupported CYPHER version"));
    }

    #[test]
    fn rejects_duplicate_cypher_version_declarations() {
        let error =
            parse_query("CYPHER 25 CYPHER 25 RETURN 1").expect_err("duplicate version declaration");
        assert!(error
            .to_string()
            .contains("only one CYPHER version declaration"));
    }

    #[test]
    fn rejects_duplicate_explain_options() {
        let error = parse_query("EXPLAIN EXPLAIN RETURN 1").expect_err("duplicate explain option");
        assert!(error.to_string().contains("only one EXPLAIN"));
    }

    #[test]
    fn rejects_duplicate_profile_options() {
        let error = parse_query("PROFILE PROFILE RETURN 1").expect_err("duplicate profile option");
        assert!(error.to_string().contains("only one EXPLAIN, PROFILE"));
    }

    #[test]
    fn rejects_duplicate_periodic_commit_with_limit_options() {
        let error = parse_query("USING PERIODIC COMMIT 10 USING PERIODIC COMMIT 20 RETURN 1")
            .expect_err("duplicate periodic commit limit");
        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn preserves_cypher_settings_in_query_options() {
        let query =
            parse_query("CYPHER 25 runtime = interpreted RETURN 1").expect("parse cypher settings");
        assert_eq!(
            query.options.settings.get("runtime").map(String::as_str),
            Some("interpreted")
        );
    }

    #[test]
    fn rejects_duplicate_cypher_settings() {
        let error = parse_query("CYPHER 25 runtime = interpreted runtime = slotted RETURN 1")
            .expect_err("duplicate setting");
        assert!(error.to_string().contains("duplicate"));
    }

    #[test]
    fn rejects_duplicate_periodic_commit_options() {
        let error = parse_query("USING PERIODIC COMMIT USING PERIODIC COMMIT RETURN 1")
            .expect_err("duplicate periodic commit");
        assert!(error
            .to_string()
            .contains("only one EXPLAIN, PROFILE, and USING PERIODIC COMMIT"));
    }

    #[test]
    fn rejects_use_after_query_clause() {
        let error = parse_query("MATCH (n) USE 'neo4j' RETURN n").expect_err("USE must be first");
        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn rejects_finish_after_return() {
        let error = parse_query("CYPHER 25 RETURN 1 AS value FINISH")
            .expect_err("FINISH cannot follow RETURN");
        assert!(!error.to_string().is_empty());
    }

    #[test]
    fn converts_dynamic_property_and_list_access() {
        let query = parse_query("MATCH (n) RETURN n[$key] AS value, [1, 2][0] AS first")
            .expect("parse dynamic access");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Operand(Operand::DynamicProperty { .. }))
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::ListIndex { .. })
        ));
        let query = parse_query("RETURN [1, 2, 3][1..] AS suffix").expect("parse list slice");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::ListSlice { .. })
        ));
    }

    #[test]
    fn converts_graph_metadata_functions() {
        let query = parse_query("MATCH (n) RETURN labels(n) AS labels, properties(n) AS props")
            .expect("parse graph metadata functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Labels(_)
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Properties(_)
        ));
    }

    #[test]
    fn converts_entity_access_functions() {
        let query = parse_query("MATCH (n)-[r]->(m) RETURN id(n) AS id, startNode(r) AS start")
            .expect("parse entity functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Id(_)
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::StartNode(_)
        ));
    }

    #[test]
    fn preserves_variable_length_relationship_ranges() {
        let query = parse_query("MATCH (a)-[:KNOWS*1..3]->(b) RETURN b")
            .expect("parse variable length relationship");
        let relationship = &query.pattern.chains[0].relationship;
        assert!(relationship.variable_length);
        assert_eq!(relationship.min_hops, 1);
        assert_eq!(relationship.max_hops, Some(3));
    }

    #[test]
    fn quoted_and_commented_path_syntax_is_not_rewritten() {
        let source = "RETURN '((a)-[r]->(b)){2}' AS literal // ((x)-[r]->(y)){9,1}";
        let parsed = super::normalize_quantified_paths(source).unwrap();
        assert_eq!(parsed, source);
        let query = parse_query(source).expect("path-like quoted literal");
        assert_eq!(return_items(&query).len(), 1);
        assert!(parse_query("MATCH p = ( () --> () ){2} RETURN p").is_ok());
    }

    #[test]
    fn normalizes_simple_repeatable_elements_patterns() {
        let query =
            parse_query("CYPHER 25 MATCH REPEATABLE ELEMENTS (a)-[:`NEXT`]->(b) RETURN a, b")
                .expect("simple repeatable elements pattern");
        assert_eq!(query.pattern.chains.len(), 1);
        assert!(parse_query("CYPHER 25 MATCH REPEATABLE ELEMENTS ANY (a)-->(b) RETURN a").is_err());
    }

    #[test]
    fn parses_remove_targets_using_the_dependency_ast() {
        let Statement::Remove(remove) =
            parse_statement("MATCH (n) REMOVE n.`title.alt`, n:`Label:Alt` RETURN n").unwrap()
        else {
            panic!("expected REMOVE statement");
        };
        assert_eq!(
            remove.items,
            [
                crate::cypher::ast::RemoveItem::Property {
                    variable: "n".to_owned(),
                    key: "title.alt".to_owned()
                },
                crate::cypher::ast::RemoveItem::Label {
                    variable: "n".to_owned(),
                    labels: vec!["Label:Alt".to_owned()]
                },
            ],
        );
        assert!(parse_statement("RETURN 1 AS value // REMOVE n.name").is_ok());
    }

    #[test]
    fn normalizes_simple_quantified_path_patterns() {
        for (pattern, min, max) in [
            ("{1,3}", 1, Some(3)),
            ("{2}", 2, Some(2)),
            ("{1,}", 1, None),
            ("{,2}", 0, Some(2)),
            ("+", 1, None),
            ("*", 0, None),
        ] {
            let query = parse_query(&format!("MATCH ((a)-[:STEP]->(b)){pattern} RETURN a, b"))
                .expect("quantified path pattern");
            assert!(query.pattern.chains[0].relationship.variable_length);
            assert_eq!(
                query.pattern.chains[0].relationship.min_hops, min,
                "{pattern}"
            );
            assert_eq!(
                query.pattern.chains[0].relationship.max_hops, max,
                "{pattern}"
            );
        }
        let incoming = parse_query("MATCH ((a)<-[:STEP]-(b)){1,2} RETURN a, b")
            .expect("incoming quantified path");
        assert_eq!(
            incoming.pattern.chains[0].relationship.direction,
            crate::cypher::ast::Direction::Incoming
        );
    }

    #[test]
    fn preserves_shortest_path_mode() {
        let query = parse_query("MATCH p = shortestPath((a)-[:KNOWS*]->(b)) RETURN p")
            .expect("parse shortest path");
        assert_eq!(
            query.pattern.shortest_path,
            Some(crate::cypher::ast::ShortestPathMode::Single)
        );
    }

    #[test]
    fn preserves_named_path_binding() {
        let query = parse_query("MATCH p = (a)-[:KNOWS]->(b) RETURN p").expect("parse named path");
        assert_eq!(query.pattern.variable.as_deref(), Some("p"));
    }

    #[test]
    fn converts_numeric_functions() {
        let query = parse_query("RETURN sign(-1) AS sign, floor(1.5) AS floor, log10(100) AS log")
            .expect("parse numeric functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Sign(_))
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::Rounding { .. })
        ));
        assert!(matches!(
            return_items(&query)[2].expression,
            ReturnExpression::Scalar(Expression::Log10(_))
        ));
    }

    #[test]
    fn converts_trigonometric_functions() {
        let query =
            parse_query("RETURN sin(0) AS sine, radians(180) AS angle, atan2(1, 2) AS ratio")
                .expect("parse trigonometric functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Trigonometric { .. })
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::AngleConversion { .. })
        ));
        assert!(matches!(
            return_items(&query)[2].expression,
            ReturnExpression::Scalar(Expression::Atan2 { .. })
        ));
    }

    #[test]
    fn converts_trim_functions() {
        let query = parse_query(
            "RETURN trim(' value ') AS both, ltrim(' value') AS left, rtrim('value ') AS right",
        )
        .expect("parse trim functions");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Trim {
                mode: crate::cypher::ast::TrimMode::Both,
                ..
            })
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::Trim {
                mode: crate::cypher::ast::TrimMode::Left,
                ..
            })
        ));
        assert!(matches!(
            return_items(&query)[2].expression,
            ReturnExpression::Scalar(Expression::Trim {
                mode: crate::cypher::ast::TrimMode::Right,
                ..
            })
        ));
    }

    #[test]
    fn converts_left_and_right_string_slices() {
        let query = parse_query("RETURN left('abcd', 2) AS left, right('abcd', 2) AS right")
            .expect("parse string slices");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::StringSlice {
                mode: crate::cypher::ast::StringSliceMode::Left,
                ..
            })
        ));
        assert!(matches!(
            return_items(&query)[1].expression,
            ReturnExpression::Scalar(Expression::StringSlice {
                mode: crate::cypher::ast::StringSliceMode::Right,
                ..
            })
        ));
    }

    #[test]
    fn converts_char_length_alias() {
        let query = parse_query("RETURN char_length('abc') AS length").expect("parse char_length");
        assert!(matches!(
            return_items(&query)[0].expression,
            ReturnExpression::Scalar(Expression::Size(_))
        ));
    }

    #[test]
    fn converts_foreach_set_statement() {
        let statement = parse_statement("FOREACH (value IN [1, 2] | SET n.value = value)")
            .expect("parse FOREACH");
        assert!(matches!(statement, Statement::Foreach(_)));
    }

    #[test]
    fn parses_remove_with_return_projection() {
        let Statement::Remove(remove) =
            parse_statement("MATCH (n:User) REMOVE n.active RETURN n.active")
                .expect("parse REMOVE RETURN")
        else {
            panic!("expected REMOVE statement");
        };
        assert_eq!(remove.items.len(), 1);
        assert!(matches!(remove.returns, ReturnProjection::Items(ref items) if items.len() == 1));
    }

    #[test]
    fn converts_namespaced_procedure_call_yield_and_predicate() {
        let query = parse_query("CALL db.ping() YIELD success AS ok WHERE ok = true RETURN ok")
            .expect("parse procedure call");

        assert_eq!(query.procedure_calls.len(), 1);
        let call = &query.procedure_calls[0];
        assert_eq!(call.name, "db.ping");
        assert!(call.arguments.is_empty());
        assert_eq!(call.yields[0].field, "success");
        assert_eq!(call.yields[0].alias.as_deref(), Some("ok"));
        assert!(call.predicate.is_some());
        assert!(!query.implicit_return);
    }

    #[test]
    fn permits_standalone_procedure_call_without_return() {
        let query = parse_query("CALL db.ping()").expect("parse standalone call");

        assert!(query.implicit_return);
        assert_eq!(query.procedure_calls[0].name, "db.ping");
    }

    #[test]
    fn places_procedure_calls_in_each_with_scope() {
        let query = parse_query(
            "UNWIND [1] AS n WITH n CALL db.ping() YIELD success \
             WITH n, success CALL db.ping() YIELD success AS again \
             RETURN n, success, again",
        )
        .unwrap();

        assert!(query.procedure_calls.is_empty());
        assert_eq!(query.post_with_procedure_calls[0].name, "db.ping");
        assert_eq!(
            query.post_with_with_procedure_calls[0].yields[0].binding(),
            "again"
        );
    }

    #[test]
    fn places_unwind_and_match_after_procedure_calls() {
        let query = parse_query(
            "CALL db.ping() YIELD success UNWIND [1] AS first MATCH (n) \
             WITH first, success CALL db.ping() YIELD success AS second \
             UNWIND [2] AS later MATCH (m) RETURN first, later, second",
        )
        .unwrap();

        assert_eq!(query.post_procedure_unwinds[0].variable, "first");
        assert_eq!(query.post_procedure_matches.len(), 1);
        assert_eq!(query.post_with_procedure_unwinds[0].variable, "later");
        assert_eq!(query.post_with_procedure_matches.len(), 1);

        assert!(matches!(
            parse_query(
                "CALL db.ping() YIELD success UNWIND [1] AS n CALL db.ping() RETURN n"
            ),
            Err(crate::Error::UnsupportedQueryFeature(message))
                if message.contains("procedure CALL after a post-procedure")
        ));
    }

    #[test]
    fn converts_named_constraint_commands() {
        let Statement::Single(query) = parse_statement(
            "CYPHER 25 CREATE CONSTRAINT movie_name FOR (m:Movie) REQUIRE m.name IS NOT NULL",
        )
        .expect("parse constraint boundary") else {
            panic!("expected query statement");
        };
        assert!(matches!(
            query.schema_commands.as_slice(),
            [SchemaCommand::CreateConstraint {
                constraint_type,
                property_keys,
                ..
            }] if constraint_type == "EXISTS" && property_keys == &["name".to_owned()]
        ));
    }

    #[test]
    fn converts_specialized_index_commands() {
        for (query, kind) in [
            (
                "CYPHER 25 CREATE VECTOR INDEX v FOR (n:Movie) ON (n.embedding)",
                "VECTOR",
            ),
            (
                "CYPHER 25 CREATE TEXT INDEX t FOR (n:Movie) ON (n.title)",
                "TEXT",
            ),
            (
                "CYPHER 25 CREATE POINT INDEX p FOR (n:Movie) ON (n.location)",
                "POINT",
            ),
            (
                "CYPHER 25 CREATE FULLTEXT INDEX f FOR ()-[r:REL]-() ON EACH [r.title]",
                "FULLTEXT",
            ),
        ] {
            let Statement::Single(query) = parse_statement(query).expect("parse index boundary")
            else {
                panic!("expected query statement");
            };
            assert!(matches!(
                query.schema_commands.as_slice(),
                [SchemaCommand::CreateIndex { index_type, .. }] if index_type == kind
            ));
        }
    }

    #[test]
    fn reports_unknown_function_capabilities_stably() {
        let error =
            parse_statement("RETURN neo4j.internalFunction(1)").expect_err("unknown function");
        assert!(error
            .to_string()
            .contains("function `neo4j.internalFunction`"));
    }
}
