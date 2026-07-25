use std::collections::BTreeMap;

use cypher_rs::{
    BinOp as CypherBinOp, Clause, Direction as CypherDirection, Expr, Literal,
    MatchClause as CypherMatchClause, NodePattern as CypherNodePattern, Pattern as CypherPattern,
    RelPattern as CypherRelPattern, ReturnClause, UnOp as CypherUnOp,
};

use crate::cypher::ast::{
    ComparisonOperator, Direction, Expression, MatchClause, NodePattern, Operand, OrderDirection,
    OrderItem, Pattern, PatternChain, Predicate, PropertyPredicate, Query, RelationshipPattern,
    ReturnExpression, ReturnItem, ReturnProjection, RowCount, Statement, StringOperator,
    WithProjection,
};
use crate::error::{Error, Result};
use crate::value::Value;

pub fn parse_statement(input: &str) -> Result<Statement> {
    parse_query(input).map(Statement::Single)
}

pub fn parse_query(input: &str) -> Result<Query> {
    let query = cypher_rs::parse(input).map_err(|error| Error::Parse(error.to_string()))?;
    QueryBuilder::default().build(query.clauses)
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
enum PredicateTarget {
    Match(Scope, usize),
    With(Scope),
}

#[derive(Default)]
struct QueryBuilder {
    scope: Scope,
    initial_matches: Vec<MatchClause>,
    post_with_matches: Vec<MatchClause>,
    post_second_with_matches: Vec<MatchClause>,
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
}

impl QueryBuilder {
    fn build(mut self, clauses: Vec<Clause>) -> Result<Query> {
        for clause in clauses {
            self.push(clause)?;
        }

        let returns = self
            .returns
            .take()
            .ok_or_else(|| Error::Parse("RETURN clause is missing projection".to_string()))?;
        let has_initial_match = !self.initial_matches.is_empty();
        let first_match = self
            .initial_matches
            .first()
            .cloned()
            .unwrap_or_else(empty_match_clause);

        Ok(Query {
            has_initial_match,
            optional_match: first_match.optional_match,
            pattern: first_match.pattern,
            patterns: first_match.patterns,
            predicate: first_match.predicate,
            extra_matches: self.initial_matches.into_iter().skip(1).collect(),
            unwinds: Vec::new(),
            post_unwind_matches: Vec::new(),
            with: self.with,
            with_predicate: self.with_predicate,
            with_order_by: self.with_order_by,
            with_skip: self.with_skip,
            with_limit: self.with_limit,
            post_with_unwinds: Vec::new(),
            post_with_matches: self.post_with_matches,
            post_with_with: self.second_with,
            post_with_with_predicate: self.second_with_predicate,
            post_with_with_order_by: self.second_with_order_by,
            post_with_with_skip: self.second_with_skip,
            post_with_with_limit: self.second_with_limit,
            post_with_with_unwinds: Vec::new(),
            post_with_with_matches: self.post_second_with_matches,
            post_with_with_calls: Vec::new(),
            calls: Vec::new(),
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
            order_by: self.order_by,
            skip: self.skip,
            limit: self.limit,
        })
    }

    fn push(&mut self, clause: Clause) -> Result<()> {
        match clause {
            Clause::Match(clause) => self.push_match(clause),
            Clause::Where(expression) => self.push_where(expression),
            Clause::With(clause) => self.push_with(clause),
            Clause::Return(clause) => self.push_return(clause),
            Clause::OrderBy(items) => self.push_order_by(items),
            Clause::Skip(expression) => self.push_row_count(expression, false),
            Clause::Limit(expression) => self.push_row_count(expression, true),
        }
    }

    fn push_match(&mut self, clause: CypherMatchClause) -> Result<()> {
        if self.scope == Scope::Returned {
            return Err(Error::Parse("MATCH cannot appear after RETURN".to_string()));
        }
        let clause = convert_match(clause)?;
        let matches = match self.scope {
            Scope::Initial => &mut self.initial_matches,
            Scope::AfterWith => &mut self.post_with_matches,
            Scope::AfterSecondWith => &mut self.post_second_with_matches,
            Scope::Returned => unreachable!(),
        };
        matches.push(clause);
        self.predicate_target = Some(PredicateTarget::Match(self.scope, matches.len() - 1));
        Ok(())
    }

    fn push_where(&mut self, expression: Expr) -> Result<()> {
        let predicate = convert_predicate(expression)?;
        match self.predicate_target.take() {
            Some(PredicateTarget::Match(scope, index)) => {
                let matches = match scope {
                    Scope::Initial => &mut self.initial_matches,
                    Scope::AfterWith => &mut self.post_with_matches,
                    Scope::AfterSecondWith => &mut self.post_second_with_matches,
                    Scope::Returned => unreachable!(),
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
        self.predicate_target = Some(PredicateTarget::With(self.scope));
        Ok(())
    }

    fn push_return(&mut self, clause: ReturnClause) -> Result<()> {
        if self.returns.is_some() {
            return Err(Error::Parse(
                "query contains multiple RETURN clauses".to_string(),
            ));
        }
        self.distinct = clause.distinct;
        self.returns = Some(convert_projection(clause)?);
        self.scope = Scope::Returned;
        self.predicate_target = None;
        Ok(())
    }

    fn push_order_by(&mut self, items: Vec<cypher_rs::OrderItem>) -> Result<()> {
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

fn convert_match(clause: CypherMatchClause) -> Result<MatchClause> {
    let patterns = clause
        .patterns
        .into_iter()
        .map(convert_pattern)
        .collect::<Result<Vec<_>>>()?;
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
    Ok(Pattern {
        variable: None,
        shortest_path: None,
        start,
        chains,
    })
}

fn convert_node(node: CypherNodePattern) -> Result<NodePattern> {
    Ok(NodePattern {
        variable: node.var,
        labels: node.labels,
        properties: convert_properties(node.properties)?,
    })
}

fn convert_relationship(relationship: CypherRelPattern) -> Result<RelationshipPattern> {
    Ok(RelationshipPattern {
        variable: relationship.var,
        types: relationship.types,
        direction: match relationship.direction {
            CypherDirection::Outgoing => Direction::Outgoing,
            CypherDirection::Incoming => Direction::Incoming,
            CypherDirection::Undirected => Direction::Undirected,
        },
        variable_length: false,
        min_hops: 1,
        max_hops: Some(1),
        properties: convert_properties(relationship.properties)?,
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
    clause
        .items
        .into_iter()
        .map(|item| convert_return_item(item.expr, item.alias))
        .collect::<Result<Vec<_>>>()
        .map(ReturnProjection::Items)
}

fn convert_return_item(expression: Expr, alias: Option<String>) -> Result<ReturnItem> {
    let expression = match expression {
        Expr::Variable(variable) => ReturnExpression::Variable(variable),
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
        Expr::Variable(variable) => Ok(Expression::Operand(Operand::Variable(variable))),
        Expr::Param(parameter) => Ok(Expression::Parameter(parameter)),
        Expr::Property { base, key } => match *base {
            Expr::Variable(variable) => {
                Ok(Expression::Operand(Operand::Property { variable, key }))
            }
            _ => Err(Error::UnsupportedQueryFeature(
                "property access on a non-variable expression".to_string(),
            )),
        },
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
                _ => unreachable!(),
            }
        }
        Expr::Unary { op, operand } => match op {
            CypherUnOp::Neg => Ok(Expression::Subtract(
                Box::new(Expression::Literal(Value::Integer(0))),
                Box::new(convert_expression(*operand)?),
            )),
            CypherUnOp::Not | CypherUnOp::IsNull | CypherUnOp::IsNotNull => Ok(
                Expression::Predicate(Box::new(convert_unary_predicate(op, *operand)?)),
            ),
        },
    }
}

fn convert_predicate(expression: Expr) -> Result<Predicate> {
    match expression {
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
        CypherUnOp::Neg => Err(Error::Parse("expected a predicate expression".to_string())),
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

#[cfg(test)]
mod tests {
    use super::parse_query;
    use crate::cypher::ast::{Expression, Operand, Predicate, ReturnExpression, ReturnProjection};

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
}
