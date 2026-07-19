#![allow(dead_code)]

use std::collections::BTreeMap;

use crate::cypher::ast::{Pattern, Query, ReturnItem};
use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq)]
pub struct Plan {
    pub pattern: Pattern,
    pub returns: Vec<ReturnItem>,
    pub bound_variables: Vec<String>,
}

pub fn plan(query: Query) -> Result<Plan> {
    if query.predicate.is_some() {
        return Err(Error::UnsupportedQueryFeature(
            "WHERE clauses are parsed but not planned yet".to_string(),
        ));
    }

    let bound_variables = collect_bound_variables(&query.pattern)?;

    for return_item in &query.returns {
        if !bound_variables
            .iter()
            .any(|variable| variable == &return_item.variable)
        {
            return Err(Error::Validation(format!(
                "RETURN variable `{}` is not bound by the MATCH pattern",
                return_item.variable
            )));
        }
    }

    Ok(Plan {
        pattern: query.pattern,
        returns: query.returns,
        bound_variables,
    })
}

fn collect_bound_variables(pattern: &Pattern) -> Result<Vec<String>> {
    let mut bound_variables = Vec::new();
    let mut bindings = BTreeMap::new();

    bind_variable(
        &mut bound_variables,
        &mut bindings,
        pattern.start.variable.as_ref(),
        BindingKind::Node,
    )?;

    for chain in &pattern.chains {
        if chain.left_variable.is_none() {
            return Err(Error::UnsupportedQueryFeature(
                "anonymous chain source nodes are not supported".to_string(),
            ));
        }

        bind_variable(
            &mut bound_variables,
            &mut bindings,
            chain.relationship.variable.as_ref(),
            BindingKind::Relationship,
        )?;
        bind_variable(
            &mut bound_variables,
            &mut bindings,
            chain.node.variable.as_ref(),
            BindingKind::Node,
        )?;
    }

    Ok(bound_variables)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BindingKind {
    Node,
    Relationship,
}

fn bind_variable(
    bound_variables: &mut Vec<String>,
    bindings: &mut BTreeMap<String, BindingKind>,
    variable: Option<&String>,
    kind: BindingKind,
) -> Result<()> {
    if let Some(variable) = variable {
        if let Some(existing) = bindings.get(variable) {
            if existing != &kind {
                return Err(Error::Validation(format!(
                    "variable `{variable}` cannot bind both a node and a relationship"
                )));
            }
        } else {
            bindings.insert(variable.clone(), kind);
            bound_variables.push(variable.clone());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::cypher::parser::parse_query;
    use crate::error::Error;

    use super::plan;

    #[test]
    fn rejects_return_variable_not_bound_by_pattern() {
        let query = parse_query("MATCH (person:Person) RETURN other").expect("parse query");

        let error = plan(query).expect_err("unbound return variable should fail validation");

        assert!(matches!(error, Error::Validation(message) if message.contains("other")));
    }

    #[test]
    fn accepts_bound_node_relationship_variables_and_property_projection() {
        let query = parse_query("MATCH (a)-[r:KNOWS]->(b)<-[:LIKES]-() RETURN a, r, b.name")
            .expect("parse query");

        let plan = plan(query).expect("plan query");

        assert_eq!(plan.bound_variables, vec!["a", "r", "b"]);
        assert_eq!(plan.returns[0].variable, "a");
        assert_eq!(plan.returns[1].variable, "r");
        assert_eq!(plan.returns[2].variable, "b");
        assert_eq!(plan.returns[2].property.as_deref(), Some("name"));
    }

    #[test]
    fn rejects_reusing_variable_for_node_and_relationship() {
        let query = parse_query("MATCH (a)-[a]->(b) RETURN a").expect("parse query");

        let error = plan(query).expect_err("same variable cannot bind node and relationship");

        assert!(matches!(error, Error::Validation(message) if message.contains("a")));
    }
}
