use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use littlegraph_core::{
    CancellationToken as CoreCancellationToken, Error as CoreError, Graph, Params, QueryResult,
    TransactionOptions, Value,
};
use serde::Serialize;

use crate::value::encode_result;
use crate::McpLimits;

const EMPTY_SCHEMA: &str = "The get-schema tool executed successfully; however, since the Neo4j instance contains no data, no schema information was returned.";
const READ_ONLY_ERROR: &str = "read-cypher can only run read-only Cypher statements. For write operations (CREATE, MERGE, DELETE, SET, etc...), schema/admin commands, or PROFILE queries, use write-cypher instead.";

pub(crate) async fn execute_cypher(
    database_path: PathBuf,
    query: String,
    params: Params,
    read_only: bool,
    limits: McpLimits,
    cancellation: CoreCancellationToken,
) -> std::result::Result<String, String> {
    tokio::task::spawn_blocking(move || {
        let mut graph = Graph::open_neo4j_writable(database_path).map_err(public_core_error)?;
        let mut transaction = graph
            .transaction_with_options(transaction_options(&limits, read_only, cancellation))
            .map_err(public_core_error)?;
        let result = transaction.query(&query, params).map_err(|error| {
            if read_only && matches!(error, CoreError::AccessMode) {
                READ_ONLY_ERROR.to_owned()
            } else {
                public_core_error(error)
            }
        })?;
        let encoded = encode_result(&result, limits.max_result_rows, limits.max_result_bytes)?;
        transaction.commit().map_err(public_core_error)?;
        Ok(encoded)
    })
    .await
    .map_err(|error| worker_error("query", error))?
}

pub(crate) async fn get_schema(
    database_path: PathBuf,
    limits: McpLimits,
    cancellation: CoreCancellationToken,
) -> std::result::Result<String, String> {
    tokio::task::spawn_blocking(move || {
        let mut graph = Graph::open_neo4j_writable(database_path).map_err(public_core_error)?;
        let mut transaction = graph
            .transaction_with_options(transaction_options(&limits, true, cancellation))
            .map_err(public_core_error)?;
        let node_properties = transaction
            .query("CALL db.schema.nodeTypeProperties()", Params::new())
            .map_err(public_core_error)?;
        let relationship_properties = transaction
            .query("CALL db.schema.relTypeProperties()", Params::new())
            .map_err(public_core_error)?;
        let visualization = transaction
            .query("CALL db.schema.visualization()", Params::new())
            .map_err(public_core_error)?;
        let schema = build_schema(&node_properties, &relationship_properties, &visualization)?;
        if schema.len() > limits.max_result_rows {
            return Err("schema result exceeds the configured row limit".into());
        }
        let encoded = if schema.is_empty() {
            EMPTY_SCHEMA.to_owned()
        } else {
            serde_json::to_string(&schema).map_err(|error| error.to_string())?
        };
        if encoded.len() > limits.max_result_bytes {
            return Err("schema result exceeds the configured byte limit".into());
        }
        transaction.commit().map_err(public_core_error)?;
        Ok(encoded)
    })
    .await
    .map_err(|error| worker_error("schema", error))?
}

fn worker_error(operation: &str, error: tokio::task::JoinError) -> String {
    log::error!("MCP {operation} worker failed: {error}");
    "The database operation failed.".into()
}

fn transaction_options(
    limits: &McpLimits,
    read_only: bool,
    cancellation: CoreCancellationToken,
) -> TransactionOptions {
    TransactionOptions {
        timeout: Some(limits.transaction_timeout),
        max_workspace_bytes: Some(limits.max_transaction_workspace_bytes),
        max_records: Some(limits.max_transaction_records),
        max_query_memory_bytes: Some(limits.max_query_memory_bytes),
        max_journal_bytes: Some(limits.max_transaction_journal_bytes),
        cancellation_token: Some(cancellation),
        read_only,
        ..TransactionOptions::default()
    }
}

fn public_core_error(error: CoreError) -> String {
    match error {
        CoreError::Parse(message)
        | CoreError::Validation(message)
        | CoreError::UnsupportedQueryFeature(message)
        | CoreError::UnsupportedWriteQuery(message)
        | CoreError::Execution(message)
        | CoreError::DataLoad(message) => message,
        CoreError::AccessMode => READ_ONLY_ERROR.to_owned(),
        CoreError::UnknownProcedure { name } => format!("unknown procedure: {name}"),
        CoreError::InvalidProcedureCall { name, message } => {
            format!("invalid call to procedure `{name}`: {message}")
        }
        CoreError::Transaction(kind) => kind.to_string(),
        _ => {
            log::error!("MCP database operation failed: {error}");
            "The database operation failed.".into()
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
struct SchemaDetail {
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    properties: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    relationships: BTreeMap<String, SchemaRelationship>,
}

#[derive(Clone, Debug, Default, Serialize)]
struct SchemaRelationship {
    direction: String,
    labels: BTreeSet<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    properties: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
struct SchemaItem {
    key: String,
    value: SchemaDetail,
}

fn build_schema(
    node_properties: &QueryResult,
    relationship_properties: &QueryResult,
    visualization: &QueryResult,
) -> std::result::Result<Vec<SchemaItem>, String> {
    let mut details = BTreeMap::<String, SchemaDetail>::new();
    for row in result_maps(node_properties)? {
        let labels = string_list(row.get("nodeLabels"));
        let property_name = optional_string(row.get("propertyName"));
        let property_type = property_type(row.get("propertyTypes"));
        for label in labels {
            let detail = details.entry(label).or_insert_with(|| SchemaDetail {
                kind: "node".into(),
                ..SchemaDetail::default()
            });
            if let (Some(name), Some(kind)) = (&property_name, &property_type) {
                detail.properties.insert(name.clone(), kind.clone());
            }
        }
    }

    let mut relationship_props = BTreeMap::<String, BTreeMap<String, String>>::new();
    for row in result_maps(relationship_properties)? {
        let Some(raw_type) = optional_string(row.get("relType")) else {
            continue;
        };
        let relationship_type = normalize_token(&raw_type);
        let properties = relationship_props
            .entry(relationship_type.clone())
            .or_default();
        if let (Some(name), Some(kind)) = (
            optional_string(row.get("propertyName")),
            property_type(row.get("propertyTypes")),
        ) {
            properties.insert(name, kind);
        }
        details
            .entry(relationship_type)
            .or_insert_with(|| SchemaDetail {
                kind: "relationship".into(),
                ..SchemaDetail::default()
            });
    }

    for row in result_maps(visualization)? {
        let nodes = match row.get("nodes") {
            Some(Value::List(nodes)) => nodes,
            _ => continue,
        };
        let mut labels_by_id = BTreeMap::new();
        for node in nodes {
            let Value::Node(node) = node else { continue };
            let Some(label) = node.labels.first().cloned() else {
                continue;
            };
            labels_by_id.insert(node.id.clone(), label.clone());
            details.entry(label).or_insert_with(|| SchemaDetail {
                kind: "node".into(),
                ..SchemaDetail::default()
            });
        }
        let Some(Value::List(relationships)) = row.get("relationships") else {
            continue;
        };
        for value in relationships {
            let Value::Relationship(relationship) = value else {
                continue;
            };
            let (Some(start), Some(end)) = (
                labels_by_id.get(&relationship.start).cloned(),
                labels_by_id.get(&relationship.end).cloned(),
            ) else {
                continue;
            };
            let properties = relationship_props
                .get(&relationship.r#type)
                .cloned()
                .unwrap_or_default();
            add_relationship(
                &mut details,
                &start,
                &relationship.r#type,
                "out",
                &end,
                &properties,
            );
            add_relationship(
                &mut details,
                &end,
                &relationship.r#type,
                "in",
                &start,
                &properties,
            );
        }
    }

    for (relationship_type, properties) in relationship_props {
        details
            .entry(relationship_type)
            .or_insert_with(|| SchemaDetail {
                kind: "relationship".into(),
                ..SchemaDetail::default()
            })
            .properties = properties;
    }
    Ok(details
        .into_iter()
        .map(|(key, value)| SchemaItem { key, value })
        .collect())
}

fn add_relationship(
    details: &mut BTreeMap<String, SchemaDetail>,
    label: &str,
    relationship_type: &str,
    direction: &str,
    target: &str,
    properties: &BTreeMap<String, String>,
) {
    let relation = details
        .entry(label.to_owned())
        .or_insert_with(|| SchemaDetail {
            kind: "node".into(),
            ..SchemaDetail::default()
        })
        .relationships
        .entry(relationship_type.to_owned())
        .or_insert_with(|| SchemaRelationship {
            direction: direction.into(),
            properties: properties.clone(),
            ..SchemaRelationship::default()
        });
    relation.labels.insert(target.to_owned());
}

fn result_maps(result: &QueryResult) -> std::result::Result<Vec<BTreeMap<String, Value>>, String> {
    result
        .rows
        .iter()
        .map(|row| {
            if row.values.len() != result.columns.len() {
                return Err("schema result column and value counts do not match".into());
            }
            Ok(result
                .columns
                .iter()
                .cloned()
                .zip(row.values.iter().cloned())
                .collect())
        })
        .collect()
}

fn optional_string(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::String(value)) => Some(value.clone()),
        _ => None,
    }
}

fn string_list(value: Option<&Value>) -> Vec<String> {
    match value {
        Some(Value::List(values)) => values
            .iter()
            .filter_map(|value| optional_string(Some(value)))
            .collect(),
        _ => Vec::new(),
    }
}

fn property_type(value: Option<&Value>) -> Option<String> {
    let types = string_list(value)
        .into_iter()
        .map(|kind| normalize_property_type(&kind))
        .collect::<BTreeSet<_>>();
    match types.len() {
        0 => None,
        1 => types.into_iter().next(),
        _ if types
            .iter()
            .all(|kind| kind == "INTEGER" || kind == "FLOAT") =>
        {
            Some("FLOAT".into())
        }
        _ => Some("ANY".into()),
    }
}

fn normalize_property_type(kind: &str) -> String {
    match kind {
        "Long" | "Integer" => "INTEGER".into(),
        "Double" | "Float" => "FLOAT".into(),
        "Boolean" => "BOOLEAN".into(),
        "String" => "STRING".into(),
        kind if kind.ends_with("Array") => "LIST".into(),
        kind => kind.to_ascii_uppercase(),
    }
}

fn normalize_token(value: &str) -> String {
    value
        .strip_prefix(":`")
        .and_then(|value| value.strip_suffix('`'))
        .unwrap_or(value)
        .replace("``", "`")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn property_types_match_vendored_schema_names() {
        let types = |values: &[&str]| {
            Value::List(
                values
                    .iter()
                    .map(|value| Value::String((*value).into()))
                    .collect(),
            )
        };
        assert_eq!(
            property_type(Some(&types(&["String"]))),
            Some("STRING".into())
        );
        assert_eq!(
            property_type(Some(&types(&["Long"]))),
            Some("INTEGER".into())
        );
        assert_eq!(
            property_type(Some(&types(&["Double"]))),
            Some("FLOAT".into())
        );
        assert_eq!(
            property_type(Some(&types(&["Double", "Long"]))),
            Some("FLOAT".into())
        );
        assert_eq!(
            property_type(Some(&types(&["Long", "String"]))),
            Some("ANY".into())
        );
        assert_eq!(
            property_type(Some(&types(&["StringArray"]))),
            Some("LIST".into())
        );
    }

    #[tokio::test]
    async fn unencodable_write_results_roll_back_before_commit() {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        littlegraph_core::Neo4jStorage::initialize_if_empty(&database).unwrap();
        let limits = McpLimits {
            max_result_bytes: 2,
            ..McpLimits::default()
        };

        let error = execute_cypher(
            database.clone(),
            "CREATE (:ShouldRollback) RETURN 1 AS value".into(),
            Params::new(),
            false,
            limits,
            CoreCancellationToken::new(),
        )
        .await
        .unwrap_err();
        assert!(error.contains("byte limit"), "unexpected error: {error}");

        let mut graph = Graph::open_neo4j_writable(database).unwrap();
        let result = graph
            .query("MATCH (n:ShouldRollback) RETURN n", Params::new())
            .unwrap();
        assert!(result.rows.is_empty());
    }

    #[tokio::test]
    async fn schema_results_obey_the_configured_row_limit() {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        littlegraph_core::Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph.query("CREATE (:First)", Params::new()).unwrap();
        graph.query("CREATE (:Second)", Params::new()).unwrap();
        drop(graph);

        let limits = McpLimits {
            max_result_rows: 1,
            ..McpLimits::default()
        };
        let error = get_schema(database, limits, CoreCancellationToken::new())
            .await
            .unwrap_err();
        assert_eq!(error, "schema result exceeds the configured row limit");
    }
}
