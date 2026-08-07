use std::collections::BTreeMap;
use std::path::PathBuf;

use littlegraph_core::{CancellationToken as CoreCancellationToken, Params, Value};
use rmcp::{
    handler::server::{router::tool::ToolRouter, wrapper::Parameters},
    model::{CallToolResult, ContentBlock, Implementation, ServerCapabilities, ServerInfo},
    tool, tool_handler, tool_router, ServerHandler,
};
use schemars::JsonSchema;
use serde::Deserialize;

use crate::database::{execute_cypher, get_schema};
use crate::McpLimits;

#[derive(Debug, Deserialize, JsonSchema)]
struct CypherInput {
    /// The Cypher query to execute.
    query: String,
    /// Parameters to pass to the Cypher query.
    #[serde(default)]
    params: BTreeMap<String, serde_json::Value>,
}

#[derive(Clone, Debug)]
pub(crate) struct McpHandler {
    database_path: PathBuf,
    limits: McpLimits,
    cancellation: CoreCancellationToken,
    tool_router: ToolRouter<Self>,
}

impl McpHandler {
    pub(crate) fn new(
        database_path: PathBuf,
        limits: McpLimits,
        cancellation: CoreCancellationToken,
    ) -> Self {
        Self {
            database_path,
            limits,
            cancellation,
            tool_router: Self::tool_router(),
        }
    }

    async fn cypher(&self, input: CypherInput, read_only: bool) -> CallToolResult {
        if input.query.is_empty() {
            return tool_error("Query parameter is required and cannot be empty");
        }
        let params = match convert_params(
            input.params,
            self.limits.max_argument_depth,
            self.limits.max_argument_items,
        ) {
            Ok(params) => params,
            Err(error) => return tool_error(error),
        };
        match execute_cypher(
            self.database_path.clone(),
            input.query,
            params,
            read_only,
            self.limits.clone(),
            self.cancellation.clone(),
        )
        .await
        {
            Ok(result) => tool_success(result),
            Err(error) => tool_error(error),
        }
    }
}

#[tool_router(router = tool_router)]
impl McpHandler {
    /// Retrieve schema information from the Neo4j database, including node
    /// labels, relationship types, and property keys. If the database contains
    /// no data, no schema information is returned.
    #[tool(
        name = "get-schema",
        annotations(
            title = "Get Neo4j Schema",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn get_schema(&self) -> CallToolResult {
        match get_schema(
            self.database_path.clone(),
            self.limits.clone(),
            self.cancellation.clone(),
        )
        .await
        {
            Ok(result) => tool_success(result),
            Err(error) => tool_error(error),
        }
    }

    /// read-cypher can run only read-only Cypher statements. For write
    /// operations, schema/admin commands, or PROFILE queries, use write-cypher.
    #[tool(
        name = "read-cypher",
        annotations(
            title = "Read Cypher",
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = true
        )
    )]
    async fn read_cypher(&self, Parameters(input): Parameters<CypherInput>) -> CallToolResult {
        self.cypher(input, true).await
    }

    /// write-cypher executes any arbitrary Cypher query, with write access,
    /// against the user-configured Neo4j database.
    #[tool(
        name = "write-cypher",
        annotations(
            title = "Write Cypher",
            read_only_hint = false,
            destructive_hint = true,
            idempotent_hint = false,
            open_world_hint = true
        )
    )]
    async fn write_cypher(&self, Parameters(input): Parameters<CypherInput>) -> CallToolResult {
        self.cypher(input, false).await
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for McpHandler {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new("neo4j-mcp", env!("CARGO_PKG_VERSION")))
            .with_instructions(
                "This Neo4j-compatible MCP server can inspect graph schema and execute Cypher queries with get-schema, read-cypher, and write-cypher.",
            )
    }
}

fn tool_success(text: impl Into<String>) -> CallToolResult {
    CallToolResult::success(vec![ContentBlock::text(text)])
}

fn tool_error(text: impl Into<String>) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(text)])
}

fn convert_params(
    params: BTreeMap<String, serde_json::Value>,
    max_depth: usize,
    max_items: usize,
) -> std::result::Result<Params, String> {
    let mut remaining_items = max_items;
    params
        .into_iter()
        .map(|(key, value)| {
            convert_json(value, 1, max_depth, &mut remaining_items).map(|value| (key, value))
        })
        .collect()
}

fn convert_json(
    value: serde_json::Value,
    depth: usize,
    max_depth: usize,
    remaining_items: &mut usize,
) -> std::result::Result<Value, String> {
    if depth > max_depth {
        return Err("tool arguments exceed the configured nesting depth limit".into());
    }
    *remaining_items = remaining_items
        .checked_sub(1)
        .ok_or_else(|| "tool arguments exceed the configured item limit".to_owned())?;

    match value {
        serde_json::Value::Array(values) => values
            .into_iter()
            .map(|value| convert_json(value, depth + 1, max_depth, remaining_items))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map(Value::List),
        serde_json::Value::Object(values) => values
            .into_iter()
            .map(|(key, value)| {
                convert_json(value, depth + 1, max_depth, remaining_items).map(|value| (key, value))
            })
            .collect::<std::result::Result<BTreeMap<_, _>, _>>()
            .map(Value::Map),
        scalar => Value::from_json(scalar).map_err(|error| error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parameter_conversion_enforces_depth_and_item_limits() {
        let nested = BTreeMap::from([("value".into(), serde_json::json!([[1]]))]);
        assert!(convert_params(nested, 2, 10)
            .unwrap_err()
            .contains("nesting depth"));

        let items = BTreeMap::from([("value".into(), serde_json::json!([1, 2, 3]))]);
        assert!(convert_params(items, 4, 3)
            .unwrap_err()
            .contains("item limit"));
    }
}
