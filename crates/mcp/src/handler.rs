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
use crate::{CancellationToken, McpLimits};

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
    shutdown: CancellationToken,
    tool_router: ToolRouter<Self>,
}

impl McpHandler {
    pub(crate) fn new(
        database_path: PathBuf,
        limits: McpLimits,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            database_path,
            limits,
            shutdown,
            tool_router: Self::tool_router(),
        }
    }

    async fn cypher(
        &self,
        input: CypherInput,
        read_only: bool,
        request_cancellation: CancellationToken,
    ) -> CallToolResult {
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
        let (cancellation, cancellation_bridge) = self.bridge_cancellation(request_cancellation);
        let result = execute_cypher(
            self.database_path.clone(),
            input.query,
            params,
            read_only,
            self.limits.clone(),
            cancellation,
        )
        .await;
        cancellation_bridge.abort();
        match result {
            Ok(result) => tool_success(result),
            Err(error) => tool_error(error),
        }
    }

    fn bridge_cancellation(
        &self,
        request_cancellation: CancellationToken,
    ) -> (CoreCancellationToken, tokio::task::JoinHandle<()>) {
        let core_cancellation = CoreCancellationToken::new();
        let cancel_core = core_cancellation.clone();
        let shutdown = self.shutdown.clone();
        let bridge = tokio::spawn(async move {
            tokio::select! {
                _ = request_cancellation.cancelled() => {}
                _ = shutdown.cancelled() => {}
            }
            cancel_core.cancel();
        });
        (core_cancellation, bridge)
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
    async fn get_schema(&self, request_cancellation: CancellationToken) -> CallToolResult {
        let (cancellation, cancellation_bridge) = self.bridge_cancellation(request_cancellation);
        let result = get_schema(
            self.database_path.clone(),
            self.limits.clone(),
            cancellation,
        )
        .await;
        cancellation_bridge.abort();
        match result {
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
    async fn read_cypher(
        &self,
        Parameters(input): Parameters<CypherInput>,
        request_cancellation: CancellationToken,
    ) -> CallToolResult {
        self.cypher(input, true, request_cancellation).await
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
    async fn write_cypher(
        &self,
        Parameters(input): Parameters<CypherInput>,
        request_cancellation: CancellationToken,
    ) -> CallToolResult {
        self.cypher(input, false, request_cancellation).await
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

    #[tokio::test]
    async fn request_and_shutdown_cancellation_reach_core_queries() {
        for cancel_shutdown in [false, true] {
            let shutdown = CancellationToken::new();
            let handler = McpHandler::new(
                PathBuf::from("unused"),
                McpLimits::default(),
                shutdown.clone(),
            );
            let request = CancellationToken::new();
            let (core, bridge) = handler.bridge_cancellation(request.clone());
            if cancel_shutdown {
                shutdown.cancel();
            } else {
                request.cancel();
            }
            bridge.await.unwrap();
            assert!(core.is_cancelled());
        }
    }
}
