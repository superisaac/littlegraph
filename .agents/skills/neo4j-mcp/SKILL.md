---
name: neo4j-mcp
description: Navigate and analyze the vendored Neo4j MCP server as an implementation and interoperability reference for littlegraph. Use when implementing, debugging, reviewing, or documenting MCP tools, Cypher request handling, schema discovery, stdio or Streamable HTTP transport, authentication, configuration, lifecycle, error semantics, result serialization, tool annotations, or MCP integration tests, and when behavior must be checked against `vendors/mcp`.
---

# Neo4j MCP

Use `vendors/mcp` as the reference implementation for Neo4j-facing MCP
behavior. The vendored project is a Go server built with `mcp-go` and the
Neo4j Go driver. Verify its revision with Git when behavior may be
version-sensitive; do not rely on a version recorded in this skill.

## Workflow

1. Identify the observable behavior to confirm: tool schema, handler result,
   query classification, serialized value, authentication decision,
   transport response, startup check, or lifecycle transition.
2. Search `vendors/mcp` with `rg` for tool names, Go symbols, environment
   variables, error text, MCP methods, and distinctive test assertions.
3. Read the specification, handler, dependency interface, and nearest tests
   together. Follow the call path into server registration, middleware,
   configuration, or database code when the behavior crosses packages.
4. Treat tests as the strongest local evidence for edge cases. Check unit,
   integration, and end-to-end coverage when the behavior spans an MCP client
   and a live Neo4j instance.
5. Implement the externally observable behavior in littlegraph using its Rust
   architecture and existing conventions. Do not reproduce incidental Go
   package structure.
6. Add focused littlegraph tests for the confirmed success, rejection, and
   boundary cases. Run the narrowest relevant tests before broader checks.

Useful searches:

```bash
rg -n 'get-schema|read-cypher|write-cypher|list-gds-procedures' vendors/mcp
rg -n 'NewToolResultError|BindArguments|ReadOnlyHint|QueryType' vendors/mcp/internal
rg -n 'NEO4J_[A-Z0-9_]+' vendors/mcp/internal/config vendors/mcp/cmd
rg -n '^func Test|^//go:build' vendors/mcp/internal vendors/mcp/test
git -C vendors/mcp describe --tags --always --dirty
```

## Source Map

- Process wiring, CLI parsing, driver creation, and shutdown:
  `vendors/mcp/cmd/neo4j-mcp/main.go`
- MCP server construction, requirement checks, stdio and Streamable HTTP
  lifecycle, health checks, TLS, and hooks: `vendors/mcp/internal/server`
- Tool registration plus read-only and GDS filtering:
  `vendors/mcp/internal/server/tools_register.go`
- Cypher tool schemas, handlers, schema normalization, and JSON parameter
  number preservation: `vendors/mcp/internal/tools/cypher`
- Optional GDS discovery tool: `vendors/mcp/internal/tools/gds`
- Shared tool dependencies: `vendors/mcp/internal/tools/types.go`
- Neo4j driver routing, per-request authentication, query classification,
  transaction metadata, and record serialization:
  `vendors/mcp/internal/database`
- Environment variables, CLI overrides, defaults, transport modes, and TLS
  validation: `vendors/mcp/internal/config` and `vendors/mcp/internal/cli`
- Basic and Bearer credential extraction: `vendors/mcp/internal/auth`
- HTTP authentication, CORS, path and method validation, and logging:
  `vendors/mcp/internal/server/middleware.go`
- Telemetry event construction and delivery: `vendors/mcp/internal/analytics`
- Fast tests with mocks: colocated `*_test.go` files under
  `vendors/mcp/internal`
- Live Neo4j behavior using testcontainers: `vendors/mcp/test/integration`
- Built-server MCP client behavior: `vendors/mcp/test/e2e`

## Behavior Rules

- Trace each tool from its `*_spec.go` schema through its `*_handler.go`
  implementation and handler tests. Confirm annotations as well as input and
  output shapes.
- For `read-cypher`, inspect both the `EXPLAIN`-based query-type check and the
  reader-routed execution. Account for the documented limitation that Neo4j
  procedure classification controls whether custom procedures appear read-only.
- For `get-schema`, include the APOC requirement, sample-size configuration,
  empty-database response, and schema simplification behavior.
- Distinguish stdio authentication from HTTP authentication. Stdio configures
  credentials on the driver; HTTP extracts Basic or Bearer credentials per
  request and supplies an auth token to query execution.
- Follow server startup checks before assuming tool availability. APOC is
  required, while GDS is optional and controls registration of GDS tools.
- Preserve MCP error semantics: expected argument, business, and operational
  failures are generally returned as tool-result errors with a nil Go error.
  Confirm exceptional paths from the handler and its tests before porting.
- Inspect `internal/tools/cypher/json_tagged_types.go` when JSON numeric types
  matter; default Go JSON decoding behavior is deliberately overridden.
- Treat configuration precedence, defaults, deprecated variables, HTTP paths,
  allowed methods, CORS, unauthenticated health or tool-list exceptions, and
  TLS validation as compatibility behavior when exposed to users.

## Validation

Run commands from `vendors/mcp` when validating the reference project:

```bash
go test ./internal/tools/cypher -run TestReadCypherHandler
go test ./internal/server -run 'TestToolRegister|TestPathValidationMiddleware'
go test ./internal/...
go test ./...
```

Integration and end-to-end suites use build tags and testcontainers, so run
them only when Docker and the required external dependencies are available:

```bash
go test -tags=integration ./test/integration/...
go test -tags=e2e ./test/e2e/...
```

Regenerate mocks only after changing vendored interfaces during explicit
vendor maintenance. For normal littlegraph work, keep `vendors/mcp` unchanged
and use its generated mocks as reading and testing references.

## Licensing Boundary

`vendors/mcp` is distributed under GPLv3 with additional notices. Use it to
understand externally observable behavior and interoperability requirements,
but do not copy or mechanically translate expressive Go source or comments
into littlegraph. Reimplement the behavior independently in Rust, retaining
only compatibility facts such as protocol names, schemas, error contracts,
and test vectors where appropriate.
