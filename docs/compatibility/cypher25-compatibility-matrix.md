# Cypher 25 Compatibility Matrix

This matrix is the boundary record for the Cypher 25 implementation. `status`
records the highest verified layer. `backend` identifies the littlegraph
backend boundary, and `reference` points to the local compatibility oracle or
test coverage.

The matrix inputs are pinned in [cypher25-version-manifest.toml](cypher25-version-manifest.toml).

| Construct | Parser | Semantic/plan | Execution | Backend | Status | Reference |
| --- | --- | --- | --- | --- | --- | --- |
| `LET` | yes | yes | sequential bindings with redeclaration and aggregate checks, including arbitrary `LET`/`WITH` segment chains | record backend | executable | `let_bindings_enforce_cypher25_scope_rules`, `cypher25_arbitrary_projection_segments_execute_through_public_api`; binding order within a clause follows this plan |
| `USE` | yes | yes | static expression evaluation with embedded `neo4j` selection | graph selection | executable subset | `api::transaction_option_tests::use_embedded_graph_executes_through_public_api` |
| `WHEN` / `ELSE` | yes | yes | per-row branches with ordered write clauses, multi-pattern creation, named paths, node and bound-edge `MERGE`, conditional `REPLACE`, path deletion and nested `FOREACH` | row executor / record writer | partial | Neo4j `GQL_42N3A_IncompatibleConditionalQueryTest`, `conditional_branches_enforce_column_and_scope_semantics`, `conditional_sequence_binds_nodes_and_edges`, `conditional_create_exports_named_path`, `conditional_foreach_nested_iterations_use_both_values`, `conditional_delete_path_and_explicit_edge`, `conditional_sequence_rolls_back_all_writes_on_late_error`, `conditional_replace_executes_through_public_api` and the conditional API tests in `crates/core/src/api.rs` |
| `NEXT` | yes | yes | chained row propagation, branch column exports, mixed read/write procedure stages, arbitrary `WITH`/`LET` segments, and write `CALL` subqueries | row executor | partial | `conditional_branches_enforce_column_and_scope_semantics`, `next_write_procedures_receive_union_inputs_and_rollback`, `next_write_procedure_finish_respects_filtered_and_empty_inputs`, `read_only_transactions_check_nested_write_procedures`, `write_procedure_tokens_visible_to_following_read`, `write_procedures_span_three_stages_with_filtered_inputs`, `cypher25_arbitrary_projection_segments_execute_through_public_api` |
| `FINISH` | yes | yes | yes | record backend | executable | `finish_terminates_query_with_empty_result` |
| `UNION` / `UNION ALL` | yes | yes | read branches feeding read or write segments through `NEXT` | row executor | partial | parser/API union tests, `union_next_dispatches_writes_after_distinct_and_all` |
| `CALL { ... }` | yes | yes | ordinary and optional scopes with duplicate output validation, explicit imports, `CALL (*)`, and read/write bodies | procedure/query executor | partial | `subquery_outputs_and_transaction_options_are_validated`, `cypher25_write_call_subqueries_execute_through_public_api` |
| multiple statements / per-statement options | yes | yes | sequential execution with per-statement options and shared implicit transaction rollback | statement executor | executable | `cypher25_multiple_statements_preserve_options_and_share_transaction` |
| `CALL ... IN TRANSACTIONS` | yes | yes | per-row execution, sequential and concurrent write batches with independent commits, concurrent reads, error and status handling, explicit `DISJOINT BY` keys, and automatic disjoint keys derived from imported variables | transaction executor | partial | Neo4j `CallInTransactionSemanticAnalysisTest`, `transaction_batches_keep_outer_rows_and_publish_only_successful_writes`, `concurrent_transaction_subquery_writes_commit_disjoint_batches`, `transaction_disjoint_waves_track_each_expression_key`, `transaction_disjoint_auto_uses_imported_variables` |
| `EXISTS { ... }` | yes | yes | supported read query form, correlated and nested | row executor | partial | `subquery_expressions_execute_supported_read_queries` |
| `COUNT { ... }` | yes | yes | supported read query form, correlated and nested | row executor | partial | `subquery_expressions_execute_supported_read_queries` |
| `LOAD CSV` local file / HTTP URL | yes | yes | list rows and header maps | filesystem / HTTP reader | executable subset | local and HTTP API tests, `write_procedure_uses_csv_rows_for_arguments_and_projection` |
| `LOAD CSV` HTTPS URL | yes | yes | TLS 1.2+ client with webpki root certificates | filesystem / TLS HTTP reader | executable subset | HTTPS reader implementation and regression coverage |
| `START` `ALL` / numeric IDs | yes | yes | nodes and relationships | record lookup | executable | `start_node_id_lookup_executes_through_public_api` |
| simple quantified relationship groups | yes | yes | postfix relationships and single-edge groups with bounds, anonymous boundaries, directions and property maps | record matcher | executable subset | `path25_postfix_bounds`, `path25_chained_postfix`, `path25_both_boundaries`, `path25_group_filter` |
| repeatable elements with independent bindings | yes for simple paths | yes | fixed and bounded walks with edge reuse and named paths, default trail uniqueness across segments and comma-separated parts | record matcher | executable subset | `path25_comma_uniqueness`, `path25_named_repeatable_walk`, `path25_repeatable_walk` |
| variable-length paths | yes | yes | ordered relationship lists, optional path bindings, zero-hop shortest paths and imported endpoints | record matcher | partial | `path25_edge_list`, `path25_zero_shortest`, `path25_shortest_exports_edge_list`, `path25_optional_path_null`, `path25_unwind_relationship_list`, `path25_optional_path_functions` |
| pattern predicates | yes | yes | multi-hop and supported variable-length forms | shared record matcher | executable subset | pattern predicate API tests |
| scalar/collection expressions | yes | yes | supported scalar, collection, map, list, pattern-comprehension, pattern expressions, `XOR`, exponentiation, regex `=~`, chained comparisons, label predicates, `FILTER`/`EXTRACT`/`REDUCE`, dynamic subscripts, and map-bound projection subset including graph functions on computed entities and paths | value executor | executable subset | expression parser/executor tests, `pattern_comprehension_projects_matched_path_values`, `path25_path_expression_composition`, `path25_computed_property`, `cypher25_operator_and_collection_expressions_execute_through_public_api`, `cypher25_pattern_expressions_execute_through_public_api` |
| pattern property maps | yes | yes | parameter and expression property maps for node and relationship matching, creation, insertion, merging, and updates | record matcher / writer | executable subset | `cypher25_pattern_property_maps_execute_through_public_api` |
| nested property targets | yes | yes | parsed into the write IR; map-valued property mutation follows the record property value boundary | record writer | executable subset | parser and write tests |
| distinct aggregate expressions | yes | yes | `DISTINCT` preserved for scalar `sum`, `avg`, `min`, and `max` expressions | value executor | executable | parser and expression execution tests |
| temporal/spatial/vector constructors | yes | yes | tagged value-map construction | query value executor | executable subset | temporal/spatial/vector API test |
| `INSERT` | yes | yes | create-like materialization, including multiple patterns and relationship patterns | create backend | executable subset | insert API tests, `cypher25_composed_write_clauses_execute_through_public_api` |
| `REPLACE` | yes | yes | standalone create-like materialization, matched node replacement, conditional branch replacement, and matched relationship property replacement when the relationship type is retained | record writer | executable subset | replace API tests, `matched_replace_replaces_node_properties_and_labels`, `matched_replace_replaces_relationship_type_and_properties`, `matched_relationship_replace_rejects_type_changes_before_mutation`, `matched_relationship_replace_rolls_back_with_the_transaction`, `conditional_replace_executes_through_public_api`; the Neo4j 2026.11.0 Cypher 25 grammar has no graph-pattern `REPLACE` clause |
| `REMOVE` | yes | yes | matched properties and labels, including quoted identifiers | record writer | executable subset | `parses_remove_targets_using_the_dependency_ast`, storage write tests |
| multiple standalone write clauses | yes | yes | ordered atomic execution for independent or scope-dependent `CREATE`, `INSERT`, `REPLACE`, `SET`, `REMOVE`, `DELETE`, `MERGE`, and `FOREACH` statements, including multi-pattern `CREATE`/`INSERT`, writes after `MATCH`/`WITH`, and multi-hop relationship `MERGE` | record writer transaction | executable subset | `consecutive_create_writes_are_atomic`, `cypher25_composed_write_clauses_execute_through_public_api`, `cypher25_relationship_merge_without_match_executes_through_public_api` |
| schema index syntax | yes | yes | named Range, Text, Point, Fulltext, and Vector indexes with existence modifiers and vector option validation | schema mutation hook | executable subset | schema dispatch, validation, and reopen tests |
| schema physical mutation | yes | yes | all supported index types and existence/unique/node-key constraints with create/drop, rollback, metadata visibility, constraint validation on node/relationship writes, and vector option validation | Neo4j record schema writer | executable subset | `cypher25_schema_indexes_and_constraints_execute_through_public_api`, `cypher25_schema_constraints_validate_writes`, schema codec/parser tests |
| `SHOW DATABASES` / `SHOW DATABASE` | yes | yes | embedded database selection and projection | database metadata | executable subset | administration API test |
| `SHOW INDEXES` / `SHOW CONSTRAINTS` | yes | yes | schema type filters, `YIELD`, `WHERE`, `RETURN`, sorting, and pagination over exposed metadata | schema metadata | executable subset | administration API test, Neo4j schema fixture interoperability test |
| `SHOW PROCEDURES` | yes | yes | yes | procedure catalog | executable subset | administration API test |
| `SHOW SUPPORTED PRIVILEGES` | yes | yes | yes | static privilege catalog | executable subset | administration API test |
| `SHOW SERVERS` | yes | yes | yes | embedded server descriptor | executable subset | administration API test |
| `SHOW CURRENT USER` | yes | yes | yes | embedded anonymous identity | executable subset | administration API test |
| `SHOW TRANSACTIONS` | yes | yes | empty embedded transaction registry | no transaction registry | executable subset | administration API test |
| `SHOW ALIASES` | yes | yes | empty embedded alias registry | alias manager unavailable | executable subset | administration API test |
| `SHOW USERS` / `SHOW ROLES` | yes | yes | empty embedded security registry | security manager unavailable | executable subset | administration API test |
| `SHOW USERS WITH AUTH` | yes | yes | empty embedded authentication registry | authentication manager unavailable | executable subset | administration API test |
| `SHOW SETTINGS` | yes | yes | empty embedded settings registry | DBMS settings registry unavailable | executable subset | administration API test |
| `SHOW PRIVILEGES` | yes | yes | empty embedded privilege registry | authorization manager unavailable | executable subset | administration API test |
| other administration commands | yes | boundary | no | none | unsupported | stable administration capability error |
| query blocks | yes | yes | supported standalone block form | row/query executor | executable subset | query block parser/API tests |

## Status vocabulary

- `executable` means parser, plan, executor, backend, and public API coverage exist for the listed boundary.
- `executable subset` means the listed form executes, while related syntax remains outside the boundary.
- `partial` means the construct is represented and some execution paths are covered.
- `unsupported` means the construct has an explicit parser, planner, or backend diagnostic.

Rows must be updated together with tests and the support documents. A feature
must not be promoted to `executable` when its Neo4j fixture comparison is still
missing for a backend-sensitive behavior.
