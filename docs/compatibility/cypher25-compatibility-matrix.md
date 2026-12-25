# Cypher 25 Compatibility Matrix

This matrix is the boundary record for the Cypher 25 implementation. `status`
records the highest verified layer. `backend` identifies the littlegraph
backend boundary, and `reference` points to the local compatibility oracle or
test coverage.

The matrix inputs are pinned in [cypher25-version-manifest.toml](cypher25-version-manifest.toml).

| Construct | Parser | Semantic/plan | Execution | Backend | Status | Reference |
| --- | --- | --- | --- | --- | --- | --- |
| `LET` | yes | yes | sequential bindings with redeclaration and aggregate checks | record backend | executable | `let_bindings_enforce_cypher25_scope_rules`; binding order within a clause follows this plan |
| `USE` | yes | yes | static expression evaluation with embedded `neo4j` selection | graph selection | executable subset | `api::transaction_option_tests::use_embedded_graph_executes_through_public_api` |
| `WHEN` / `ELSE` | yes | yes | per-row branches with named output alignment and node or bound-relationship `CREATE`/`INSERT`/`MERGE`, `ON CREATE`/`ON MATCH` actions, variable and multi-variable `DELETE`, multi-item `SET`/`REMOVE`, and ordered `FOREACH` with `CREATE`, `INSERT`, `SET` and `REMOVE` | row executor / record writer | partial | Neo4j `GQL_42N3A_IncompatibleConditionalQueryTest`, `conditional_branches_enforce_column_and_scope_semantics`, `conditional_node_writes_share_the_statement_transaction`, `conditional_relationship_create_uses_outer_node_bindings`, `conditional_relationship_create_returns_created_relationship`, `conditional_relationship_create_rolls_back_with_the_transaction`, `conditional_relationship_insert_returns_created_relationship`, `conditional_node_insert_returns_created_node`, `conditional_node_insert_rolls_back_with_the_transaction`, `conditional_node_create_returns_created_node`, `conditional_node_create_rolls_back_with_the_transaction`, `conditional_multi_relationship_create_returns_each_relationship`, `conditional_multi_relationship_insert_returns_each_relationship`, `conditional_delete_updates_selected_rows_and_rolls_back_on_failure`, `conditional_delete_removes_multiple_bound_nodes`, `conditional_delete_removes_multiple_bound_relationships`, `conditional_delete_removes_mixed_node_and_relationship_bindings`, `conditional_set_updates_selected_graph_entities`, `conditional_set_applies_multiple_items_per_branch`, `conditional_set_applies_multiple_labels_and_properties`, `conditional_set_updates_relationship_properties`, `conditional_set_replaces_relationship_properties_with_a_map`, `conditional_set_replaces_node_properties_with_a_map`, `conditional_set_merges_node_properties_with_a_map`, `conditional_set_merges_relationship_properties_with_a_map`, `conditional_map_set_rolls_back_with_the_transaction`, `conditional_remove_updates_relationship_properties`, `conditional_remove_updates_selected_graph_entities`, `conditional_remove_applies_multiple_items_per_branch`, `conditional_remove_applies_multiple_labels_and_properties`, `conditional_foreach_applies_set_items_per_list_value`, `conditional_foreach_applies_multiple_set_items`, `conditional_foreach_rolls_back_with_the_transaction`, `conditional_foreach_updates_relationship_properties`, `conditional_foreach_links_local_nodes`, `conditional_foreach_inserts_local_nodes`, `conditional_foreach_orders_remove_and_set`, `conditional_foreach_merges_relationship_properties_with_a_map`, `conditional_merge_creates_or_matches_a_node`, `conditional_merge_creates_or_matches_a_relationship`, `conditional_merge_applies_on_create_and_on_match_actions`, `conditional_relationship_merge_applies_on_create_and_on_match_actions`, `conditional_merge_writes_roll_back_with_the_transaction`, `conditional_merge_returns_merged_node_projection`, `conditional_merge_actions_apply_multiple_set_items`, `conditional_relationship_merge_actions_apply_multiple_set_items`, `conditional_relationship_merge_returns_relationship_projection` |
| `NEXT` | yes | yes | chained row propagation, branch column exports, and write procedure inputs | row executor | partial | `conditional_branches_enforce_column_and_scope_semantics`, `next_write_procedures_receive_union_inputs_and_rollback`, `next_write_procedure_finish_respects_filtered_and_empty_inputs`, `read_only_transactions_check_nested_write_procedures` |
| `FINISH` | yes | yes | yes | record backend | executable | `finish_terminates_query_with_empty_result` |
| `UNION` / `UNION ALL` | yes | yes | read branches feeding read or write segments through `NEXT` | row executor | partial | parser/API union tests, `union_next_dispatches_writes_after_distinct_and_all` |
| `CALL { ... }` | yes | yes | ordinary and optional scopes with duplicate output validation | procedure/query executor | partial | `subquery_outputs_and_transaction_options_are_validated` |
| `CALL ... IN TRANSACTIONS` | yes | yes | per-row execution, sequential and concurrent write batches with independent commits, concurrent reads, error and status handling, explicit `DISJOINT BY` keys, and automatic disjoint keys derived from imported variables | transaction executor | partial | Neo4j `CallInTransactionSemanticAnalysisTest`, `transaction_batches_keep_outer_rows_and_publish_only_successful_writes`, `concurrent_transaction_subquery_writes_commit_disjoint_batches`, `transaction_disjoint_waves_track_each_expression_key`, `transaction_disjoint_auto_uses_imported_variables` |
| `EXISTS { ... }` | yes | yes | supported read query form, correlated and nested | row executor | partial | `subquery_expressions_execute_supported_read_queries` |
| `COUNT { ... }` | yes | yes | supported read query form, correlated and nested | row executor | partial | `subquery_expressions_execute_supported_read_queries` |
| `LOAD CSV` local file / HTTP URL | yes | yes | list rows and header maps | filesystem / HTTP reader | executable subset | local and HTTP API tests, `write_procedure_uses_csv_rows_for_arguments_and_projection` |
| `LOAD CSV` HTTPS URL | yes | yes | TLS 1.2+ client with webpki root certificates | filesystem / TLS HTTP reader | executable subset | HTTPS reader implementation and regression coverage |
| `START` `ALL` / numeric IDs | yes | yes | nodes and relationships | record lookup | executable | `start_node_id_lookup_executes_through_public_api` |
| simple quantified relationship groups | yes | yes | normalized variable-length matcher with bounds, `+`/`*`, direction, and anonymous patterns | record matcher | executable subset | `quantified_path_pattern_executes_through_public_api`, `quoted_and_commented_path_syntax_is_not_rewritten` |
| repeatable elements with independent bindings | yes for simple fixed patterns | yes | simple fixed one-hop patterns use the shared matcher | record matcher | executable subset | `normalizes_simple_repeatable_elements_patterns`, `repeatable_elements_simple_pattern_executes_through_public_api` |
| variable-length paths | yes | yes | supported forms | record matcher | partial | parser/executor path tests |
| pattern predicates | yes | yes | multi-hop and supported variable-length forms | shared record matcher | executable subset | pattern predicate API tests |
| scalar/collection expressions | yes | yes | supported scalar, collection, map, list, pattern-comprehension, and map-bound projection subset | value executor | executable subset | expression parser/executor tests, `pattern_comprehension_projects_matched_path_values` |
| temporal/spatial/vector constructors | yes | yes | tagged value-map construction | query value executor | executable subset | temporal/spatial/vector API test |
| `INSERT` | yes | yes | create-like materialization | create backend | executable subset | insert API tests |
| `REPLACE` | yes | yes | standalone create-like materialization, matched node replacement, and matched relationship property replacement when the relationship type is retained | record writer | executable subset | replace API tests, `matched_replace_replaces_node_properties_and_labels`, `matched_replace_replaces_relationship_type_and_properties`, `matched_relationship_replace_rejects_type_changes_before_mutation`, `matched_relationship_replace_rolls_back_with_the_transaction`; the Neo4j 2026.11.0 Cypher 25 grammar has no graph-pattern `REPLACE` clause |
| `REMOVE` | yes | yes | matched properties and labels, including quoted identifiers | record writer | executable subset | `parses_remove_targets_using_the_dependency_ast`, storage write tests |
| multiple standalone write clauses | yes | yes | ordered atomic execution for independent `CREATE`, `INSERT`, `REPLACE`, `SET`, `REMOVE`, `DELETE`, and `FOREACH` statements | record writer transaction | executable subset | `consecutive_create_writes_are_atomic` |
| schema index syntax | yes | yes | named range indexes with existence modifiers | schema mutation hook | executable subset | schema dispatch and reopen tests |
| schema physical mutation | yes | yes | non-unique range indexes with create/drop, rollback, and same-transaction metadata visibility; existence constraint map codec and stable parser boundary | Neo4j record schema writer | executable subset | schema command reopen, rollback, visibility, and schema codec/parser tests |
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
