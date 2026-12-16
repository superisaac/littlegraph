# Neo4j Built-in Procedures Implementation Plan

> Status: implementation started on 2026-08-05. The first vertical slice is
> executable: `db.ping()` is parsed, planned, and executed with `YIELD`, aliases,
> `YIELD WHERE`, and downstream `RETURN`. Its independently captured Neo4j
> golden now matches; broader CALL clause composition remains a language-level
> limitation.
> Token-reading procedures are also executable as of Checkpoint 2.
> Derived node and relationship property-schema procedures are executable as
> of Checkpoint 3.
> Data-derived schema visualization is executable as of Checkpoint 4.
> Persistent database information is executable as of Checkpoint 5.
> Transactional token-creation procedures are executable as of Checkpoint 6.
> Read-only schema-rule decoding and visualization index/constraint metadata
> are executable as of Checkpoint 7.
> The frozen community built-in inventory is explicitly classified as
> executable or known-deferred as of Checkpoint 8.
> The shared procedure invocation contract is hardened as of Checkpoint 9.
> READ procedure placement after either supported `WITH` scope is executable as
> of Checkpoint 10.
> Executable READ procedures have exact standard and aligned Neo4j-generated
> storage-fixture coverage as of Checkpoint 11.
> Independently captured Neo4j procedure-output goldens are compared as of
> Checkpoint 12.
> Schema-only label and relationship-type visibility matches Neo4j as of
> Checkpoint 13.
> Transactional token writes and void result shape pass Neo4j-process reopen
> verification as of Checkpoint 14.
> Physical property type fidelity for both derived schema procedures matches
> Neo4j as of Checkpoint 15.
> Schema visualization metadata is fully covered and supported as of
> Checkpoint 16.
> The executable built-in set is fully classified as supported as of
> Checkpoint 17; `db.info` uses the database directory name as its embedded
> mount context and Neo4j's default UTC database timezone.
> Materialized schema-procedure results have an explicit per-query memory
> boundary as of Checkpoint 18.
> READ calls may be followed directly by `UNWIND` and `MATCH` as of Checkpoint
> 19.
> Initial-stage WRITE calls execute once per incoming `MATCH` or `UNWIND` row
> as of Checkpoint 20.
> WRITE calls may execute after either supported `WITH` scope as of Checkpoint
> 21.
> Neo4j-process rejection goldens cover invalid READ procedure calls as of
> Checkpoint 22.

## Implementation Progress

Baseline:

- Target behavior: Neo4j Cypher 5.
- Neo4j vendor revision: `eccd584a64d468af3daeab421478fe78567c518f`.
- Signature source for `db.ping`: `BuiltInProcedures.ping()` at that revision.
- Neo4j signature: `db.ping() :: (success :: BOOLEAN NOT NULL)`, mode `READ`.
- Token procedure signatures from `BuiltInProcedures`: `db.labels() ::
  (label :: STRING NOT NULL)`, `db.relationshipTypes() :: (relationshipType ::
  STRING NOT NULL)`, and `db.propertyKeys() :: (propertyKey :: STRING NOT
  NULL)`, all mode `READ`.
- Cypher 5 property-schema signatures from `BuiltInProcedures`,
  `NodePropertySchemaInfoResult`, and `RelationshipPropertySchemaInfoResult`:
  `db.schema.nodeTypeProperties() :: (nodeType, nodeLabels, propertyName,
  propertyTypes, mandatory)` and `db.schema.relTypeProperties() :: (relType,
  propertyName, propertyTypes, mandatory)`, mode `READ`; `propertyName` and
  `propertyTypes` are nullable.
- Visualization signature from `BuiltInProcedures` and
  `SchemaProcedure.GraphResult`: `db.schema.visualization() :: (nodes ::
  LIST<NODE>, relationships :: LIST<RELATIONSHIP>)`, mode `READ`.
- Database-information signature from `BuiltInProcedures.DatabaseInfo`:
  `db.info() :: (id :: STRING, name :: STRING, creationDate :: STRING)`, mode
  `READ`. Its ID algorithm is defined by `StoreIdDecodeUtils.decodeId`.
- Token-creation signatures from `TokenProcedures`: `db.createLabel(newLabel
  :: STRING)`, `db.createRelationshipType(newRelationshipType :: STRING)`, and
  `db.createProperty(newProperty :: STRING)`, all mode `WRITE` with no output
  fields.
- Schema-rule encoding and descriptions follow `SchemaRuleMapifier`,
  `SchemaRecordFormat`, and `SchemaUserDescription` at the frozen vendor
  revision.

Checkpoint 1 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 0: baseline | Partial | Revision and Cypher version are frozen; the complete vendor inventory and Neo4j golden fixtures are still pending. |
| Step 1: AST/parser | Partial | Namespaced calls, arguments, yields, aliases, predicates, and standalone calls are represented independently from `CallSubquery`. Calls in the initial scope and calls followed by `WITH`/`RETURN` are accepted. Calls after `WITH`, and `MATCH`/`UNWIND` immediately after a call, remain explicit unsupported-ordering errors. |
| Step 2: registry | Partial | Immutable signatures, modes, argument/output types, deferred lookup, and structured call errors exist. `db.ping` is registered. Static literal and runtime argument checks, yield validation, duplicate aliases, and variable collisions are covered. The complete compatibility inventory and default-argument coverage remain pending. |
| Step 3: execution | Partial | A procedure operator invokes once per input row, merges yielded values, evaluates `YIELD WHERE`, and checks query control while consuming results. Standalone implicit output and downstream `RETURN` work. General clause-stage placement and record-limit tests remain pending. |
| Step 4: modes/transactions | Partial | `READ` mode is validated and uses the existing controlled read view. Write, schema, and DBMS modes are rejected before execution; full statement classification is pending. |

Checkpoint 2 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 4: modes/transactions | Partial | Public `Graph::query`, explicit `Transaction::query`, transaction-local reads, commit, and read-only reopen are covered for read procedures. Write-mode classification remains pending. |
| Step 5: storage APIs | Complete | `StorageInterface` now exposes visible relationship IDs and label, relationship-type, and property-key catalogs. Read-only, writable transaction, controlled-storage, empty, and cancellation test implementations are wired. Tests distinguish unused tokens and transaction-local entity deletion. |
| Step 6: token readers | Partial | `db.labels`, `db.relationshipTypes`, and `db.propertyKeys` are executable. In-use label/type filtering and all-token property-key behavior are unit tested; public API tests cover empty stores, transaction-local creates/deletes, savepoint restoration, commit, and read-only reopen. Normalized Neo4j fixture comparison remains pending. |

Checkpoint 3 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 7: property schema | Partial | `db.schema.nodeTypeProperties` and `db.schema.relTypeProperties` are executable with the Cypher 5 output shape. Tests cover exact label-combination grouping, sorted node labels, empty-property groups, mixed types, missing properties, mandatory flags, transaction-local creates/deletes, and public result columns. Neo4j fixture comparison and a read-side memory budget for materialized grouping remain pending. |
| Step 7: type fidelity | Partial | Writable littlegraph values map to Neo4j `Long`, `Double`, `String`, `Boolean`, and homogeneous array names. At this checkpoint, `Value::Integer` and `Value::List` did not retain narrow numeric or concrete empty-array physical types decoded from an external store. The record-level metadata path added in Checkpoint 15 subsequently resolved this limitation. |

Checkpoint 4 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 8: schema visualization | Partial | `db.schema.visualization` returns one row containing virtual node and relationship lists. It creates one negative-ID virtual node per data-in-use label, derives possible start/end labels per relationship type, builds their Cartesian product, and returns two empty lists for an empty graph. Multi-label endpoints, isolated labels, endpoint references, transaction-local deletion, and public result columns are tested. |
| Step 8: schema metadata | Planned | At this checkpoint, virtual node `indexes` and `constraints` properties were empty lists. Step 11 decoding and visualization metadata were subsequently implemented in Checkpoint 7. |

Checkpoint 5 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 9: metadata decoding | Complete | The Neo4j metadata store reader now retains StoreId creation time and the persistent external store UUID for standard and aligned record stores. Newly initialized stores write a real creation timestamp and external UUID; legacy littlegraph stores with unused UUID slots retain their stable zero UUID identity. |
| Step 9: `db.info` | Partial | `db.info` returns Neo4j's three-column shape. `id` is the uppercase SHA-256 digest of the canonical external-store UUID string, and `creationDate` uses ISO offset date-time formatting in UTC, Neo4j's default database timezone. Read-only/writable calls, reopen stability, copied-store identity, and standard/aligned metadata decoding are tested. Independent golden comparison was added in Checkpoint 12. |
| Step 9: embedded naming | Complete | littlegraph has no DBMS database catalog, so `name` is the final component of the opened database directory. Copying the same store to a differently named directory preserves `id` and `creationDate` but changes `name`. Neo4j instead obtains the name from the mounted database context. |

Checkpoint 6 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 4: write modes | Partial | Procedure mode now participates in automatic transaction classification. WRITE handlers receive `WritableStorage`; read-only graphs reject them. A query containing only WRITE procedures is supported, while mixing READ and WRITE procedures in one query remains explicitly unsupported. |
| Step 10: storage APIs | Complete | `WritableStorage` exposes idempotent ensure-label, ensure-relationship-type, and ensure-property-key operations. Standalone token mutations refresh the physical write set, capture before-images, participate in workspace accounting, and use the existing token/name ID allocation and reuse paths. |
| Step 10: token creation | Partial | `db.createLabel`, `db.createRelationshipType`, and `db.createProperty` are executable with Neo4j's names, modes, argument names, and void output shape. Tests cover literals, parameters, missing/null/wrong-type/empty names, idempotency, automatic commit, read-only rejection, explicit savepoint restoration, reopen, same-store conflicts, disjoint-store rebase, and injected pre-marker commit failure recovery. Neo4j-process reopen verification was subsequently completed in Checkpoint 14. |
| Step 10: reader visibility | Complete | A public property token created without an entity appears immediately in `db.propertyKeys`, which lists all public property-key tokens. Standalone label and relationship-type tokens do not appear in the current data-in-use `db.labels` and `db.relationshipTypes` results. |

Checkpoint 7 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 11: schema-rule decoding | Partial | Read-only standard and aligned stores now decode active 8-byte schema records and their ordinary property-record chains. INDEX rules and all six current `SchemaRuleMapifier` constraint kinds are represented independently from procedure output. Entity, matching, index, graph-dependence, endpoint, and property-type enum values are validated; required rule fields and token IDs fail with record-specific errors. Real fixtures currently cover composite RANGE indexes and node property uniqueness, while the other rule kinds have parser-level coverage. |
| Step 11: property-type fidelity | Complete | Scalar, list, temporal, spatial, and vector constraint serializations are validated and converted to Neo4j's `PropertyTypeSet.userDescription()` forms, including `LIST<... NOT NULL>` and bounded `VECTOR<...>(dimensions)` descriptions. |
| Step 8: visualization metadata | Partial | In-use virtual label nodes now contain comma-joined property names for non-unique indexes and Neo4j-shaped constraint user descriptions. Unique backing indexes are excluded from the `indexes` property. At this checkpoint, generated Neo4j standard and aligned fixtures passed for a composite index and uniqueness constraint. Broader metadata coverage and complete normalized comparison were subsequently completed in Checkpoint 16. |
| Step 11: writable policy | Complete | Writable opening continues to reject every active schema rule with `UnsupportedWritableStore`; decoding metadata does not imply index or constraint maintenance support. Empty initialized stores still create exactly one required schema store. |
| Fixture tooling | Complete | The Neo4j fixture generator can optionally create a composite `Person(name, age)` RANGE index and a `Person.email` uniqueness constraint, wait for population, and provide the store to the ignored `reads_schema_rules_for_visualization` interoperability test through `NEO4J_SCHEMA_FIXTURE`. |

Checkpoint 8 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 12: service reassessment | Complete | Every procedure in the frozen `BuiltInProcedures`, `TokenProcedures`, `FulltextProcedures`, `VectorIndexProcedures`, and `BuiltInDbmsProcedures` scope is now either executable or recognized as deferred. Index lifecycle, sampling, full-text, vector, DBMS, transaction-metadata, query-cache, upgrade, connection, capability, and internal-metrics operations have no faithful embedded equivalent with the current subsystems. |
| Step 12: deferred registry | Complete | Twenty-nine unavailable built-in names return `DeferredProcedure` with a subsystem-specific reason. They are not promoted to successful no-ops, and names outside the frozen community inventory still return `UnknownProcedure`. A registry test enforces unique names, non-empty reasons, exact error propagation, and representative coverage of every family. |
| Step 13: user documentation | Partial | `docs/neo4j-procedures.md` now publishes the executable/deferred matrix and compatibility limits. The stale claim that all procedure calls are unsupported was replaced with the then-current initial-stage placement rules, subsequently expanded in Checkpoint 10; `CALL { ... }` remains a distinct unsupported subquery form. Full Neo4j golden coverage is still pending. |

Checkpoint 9 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 13: argument contract | Complete | READ and WRITE execution now share one runtime argument resolver. It evaluates row expressions and parameters, applies declared defaults, and enforces nullability and value types after evaluation. Focused tests cover a defaulted integer argument plus valid and invalid runtime parameter values. |
| Step 13: output contract | Complete | Every handler row must contain every declared output with the declared nullability and type, and may not contain undeclared fields. Missing, null, wrong-type, and extra-field failures are covered independently from the built-in handlers. |
| Step 13: multiple input rows | Complete | `UNWIND [1, 2] AS n CALL db.ping() YIELD success AS ok WHERE ok = true RETURN n, ok` invokes the handler once per input row and preserves both rows through yield aliasing and filtering. |
| Step 13: cancellation | Partial | The executor checks query control before each invocation and consumed handler row, while catalog and schema handlers check during storage scans. A deterministic cancellation test now interrupts `db.labels()` during its node catalog scan. Read-side memory accounting for materialized schema summaries and visualization remains pending. |

Checkpoint 10 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 1: clause placement | Partial | The AST and parser now retain separate procedure stages for the initial scope and the scopes after each of the two supported `WITH` clauses. `YIELD` bindings from a call participate in the next `WITH`, later procedure arguments, and final `RETURN` validation. Direct post-call `MATCH` and `UNWIND` support was subsequently added in Checkpoint 19; arbitrary clause interleaving remains unsupported. |
| Step 2: scoped planning | Complete | Each procedure stage is planned against the variables visible at that exact point. A planner validation path that previously recomputed `WITH` bindings without procedure yields was corrected. Duplicate bindings, unknown yields, predicates, and return scope use the same validation at all three stages. |
| Step 3: scoped execution | Complete | READ handlers execute once per incoming row after either supported `WITH`. End-to-end tests cover the first and second `WITH` scopes, carry a yielded value through the second projection, invoke another procedure with an alias, and return all bindings through both executor and public API paths. |
| Step 4: post-`WITH` write policy | Partial | At this checkpoint, WRITE procedure calls after `WITH` were rejected explicitly by the planner. Row-driven initial invocation was subsequently implemented in Checkpoint 20, and WRITE calls after either supported `WITH` scope were added in Checkpoint 21. |
| Step 13: read resource boundary | Planned | `TransactionOptions.max_workspace_bytes` limits retained writable snapshot, patch, spill, and savepoint state. Reusing it as a query-memory limit would change its public contract; the separate query-memory budget was subsequently implemented in Checkpoint 18. |

Checkpoint 11 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 13: READ fixture coverage | Partial | The ignored `reads_builtin_procedures_from_real_fixture` interoperability test exercises `db.ping`, all three token readers, both property-schema readers, data-derived `db.schema.visualization`, and `db.info` against databases created by the frozen Neo4j fixture generator. Exact columns, rows, scalar/list types, mandatory flags, token order, virtual-node metadata, relationship endpoints, and relationship properties are checked. Only virtual IDs and the property-schema row order are normalized. Independent Neo4j goldens were added in Checkpoint 12. |
| Step 13: record formats | Complete | Fresh standard and aligned fixtures generated from the same dataset pass the complete READ procedure test. The expected public property-key catalog excludes Neo4j's retained internal schema-rule tokens and includes every user property token, including `email`. |
| Step 9: real metadata | Partial | `db.info` is exercised on both real Neo4j record formats. The test validates its exact output shape, persistent-ID uppercase hexadecimal form, embedded directory name, RFC 3339 creation timestamp, and reopen stability. Direct Neo4j golden comparison was added in Checkpoint 12. |
| Fixture documentation | Complete | The fixture README identifies the READ procedure coverage and states the normalization boundary. |

Checkpoint 12 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 13: Neo4j goldens | Complete | `GenerateFixture` now executes all eight READ procedures through Neo4j `2026.11.0` before shutdown and writes a versioned `procedure-golden.json`. The Rust interoperability test reads that artifact and compares columns and normalized rows for standard and aligned stores. Visualization normalization removes only virtual IDs and represents endpoints by label; property-schema row order is sorted on both sides. |
| Step 6: internal tokens | Complete | Golden comparison showed that Neo4j's public `TokenRead` hides internal schema-rule property tokens. The record reader now decodes the token header's internal bit, retains internal names for schema-rule decoding, and excludes them from public label, relationship-type, and property-key catalogs. Record-level and real-fixture tests cover the distinction. |
| Step 9: database ID | Complete | Golden comparison showed that Neo4j's `Format.hexString` renders the SHA-256 database ID in uppercase. `db.info` and its unit and interoperability expectations now use the exact uppercase representation. |
| Step 7: fixture type boundary | Complete | The fixture now writes `index` and `since` as Java `long`, so its expected type is `Long`, within littlegraph's retained physical type model. Neo4j reports Java `int` properties as `Integer`; exact narrow-type support was subsequently added and independently verified in Checkpoint 15. |

Checkpoint 13 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 6: schema-used tokens | Complete | `db.labels` and `db.relationshipTypes` now implement Neo4j `TokenAccess.inUse` semantics by combining tokens used by visible data, indexes, and constraints. Schema descriptors remain the source of index/constraint usage, while public token catalogs continue to determine result order and hide internal tokens. Query control is checked while scanning every schema descriptor. |
| Step 6: schema fixture goldens | Complete | Schema fixtures now contain range indexes for a data-free `SchemaOnlyLabel` and `SCHEMA_ONLY_REL`. Neo4j goldens include both tokens even though no corresponding entity exists, and littlegraph matches the complete eight-procedure golden on fresh standard and aligned stores. The existing visualization behavior still excludes the data-free label because Neo4j's visualization separately requires a positive entity count. |
| Step 13: compatibility status | Complete | `db.labels` and `db.relationshipTypes` are promoted to `supported`; their data use, schema use, token order, internal-token filtering, transaction view, cancellation, and independent Neo4j golden coverage are now exercised. |

Checkpoint 14 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 10: Neo4j reopen | Complete | The ignored `creates_procedure_tokens_for_neo4j_reopen` test copies a real fixture, creates one unused label, relationship type, and property key through the three WRITE procedures, checks littlegraph reopen, and preserves the home through `NEO4J_TOKEN_OUTPUT`. `VerifyProcedureTokens` then opens that home through Neo4j and finds all three names through the public all-token transaction APIs. Fresh standard and aligned stores both pass. |
| Step 10: public visibility | Complete | Neo4j reopen confirms the unused label and relationship type exist physically but remain absent from `db.labels` and `db.relationshipTypes`; the unused property key appears in `db.propertyKeys`. This independently verifies the reader visibility contract from Checkpoint 6. |
| Step 3: void results | Complete | Vendor integration tests require standalone void procedures to have no result row. The WRITE path now returns empty columns and zero rows for a standalone token call instead of one empty record. An explicit downstream `RETURN` still receives the preserved input row and produces its projection. Rust and Neo4j-process tests cover both shapes. |
| Step 13: compatibility status | Complete | `db.createLabel`, `db.createRelationshipType`, and `db.createProperty` are promoted to `supported`. Signatures, arguments, modes, read-only rejection, idempotency, auto-commit, explicit transactions, savepoints, rollback, conflict handling, crash recovery, physical format, public visibility, and Neo4j reopen are covered. WRITE calls after `WITH` remain a documented language-level composition limitation. |

Checkpoint 15 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 7: physical type metadata | Complete | `StorageInterface` can expose an entity property's physical Neo4j type without changing its query `Value`. `Neo4jStorage` derives scalar and inline-array names from property blocks and retains dynamic-array component tags while loading the property store. Writable storage delegates through the same catalog, with canonical types recorded for new dynamic arrays. |
| Step 7: type fixture | Complete | The independent Java fixture now includes `Byte`, `Short`, `Integer`, `Long`, `Float`, `Double`, `Char`, `Boolean`, and `String` scalars or arrays. Narrow arrays are large enough to require dynamic records. Complete procedure goldens pass on fresh standard and aligned stores without type normalization. Dynamic array headers also preserve concrete empty-array component types. |
| Step 13: compatibility status | Complete | `db.schema.nodeTypeProperties` and `db.schema.relTypeProperties` are promoted to `supported`. Cypher 5 columns, grouping, mandatory flags, mixed types, all property encodings supported by littlegraph, transaction visibility, cancellation, and independent Neo4j goldens are covered. |

Checkpoint 16 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 8: Community schema golden | Complete | Schema-enabled standard and aligned fixtures now contain composite range, text, point, and full-text label indexes, a single-property uniqueness constraint, and a composite uniqueness constraint. The complete virtual graph and all metadata strings match independently captured Neo4j output. |
| Step 8: metadata ordering | Complete | Neo4j's schema iterators do not define index or constraint ordering. Golden normalization now sorts only the virtual-node `indexes` and `constraints` string lists on both sides; node and relationship order and virtual IDs retain their existing documented normalization. No metadata content is discarded. |
| Step 8: edition-gated constraints | Complete | Neo4j Community rejects key, existence, property-type, relationship endpoint-label, and node required-label constraint creation. Decoder tests cover their record maps, and formatter tests compare all six decoded constraint kinds with the frozen vendor `SchemaUserDescription` contract, including composite properties, owned indexes, property-type sets, escaping, and enforced labels. |
| Step 13: compatibility status | Complete | `db.schema.visualization` is promoted to `supported`. Empty and populated graphs, label/relationship Cartesian products, virtual endpoints, schema-only tokens, every Community label-index kind, composite uniqueness, all decoded constraint descriptions, cancellation, and normalized independent standard/aligned Neo4j goldens are covered. |

Checkpoint 17 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 9: embedded database context | Complete | Neo4j obtains `db.info.name` from its mounted database context, which is outside the record store. littlegraph has no DBMS catalog, so the final database-directory component is the defined embedded mount name. Copying a store preserves its persistent ID and creation time while changing that context name. |
| Step 9: time context | Complete | Neo4j formats the store creation instant in `db.temporal.timezone`, whose default is UTC. littlegraph implements that default context and emits the same ISO offset date-time string. Non-default DBMS timezone configuration remains outside the embedded API rather than a procedure fidelity gap. |
| Step 13: compatibility status | Complete | `db.info` is promoted to `supported`. Its signature, uppercase persistent ID, embedded database name, creation instant, default timezone, read-only/writable behavior, reopen and copy semantics, and independent standard/aligned Neo4j goldens are covered. All executable procedures are now supported; service-dependent procedures remain explicitly deferred. |

Checkpoint 18 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 13: query-memory contract | Complete | `TransactionOptions.max_query_memory_bytes` is a separate per-query limit and does not change `max_workspace_bytes`, which continues to cover writable transaction state. Controlled storage charges through the same transaction resource-limit path used by deadlines and cancellation. |
| Step 13: schema materialization | Complete | Node and relationship property-schema procedures charge their grouped property summaries and every materialized output row. Schema visualization recursively charges its materialized virtual-node and relationship graph through the existing `Value` heap estimator. Arithmetic overflow and configured-limit breaches return `TransactionErrorKind::ResourceLimit`. |
| Step 13: failure semantics | Complete | A focused public transaction test verifies unlimited execution, deterministic rejection at a zero-byte query limit, rollback-only propagation with the resource-limit kind, and explicit rollback availability. |

Checkpoint 19 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 1: post-procedure clauses | Complete | Each of the initial, first-`WITH`, and second-`WITH` scopes now retains a post-procedure stage containing `UNWIND` clauses followed by `MATCH` clauses. Yielded values and new bindings flow into the next projection and final `RETURN` validation without clause reordering. |
| Step 2: ordering validation | Complete | The planner validates post-call unwind expressions, match bindings and predicates at their actual scope. A later procedure call after the post-procedure stage remains an explicit unsupported-ordering error instead of being moved before those clauses. |
| Step 3: scoped execution | Complete | The executor applies post-call unwinds and matches after consuming procedure rows. Tests cover initial and post-`WITH` row multiplication, parser placement, planner bindings, and a public explicit-transaction query that matches a stored node after `db.ping`. |

Checkpoint 20 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 4: WRITE input rows | Complete | The executor now evaluates the initial match/unwind pipeline before invoking WRITE procedures. Arguments are resolved against every actual input row instead of an empty synthetic row, and consecutive WRITE calls retain clause order. Empty input produces no side effects. |
| Step 10: row-driven token creation | Complete | `db.createLabel`, `db.createRelationshipType`, and `db.createProperty` can consume variables and property expressions bound by preceding initial-stage `UNWIND` and `MATCH` clauses. Handlers still use the existing transaction-local token allocator and write set. |
| Step 13: transactional coverage | Complete | A public API test creates two property tokens from two unwind rows, creates another from a matched node property, verifies projected input rows and token visibility, and proves that rolling back a multi-row explicit-transaction batch removes every token in that batch. |

Checkpoint 21 (2026-08-05):

| Area | State | Notes |
| --- | --- | --- |
| Step 4: scoped WRITE calls | Complete | A query may contain one WRITE procedure stage at the initial scope or after either of the two supported `WITH` clauses. The executor evaluates the immutable row prefix, invokes the void transactional handlers per row, removes that stage, and executes the remaining projection pipeline. |
| Step 4: mode safety | Complete | Queries mixing READ and WRITE procedures, or placing WRITE procedures in more than one scope, are rejected before any handler runs. This preserves deterministic mutation boundaries without requiring mutable handlers inside the READ executor. |
| Step 10: transaction semantics | Complete | Public tests cover multi-row token creation after the first and second `WITH`, explicit rollback after a post-`WITH` batch, projected input rows, token visibility, and absence of artifacts from rejected mixed-mode and multi-stage queries. |

Checkpoint 22 (2026-08-06):

| Area | State | Notes |
| --- | --- | --- |
| Step 13: rejection golden | Complete | `procedure-golden.json` version 2 records six queries that the frozen Neo4j process must reject: excessive arguments for `db.ping` and `db.labels`, an unknown yield, a duplicate yield binding, a case-mismatched name, and an unknown procedure. Fixture generation fails if Neo4j accepts any case. |
| Step 13: interoperability comparison | Complete | The Rust golden reader accepts versions 1 and 2. For version 2 it requires all six named rejection cases and verifies that littlegraph rejects each query; version 1 remains readable but does not claim rejection coverage. |
| Fixture verification | Complete | Fresh standard and aligned Neo4j fixtures produced version 2 goldens, and `reads_builtin_procedures_from_real_fixture` passed against both. Maven compilation and real Neo4j execution cover the Java capture path. |

Current compatibility inventory:

| Procedure | State | Evidence or blocker |
| --- | --- | --- |
| `db.ping()` | Supported | Exact output matches independently captured Neo4j standard/aligned goldens through the shared validated READ pipeline. |
| `db.labels()` | Supported | Exact data- and schema-in-use token-order output matches independent Neo4j standard/aligned goldens; transaction-local deletion, internal filtering, and cancellation are tested. |
| `db.relationshipTypes()` | Supported | Exact data- and schema-in-use token-order output matches independent Neo4j standard/aligned goldens; transaction-local deletion and internal filtering are tested. |
| `db.propertyKeys()` | Supported | Exact public all-token output matches independent Neo4j standard/aligned goldens, including unused user tokens and excluding internal schema tokens. |
| `db.schema.nodeTypeProperties()` | Supported | Cypher 5 fields, label-combination grouping, physical scalar/array types, empty-array component types, mandatory flags, and transaction visibility match independent standard/aligned Neo4j goldens. |
| `db.schema.relTypeProperties()` | Supported | Relationship-type grouping, physical scalar/array types, empty-property rows, mandatory flags, and transaction visibility match independent standard/aligned Neo4j goldens. |
| `db.schema.visualization()` | Supported | The complete data-derived virtual graph, metadata fields, relationship Cartesian products, endpoints, range/text/point/full-text indexes, and Community uniqueness constraints match normalized independent standard/aligned Neo4j goldens. Edition-gated constraint maps and descriptions have parser and frozen-vendor-string coverage. Schema-only labels with zero nodes are intentionally excluded, matching Neo4j's count check. |
| `db.info()` | Supported | Persistent external-store identity, uppercase ID, embedded mount name, and UTC-default creation time match independent standard/aligned Neo4j goldens. |
| `db.createLabel(name)` | Supported | Idempotent transactional token/name allocation, rollback, conflict, recovery, void output, reader visibility, standard/aligned encoding, and Neo4j-process reopen are tested. |
| `db.createRelationshipType(name)` | Supported | The shared transactional token path and its relationship-type store encoding pass standard/aligned Neo4j-process reopen. |
| `db.createProperty(name)` | Supported | Transactional allocation, public all-token visibility, savepoint, conflict, injected commit failure, standard/aligned encoding, and Neo4j-process reopen are tested. |
| `db.awaitIndex`, `db.awaitIndexes` | Deferred | No online index population service. |
| `db.resampleIndex`, `db.resampleOutdatedIndexes` | Deferred | No index sampling service. |
| `db.prepareForReplanning` | Deferred | No plan cache or index sampling service. |
| `db.index.fulltext.*` | Deferred | No full-text provider or eventual-consistency refresh service. |
| `db.index.vector.*` | Deferred | No vector index population or search provider. |
| `db.create.setNodeVectorProperty`, `db.create.setVectorProperty`, `db.create.setRelationshipVectorProperty` | Deferred | `Value` and the writer do not retain or encode Neo4j vector values. |
| `tx.setMetaData`, `tx.getMetaData` | Deferred | No public transaction metadata contract. |
| DBMS, cache, upgrade, connection, capability, and internal-metrics procedures | Deferred | Embedded littlegraph has no Neo4j system database or corresponding online services. |

Verification for Checkpoints 1 through 22:

```text
cargo test -p littlegraph-core procedure --no-fail-fast
Checkpoint 1: 7 passed; 0 failed
Checkpoint 2: 9 passed; 0 failed
Checkpoint 3: 10 passed; 0 failed
Checkpoint 4: 11 passed; 0 failed
Checkpoint 5: 12 passed; 0 failed
Checkpoint 6: 17 passed; 0 failed
Checkpoint 7 schema filter: 10 passed; 0 failed; 1 ignored
Checkpoint 8 procedure filter: 18 passed; 0 failed
Checkpoint 9 procedure filter: 21 passed; 0 failed
Checkpoint 9 query-control filter: 14 passed; 0 failed
Checkpoint 10 procedure filter: 22 passed; 0 failed
Checkpoint 11 aligned READ fixture: 1 passed; 0 failed
Checkpoint 11 standard READ fixture: 1 passed; 0 failed
Checkpoint 12 aligned Neo4j golden: 1 passed; 0 failed
Checkpoint 12 standard Neo4j golden: 1 passed; 0 failed
Checkpoint 12 token record filter: 8 passed; 0 failed
Checkpoint 12 fixture generator: Maven compile passed
Checkpoint 13 aligned schema golden: 1 passed; 0 failed
Checkpoint 13 standard schema golden: 1 passed; 0 failed
Checkpoint 14 aligned littlegraph token write: 1 passed; 0 failed
Checkpoint 14 aligned Neo4j reopen: passed
Checkpoint 14 standard littlegraph token write: 1 passed; 0 failed
Checkpoint 14 standard Neo4j reopen: passed
Checkpoint 15 aligned physical-type golden: 1 passed; 0 failed
Checkpoint 15 standard physical-type golden: 1 passed; 0 failed
Checkpoint 16 procedure filter: 23 passed; 0 failed
Checkpoint 16 constraint-description unit: 1 passed; 0 failed
Checkpoint 16 aligned schema golden: 1 passed; 0 failed
Checkpoint 16 standard schema golden: 1 passed; 0 failed
Checkpoint 17 db.info unit: 1 passed; 0 failed
Checkpoint 18 query-memory unit: 1 passed; 0 failed
Checkpoint 19 procedure filter: 25 passed; 0 failed
Checkpoint 20 procedure filter: 26 passed; 0 failed
Checkpoint 21 procedure filter: 27 passed; 0 failed
Checkpoint 22 aligned rejection golden: 1 passed; 0 failed
Checkpoint 22 standard rejection golden: 1 passed; 0 failed
Checkpoint 22 fixture generator: Maven compile passed

cargo test --workspace --no-fail-fast
332 core tests, 20 CLI/integration tests, and 2 doc tests passed;
9 core tests and 14 external interoperability tests ignored as configured

NEO4J_SCHEMA_FIXTURE=<aligned-fixture> cargo test -p littlegraph-core \
  --test neo4j_storage_interop reads_schema_rules_for_visualization -- --ignored
1 passed; 0 failed

NEO4J_SCHEMA_FIXTURE=<standard-fixture> cargo test -p littlegraph-core \
  --test neo4j_storage_interop reads_schema_rules_for_visualization -- --ignored
1 passed; 0 failed
```

## 1. Purpose

This plan adds Neo4j-compatible built-in procedure calls to littlegraph in
small, independently testable steps. The first objective is a reusable `CALL`
runtime, followed by the built-in procedures that can be implemented correctly
over Neo4j record storage. Procedures that depend on an online index provider,
a DBMS server, authentication, clustering, or query management remain deferred
until those subsystems exist.

The Neo4j source under `vendors/neo4j` is the normative implementation
reference. In particular:

- `community/procedure/src/main/java/org/neo4j/procedure/builtin/BuiltInProcedures.java`
- `community/procedure/src/main/java/org/neo4j/procedure/builtin/SchemaProcedure.java`
- `community/procedure/src/main/java/org/neo4j/procedure/builtin/TokenProcedures.java`
- `community/procedure/src/main/java/org/neo4j/procedure/builtin/FulltextProcedures.java`
- `community/procedure/src/main/java/org/neo4j/procedure/builtin/VectorIndexProcedures.java`
- `community/procedure/src/main/java/org/neo4j/procedure/builtin/BuiltInDbmsProcedures.java`

Neo4j behavior, not the Java class structure, defines compatibility. Every
implemented procedure must record the Neo4j version or vendor revision used to
derive its signature and behavior.

## 2. Goals

1. Parse and execute namespaced `CALL` clauses without special-casing procedure
   names in the parser.
2. Support procedure arguments, default arguments, `YIELD`, aliases,
   `YIELD WHERE`, and downstream clauses such as `WITH` and `RETURN`.
3. Validate procedure signatures during planning and classify calls by mode:
   `READ`, `WRITE`, `SCHEMA`, or `DBMS`.
4. Make procedure reads observe the same snapshot and transaction-local changes
   as ordinary Cypher queries.
5. Route cancellation, deadlines, and resource limits through procedure
   execution.
6. Implement all built-in procedures whose semantics can be reproduced
   faithfully using littlegraph's supported storage capabilities.
7. Return explicit unsupported-procedure errors for known but deferred Neo4j
   procedures. Never return fabricated success for an unavailable subsystem.
8. Verify result columns, value types, nullability, ordering, side effects, and
   errors against Neo4j fixtures.

## 3. Non-goals

- User-defined Java procedures, APOC, plugin loading, and dynamic registration.
- Bolt procedure metadata or a Neo4j server protocol layer.
- Security filtering before littlegraph has users, roles, and access modes.
  Until then, procedure reads use unrestricted local-database visibility.
- Online index population, sampling, full-text search, vector search, cluster
  administration, connection management, or query termination.
- Pretending that an unsupported index or DBMS operation succeeded by making it
  a no-op.
- Implementing `CALL { ... }` subqueries as part of the procedure work. Procedure
  calls and subquery calls must have separate AST and planner types.

## 4. Initial Compatibility Tiers

### Tier 1: first supported release

These procedures are implementable from the current graph view or with narrow
storage-interface additions:

| Procedure | Mode | Required result |
| --- | --- | --- |
| `db.ping()` | `READ` | One row containing `success = true` |
| `db.labels()` | `READ` | Labels attached to visible, in-use nodes |
| `db.relationshipTypes()` | `READ` | Types attached to visible, in-use relationships |
| `db.propertyKeys()` | `READ` | All property-key tokens, including unused tokens |
| `db.schema.nodeTypeProperties()` | `READ` | Derived node property schema |
| `db.schema.relTypeProperties()` | `READ` | Derived relationship property schema |
| `db.schema.visualization()` | `READ` | One row containing virtual node and relationship lists |

`db.schema.visualization()` is not complete until label indexes and constraints
are decoded. An early milestone may expose the data-derived graph with empty
`indexes` and `constraints`, but it must be documented and tested as partial
compatibility.

### Tier 2: storage metadata and token writes

| Procedure | Mode | Dependency |
| --- | --- | --- |
| `db.info()` | `READ` | Store ID, database identity, and creation-time decoding |
| `db.createLabel(name)` | `WRITE` | Transactional token allocation without entity creation |
| `db.createRelationshipType(name)` | `WRITE` | Transactional token allocation without entity creation |
| `db.createProperty(name)` | `WRITE` | Transactional token allocation without entity creation |

### Tier 3: schema/index lifecycle

The following procedures remain blocked until littlegraph can decode and
operate the corresponding Neo4j schema/index metadata correctly:

- `db.awaitIndex`
- `db.awaitIndexes`
- `db.resampleIndex`
- `db.resampleOutdatedIndexes`
- `db.prepareForReplanning`

Offline record access does not have Neo4j's index-population and sampling
services. Each procedure requires a separate compatibility decision after an
index subsystem exists; it must not be implemented as a misleading no-op.

### Deferred families

These families are outside the initial implementation because their backing
subsystems do not exist in littlegraph:

- `db.index.fulltext.*`
- `db.index.vector.*`
- `db.create.setNodeVectorProperty` and related vector-property procedures
- DBMS configuration, capabilities, upgrade, connection, and query-management
  procedures
- transaction metadata procedures until a public metadata contract exists
- enterprise-only, clustered, sharded, or security-administration procedures

The compatibility matrix must list these names and their blockers so an unknown
procedure can be distinguished from a known deferred one.

## 5. Execution Model

### 5.1 Procedure signatures

Introduce a registry whose entries contain at least:

```rust,ignore
struct ProcedureSignature {
    name: &'static str,
    mode: ProcedureMode,
    arguments: &'static [ProcedureArgument],
    outputs: &'static [ProcedureOutput],
    description: &'static str,
    deprecated_by: Option<&'static str>,
}

enum ProcedureMode {
    Read,
    Write,
    Schema,
    Dbms,
}
```

Arguments need names, accepted value types, nullability, and optional default
values. Outputs need field names, value types, and nullability. Registry lookup
must use Neo4j's procedure-name case behavior and produce a stable error for an
unknown name.

Handlers receive a context instead of concrete `Neo4jStorage` types:

```rust,ignore
struct ProcedureContext<'a> {
    read: &'a dyn StorageInterface,
    write: Option<&'a mut dyn WritableStorage>,
    control: &'a QueryControl,
    database: &'a DatabaseMetadata,
}
```

The exact ownership shape may differ to satisfy Rust borrowing, but handlers
must not bypass storage, transaction, or query-control boundaries.

### 5.2 Rows and pipeline behavior

A procedure produces named fields which are converted into the executor's
existing row bindings. This permits the normal expression evaluator to handle
`YIELD WHERE`, `WITH`, `RETURN`, ordering, pagination, and aggregation.

Required behavior:

- A standalone call with no `YIELD` returns all declared output fields.
- A call inside a larger query exposes only explicitly yielded fields where
  Neo4j requires explicit `YIELD`.
- `YIELD field AS alias` binds the alias, not the original field.
- Unknown and duplicate yield fields fail during planning.
- A procedure with no output fields still preserves or consumes input rows
  according to Neo4j's void-procedure behavior.
- A call following input rows is invoked once per input row, with arguments
  evaluated against that row.
- Procedure output must not silently overwrite an existing variable.

The current `CallSubquery` structures are not reused. Add `ProcedureCall` and
`PlannedProcedureCall` types so `CALL db.proc()` cannot be confused with
`CALL { ... }`.

### 5.3 Materialization

The current query API returns materialized rows. The first implementation may
materialize procedure results as well, but the handler boundary should expose
an iterator-like result so future large procedures do not require an API
redesign. Every iteration batch must check cancellation, deadline, and record
limits.

### 5.4 Transactions and modes

Procedure mode participates in statement classification before execution:

- `READ` calls run on read-only and writable graphs and refresh the writable
  read view under the same rules as read queries.
- `WRITE` calls require writable storage and use the existing auto-commit or
  explicit transaction workspace.
- `SCHEMA` calls remain unsupported until schema writes are supported.
- `DBMS` calls require an explicit handler and cannot access graph storage by
  default.

Parsing a `CALL` must not automatically classify it as a write. A failed write
procedure marks an explicit transaction rollback-only in exactly the same way
as a failed Cypher write.

## 6. Step-by-step Implementation

Each step is a mergeable checkpoint. Do not start a later procedure family
before the prior step's completion criteria pass.

### Step 0: freeze the compatibility baseline

Tasks:

1. Record the `vendors/neo4j` revision and enumerate its community built-in
   procedures, signatures, modes, defaults, output columns, deprecations, and
   Cypher-version differences.
2. Create a machine-readable or table-driven compatibility inventory with
   `planned`, `partial`, `supported`, and `deferred` states.
3. Decide whether the initial contract targets Cypher 5 behavior where Neo4j
   exposes different Cypher 5 and Cypher 25 output formats. The recommended
   initial target is Cypher 5 because littlegraph currently implements
   openCypher rather than Cypher 25.
4. Capture normalized Neo4j outputs and errors for the Tier 1 procedures on
   empty, token-only, and populated fixture databases.

Completion criteria:

- Every vendor procedure is present in the inventory or explicitly excluded
  with a reason.
- Tier 1 signatures and golden outputs are reviewed before runtime code is
  written.

### Step 1: add procedure-call syntax to the littlegraph AST

Tasks:

1. Convert `cypher_rs::Clause::Call` into a new `ProcedureCall` AST node.
2. Preserve the parsed name, argument expressions, yield fields, aliases, and
   attached predicate.
3. Track procedure-call scope independently from the existing subquery-call
   fields.
4. Reject unsupported clause orderings with precise validation errors rather
   than the current generic `unsupported query feature: CALL`.
5. Add parser tests for namespaced names, zero or multiple arguments, aliases,
   `YIELD WHERE`, and malformed calls.

Completion criteria:

- Valid procedure syntax reaches the planner.
- `CALL { ... }` remains separate and does not regress.
- No procedure name is hard-coded in parser logic.

### Step 2: implement the registry and signature validation

Tasks:

1. Add the signature, mode, argument, output, and handler abstractions.
2. Register `db.ping` as the first vertical-slice procedure.
3. Resolve procedure names and validate argument counts, defaults, types that
   can be known statically, yield names, aliases, and variable collisions.
4. Add structured errors for unknown procedures, known deferred procedures,
   invalid arguments, invalid yields, and unsupported modes.
5. Keep the registry immutable after graph construction; dynamic user
   procedures are not part of this plan.

Completion criteria:

- `CALL db.ping()` has a validated plan.
- Invalid signature use fails before scanning storage or starting a write.
- Registry unit tests cover every validation branch.

### Step 3: add a procedure operator to planning and execution

Tasks:

1. Add `PlannedProcedureCall` to the logical pipeline.
2. Evaluate call arguments once per input row.
3. Invoke the handler, merge yielded fields into each row, and evaluate
   `YIELD WHERE` using the existing predicate evaluator.
4. Reuse existing `WITH`, `RETURN`, `ORDER BY`, `SKIP`, `LIMIT`, `DISTINCT`, and
   aggregation behavior after the call.
5. Support standalone implicit output and composed explicit-yield calls.
6. Check query cancellation and resource limits while consuming procedure rows.
7. If the current fixed-scope `Query` representation cannot express calls in
   arbitrary supported positions without adding another set of duplicated
   fields, introduce a clause/pipeline-stage vector before adding more fixed
   scope fields.

Completion criteria:

- `CALL db.ping()` returns Neo4j-compatible columns and values.
- `CALL db.ping() YIELD success RETURN success` works.
- Calls compose with input rows and invoke once per input row.
- Timeouts, cancellation, and maximum-record limits are tested.

### Step 4: integrate procedure modes with API and transactions

Tasks:

1. Replace the current statement-shape-only read/write classification with
   planned access mode classification.
2. Permit `READ` procedures on read-only stores.
3. Route `WRITE` procedures through auto-commit and explicit transactions.
4. Ensure procedure reads inside a writable transaction see transaction-local
   creates, updates, and deletes.
5. Mark explicit transactions rollback-only after procedure failures where the
   existing query rules require it.
6. Add mode checks before obtaining mutable storage.

Completion criteria:

- Read procedures behave identically through `Graph::query` and
  `Transaction::query`.
- Read-only storage rejects write procedures without changing disk state.
- Failed write calls pass transaction rollback and recovery tests.

### Step 5: expose token and graph-introspection storage APIs

Tasks:

1. Extend `StorageInterface` with the smallest generic operations required to
   enumerate visible relationships and token catalogs.
2. Distinguish all tokens from tokens currently in use. Neo4j's
   `db.propertyKeys()` returns all public property-key tokens, while label and
   relationship-type procedures report in-use values.
3. Implement the methods for read-only storage, writable transaction views,
   controlled storage, and all test doubles.
4. Preserve deterministic ordering and check query control during scans.
5. Avoid downcasting the procedure executor to `Neo4jStorage`.

Completion criteria:

- Unit tests distinguish unused tokens from in-use labels and relationship
  types.
- Transaction-local entity changes affect in-use results immediately.
- Storage abstractions remain backend-oriented rather than procedure-specific.

### Step 6: implement token-reading procedures

Implement in this order:

1. `db.labels()`
2. `db.relationshipTypes()`
3. `db.propertyKeys()`

Tasks for each procedure:

1. Copy the exact Neo4j signature and output field names into the registry.
2. Implement result generation over the Step 5 storage APIs.
3. Normalize ordering only where Neo4j guarantees it; otherwise tests compare
   order-insensitively.
4. Test empty stores, unused tokens, multiple tokens, deletion, reopened
   stores, and transaction-local changes.

Completion criteria:

- Normalized results match Neo4j fixtures for both supported record formats.
- No entity scan leaks deleted or invisible transaction entities.

### Step 7: implement derived property-schema procedures

Implement:

1. `db.schema.nodeTypeProperties()`
2. `db.schema.relTypeProperties()`

Tasks:

1. Derive label combinations or relationship types using Neo4j's exact grouping
   rules.
2. Infer property type sets from all matching visible entities.
3. Compute mandatory/nullable flags from missing and null property cases.
4. Match the selected Cypher-version output representation and type names.
5. Bound intermediate memory and check query control during entity scans.
6. Test mixed types, absent properties, multi-label nodes, empty groups, deleted
   entities, and transaction-local changes.

Completion criteria:

- Golden results match Neo4j for a fixture covering every littlegraph `Value`
  type supported in record storage.
- Cypher-version differences are documented rather than accidentally mixed.

### Step 8: implement `db.schema.visualization()`

Tasks:

1. Create one virtual node per label in use using negative, result-local IDs.
2. Set virtual node label and `name`, `indexes`, and `constraints` properties.
3. For each relationship type, collect possible start labels and possible end
   labels, then create the Cartesian product used by Neo4j's count-store-based
   implementation.
4. Create virtual relationships with negative IDs, valid virtual endpoint IDs,
   the real relationship type, and a `name` property.
5. Return exactly one row with `nodes` and `relationships`, including two empty
   lists for an empty database.
6. Use deterministic internal ordering without claiming that Neo4j guarantees
   output order.
7. Initially mark `indexes` and `constraints` partial if schema rules cannot yet
   be decoded.

Completion criteria for data-derived compatibility:

- Empty, multi-label, self-loop, parallel-edge, and relationship-label
  Cartesian-product fixtures match Neo4j after normalizing virtual IDs and
  order.

Completion criteria for full compatibility:

- Neo4j 5.x schema records are decoded for supported store formats.
- Non-unique label indexes and label constraints produce the same descriptions
  as Neo4j.
- The compatibility inventory changes from `partial` to `supported` only after
  these metadata tests pass.

### Step 9: implement database information

Tasks:

1. Decode the store identity and creation time required by `db.info()`.
2. Define littlegraph's database-name source for an embedded directory and
   compare it with Neo4j's database naming behavior.
3. Match Neo4j's ID and timestamp formatting.
4. Test copied, reopened, standard, and aligned stores.

Completion criteria:

- The result is derived from persistent database metadata, not process-local
  placeholders.
- Any unavoidable embedded-mode naming difference is documented explicitly.

### Step 10: implement token-creation procedures

Implement:

1. `db.createLabel(name)`
2. `db.createRelationshipType(name)`
3. `db.createProperty(name)`

Tasks:

1. Expose transactional ensure-token operations through `WritableStorage`.
2. Make an existing token a successful idempotent call where Neo4j does so.
3. Allocate token and dynamic-name records through the existing transaction,
   MVCC dependency, journal, savepoint, and ID-reuse paths.
4. Validate argument types, names, token limits, read-only behavior, conflicts,
   rollback, and crash recovery.
5. Confirm that creating a token alone changes token procedures as Neo4j does,
   without making it appear in an in-use procedure prematurely.

Completion criteria:

- Created tokens survive reopen and are readable by Neo4j.
- Rollback and injected commit failure leave no token artifacts.
- Concurrent stale transactions follow existing token conflict rules.

### Step 11: decode schema metadata needed by procedures

This is a prerequisite for full schema visualization and any future index
procedure.

Tasks:

1. Decode active schema rules instead of merely rejecting them for writable
   access.
2. Represent index and constraint descriptors independently from procedure
   output formatting.
3. Resolve label, relationship-type, and property token IDs.
4. Support every Neo4j 5.x rule encoding used by the supported standard and
   aligned fixtures, or reject a rule with a precise format error.
5. Keep writable opening conservative until schema maintenance is implemented;
   read support must not imply write support.

Completion criteria:

- Read-only stores with supported active schema rules open successfully and
  expose descriptors.
- Neo4j fixture comparisons cover indexes, unique indexes, and constraints.
- Unsupported rule kinds fail explicitly instead of being dropped.

### Step 12: reassess index and service-dependent procedures

For each Tier 3 or deferred procedure:

1. Identify the concrete missing subsystem.
2. Define whether an embedded/offline semantic equivalent exists.
3. Implement only when the result or side effect can match Neo4j.
4. Add it as a separate milestone with interoperability tests.
5. Otherwise retain a known-deferred registry entry with a stable error.

No index wait, resample, full-text, vector, DBMS, or connection procedure is
promoted merely to increase the supported-procedure count.

### Step 13: compatibility hardening and documentation

Tasks:

1. Add parser, planner, executor, storage, transaction, console, and Neo4j
   interoperability tests to the regular test suites.
2. Test default arguments, nulls, type mismatches, unknown yields, aliases,
   predicates, multiple input rows, void procedures, and variable collisions.
3. Test deterministic cancellation and resource-limit interruption during long
   procedure scans.
4. Add the supported/deferred procedure matrix to user documentation.
5. Update unsupported-syntax documentation only when `CALL` behavior is
   genuinely reachable.
6. Require every new procedure to include its signature source, compatibility
   tests, transaction-mode test, and documentation update.

Completion criteria:

- `cargo test --workspace` passes.
- Supported procedures have normalized Neo4j fixture coverage.
- Documentation does not describe partial procedures as fully compatible.

## 7. Testing Strategy

### Unit tests

- Parser conversion and clause ordering.
- Registry lookup and signature validation.
- Yield projection and variable scope.
- Individual procedure algorithms with small in-memory storage doubles.
- Structured error variants and mode classification.

### Storage and transaction tests

- Read-only and writable graph behavior.
- Auto-commit and explicit transactions.
- Read-your-writes, savepoints, rollback-only state, conflict retry, and crash
  recovery for write procedures.
- Cancellation and workspace limits for scanning procedures.

### Neo4j interoperability tests

For each supported procedure, create or retain a Neo4j-generated fixture, run
the procedure in Neo4j and littlegraph, normalize only unstable fields such as
virtual IDs and unspecified row order, and compare:

- column names and order;
- row count;
- scalar and collection value types;
- virtual entity labels, types, properties, and endpoints;
- errors for invalid arguments and yields;
- persistent side effects after reopening with Neo4j.

Do not normalize meaningful differences such as missing fields, wrong type
names, incorrect nullability, or unused-token behavior.

## 8. Definition of Done for a Procedure

A procedure is marked `supported` only when all of the following are true:

1. Its Neo4j signature, mode, defaults, and deprecation metadata are recorded.
2. The parser, planner, registry, and executor can reach it through normal
   Cypher text.
3. Arguments and yields receive Neo4j-compatible validation.
4. It behaves correctly in auto-commit and explicit transaction contexts.
5. It honors read-only restrictions, cancellation, deadlines, and resource
   limits.
6. Result columns and values match normalized Neo4j fixture output.
7. Persistent side effects, if any, can be reopened by Neo4j.
8. User-facing compatibility documentation is updated.

Anything short of these requirements remains `partial` or `deferred`.

## 9. Recommended Delivery Sequence

The practical merge order is:

1. Steps 0-2: compatibility inventory, AST, and registry.
2. Steps 3-4: executor integration with `db.ping()` as the vertical slice.
3. Steps 5-6: token and in-use introspection procedures.
4. Step 7: derived property-schema procedures.
5. Step 8 data-derived portion: partial schema visualization.
6. Steps 9-10: database information and transactional token creation.
7. Step 11 and Step 8 metadata completion: schema-rule decoding and full
   visualization compatibility.
8. Steps 12-13: reassess blocked families and harden compatibility.

This order proves the language and transaction architecture with a trivial
handler, then adds read-only storage scans, then write effects, and postpones
schema/index work until the record formats are understood well enough to avoid
false compatibility.
