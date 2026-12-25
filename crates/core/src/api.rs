use std::cell::Cell;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::marker::PhantomData;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use regex::Regex;

use crate::cypher::ast::{
    AdminCommand, AngleConversionMode, ComparisonOperator, CreateRelationshipStatement,
    CreateStatement, DeleteStatement, Direction, Expression, ForeachStatement,
    InverseTrigonometricMode, MatchClause, MergeAction, MergeBranch, MergeStatement, NodePattern,
    Operand, Pattern, Predicate, Query, QueryOptions, RelationshipPattern, RemoveItem,
    RemoveStatement, ReplaceMatchedRelationshipStatement, ReturnExpression, ReturnItem,
    ReturnProjection, RoundingMode, RowUpdate, SchemaCommand, SetItem, SetStatement, ShowCommand,
    ShowFilter, Statement, StringOperator, StringSliceMode, TransactionDisjoint,
    TransactionErrorFallback, TransactionErrorMode, TrigonometricMode, TrimMode,
};
use crate::cypher::executor::{
    apply_procedure_call, evaluate_count_query, evaluate_exists_query, evaluate_first_with_inputs,
    evaluate_initial_inputs, evaluate_plan_rows, evaluate_post_call_inputs,
    evaluate_post_with_procedure_inputs, evaluate_post_with_with_procedure_inputs,
    evaluate_procedure_arguments, evaluate_row_expression, evaluate_second_with_tail, execute,
    execute_with_rows, pattern_matches, project_plan_rows, query_result_to_rows, reorder_record,
    select_when_branch, validate_graph_selection, Binding, Row,
};
use crate::cypher::parser::parse_statement_with_options;
use crate::cypher::planner::{plan, plan_output_columns};
use crate::cypher::procedure::{resolve as resolve_procedure, ProcedureHandler, ProcedureMode};
use crate::error::{Error, Result, TransactionErrorKind};
use crate::graph_model::{NodeId, RelationshipId};
use crate::neo4j_backend::{Neo4jBackend, Neo4jBackendSavepoint, WorkspaceUsage};
use crate::neo4j_storage::{Neo4jStorage, Neo4jWritableStorage};
use crate::storage_interface::{SchemaConstraintMutation, SchemaIndexMutation};
use crate::storage_interface::{StorageInterface, WritableStorage};
use crate::value::{Properties, Value};

pub type Params = BTreeMap<String, Value>;

const QUERY_CONTROL_COMPARISON_BATCH: usize = 256;

fn controlled_position<T>(
    storage: &dyn StorageInterface,
    values: &[T],
    mut predicate: impl FnMut(&T) -> bool,
) -> Result<Option<usize>> {
    for (chunk_index, chunk) in values.chunks(QUERY_CONTROL_COMPARISON_BATCH).enumerate() {
        storage.check_query_control()?;
        if let Some(offset) = chunk.iter().position(&mut predicate) {
            return Ok(Some(chunk_index * QUERY_CONTROL_COMPARISON_BATCH + offset));
        }
    }
    Ok(None)
}

#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub values: Vec<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Record>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum EntityId {
    Node(NodeId),
    Relationship(RelationshipId),
}

#[derive(Clone, Debug, Default)]
struct CreatedRelationshipRow {
    relationships: BTreeMap<String, RelationshipId>,
    path: Option<CreatedPath>,
}

#[derive(Clone, Debug)]
struct CreatedPath {
    variable: String,
    nodes: Vec<NodeId>,
    relationships: Vec<RelationshipId>,
}

#[derive(Debug)]
pub struct Graph {
    backend: Neo4jBackend,
    query_control: Option<QueryControl>,
}

#[derive(Clone, Debug)]
struct QueryControl {
    deadline: Option<Instant>,
    cancellation_token: Option<CancellationToken>,
    max_query_memory_bytes: Option<usize>,
    query_memory_bytes: Cell<usize>,
}

impl QueryControl {
    fn check(&self) -> Result<()> {
        if self
            .cancellation_token
            .as_ref()
            .is_some_and(CancellationToken::is_cancelled)
        {
            Err(Error::Transaction(TransactionErrorKind::Cancelled))
        } else if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Err(Error::Transaction(TransactionErrorKind::TimedOut))
        } else {
            Ok(())
        }
    }

    fn charge_memory(&self, bytes: usize) -> Result<()> {
        let total = self
            .query_memory_bytes
            .get()
            .checked_add(bytes)
            .ok_or(Error::Transaction(TransactionErrorKind::ResourceLimit))?;
        if self
            .max_query_memory_bytes
            .is_some_and(|limit| total > limit)
        {
            return Err(Error::Transaction(TransactionErrorKind::ResourceLimit));
        }
        self.query_memory_bytes.set(total);
        Ok(())
    }
}

struct ControlledStorage<'a> {
    storage: &'a dyn StorageInterface,
    control: Option<&'a QueryControl>,
}

impl StorageInterface for ControlledStorage<'_> {
    fn check_query_control(&self) -> Result<()> {
        self.control.map_or(Ok(()), QueryControl::check)
    }

    fn charge_query_memory(&self, bytes: usize) -> Result<()> {
        self.control
            .map_or(Ok(()), |control| control.charge_memory(bytes))
    }

    fn database_metadata(&self) -> Option<&crate::storage_interface::DatabaseMetadata> {
        self.storage.database_metadata()
    }

    fn schema_metadata(&self) -> Option<&crate::storage_interface::SchemaMetadata> {
        self.storage.schema_metadata()
    }

    fn node_ids(&self) -> Vec<NodeId> {
        self.storage.node_ids()
    }

    fn relationship_ids(&self) -> Vec<RelationshipId> {
        self.storage.relationship_ids()
    }

    fn node(&self, id: NodeId) -> Option<&crate::graph_model::Node> {
        self.storage.node(id)
    }

    fn relationship(&self, id: RelationshipId) -> Option<&crate::graph_model::Relationship> {
        self.storage.relationship(id)
    }

    fn outgoing_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.storage.outgoing_relationships(id)
    }

    fn incoming_relationships(&self, id: NodeId) -> &[RelationshipId] {
        self.storage.incoming_relationships(id)
    }

    fn nodes_with_label(&self, label: &str) -> &[NodeId] {
        self.storage.nodes_with_label(label)
    }

    fn node_by_external_id(&self, external_id: &str) -> Option<NodeId> {
        self.storage.node_by_external_id(external_id)
    }

    fn relationship_by_external_id(&self, external_id: &str) -> Option<RelationshipId> {
        self.storage.relationship_by_external_id(external_id)
    }

    fn label_tokens(&self) -> Vec<String> {
        self.storage.label_tokens()
    }

    fn relationship_type_tokens(&self) -> Vec<String> {
        self.storage.relationship_type_tokens()
    }

    fn property_key_tokens(&self) -> Vec<String> {
        self.storage.property_key_tokens()
    }

    fn node_property_type(&self, id: NodeId, property_key: &str) -> Option<String> {
        self.storage.node_property_type(id, property_key)
    }

    fn relationship_property_type(&self, id: RelationshipId, property_key: &str) -> Option<String> {
        self.storage.relationship_property_type(id, property_key)
    }
}

/// Limits and cancellation controls applied to an explicit transaction.
#[derive(Clone, Debug, Default)]
pub struct TransactionOptions {
    /// Maximum duration measured from the start of the transaction.
    pub timeout: Option<Duration>,
    /// Absolute deadline. When both deadline and timeout are set, the earlier
    /// instant wins.
    pub deadline: Option<Instant>,
    /// Maximum estimated bytes retained by the writable base snapshot, staged
    /// record images, and savepoints.
    pub max_workspace_bytes: Option<usize>,
    /// Maximum number of staged records retained by the transaction and its
    /// savepoints.
    pub max_records: Option<usize>,
    /// Maximum estimated heap bytes materialized by a single query. This is
    /// independent from the writable transaction workspace limit.
    pub max_query_memory_bytes: Option<usize>,
    /// Spill staged record images to a private temporary file when their
    /// estimated in-memory payload exceeds this threshold.
    pub spill_threshold_bytes: Option<usize>,
    /// Maximum size of the append-only temporary spill file.
    pub max_spill_bytes: Option<u64>,
    /// Maximum encoded commit-journal size, including the durable marker.
    /// This can only tighten the internal 1 GiB recovery limit.
    pub max_journal_bytes: Option<u64>,
    /// Optional token that may be cancelled from another thread.
    pub cancellation_token: Option<CancellationToken>,
    /// Reject statements and procedures which may write data.
    pub read_only: bool,
}

/// A thread-safe signal used to cancel a transaction cooperatively.
#[derive(Clone, Debug, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, AtomicOrdering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(AtomicOrdering::Acquire)
    }
}

/// A graph transaction that is confined to the thread where it was created.
///
/// ```compile_fail
/// use littlegraph_core::Transaction;
///
/// fn require_send<T: Send>() {}
/// require_send::<Transaction<'static>>();
/// ```
///
/// A live transaction exclusively borrows its graph, so query execution cannot
/// bypass the transaction handle:
///
/// ```compile_fail
/// use littlegraph_core::{Graph, Params};
///
/// fn bypass_transaction(graph: &mut Graph) {
///     let transaction = graph.transaction().unwrap();
///     graph.query("MATCH (n) RETURN n", Params::new()).unwrap();
///     drop(transaction);
/// }
/// ```
#[derive(Debug)]
#[must_use = "dropping a transaction without committing rolls it back"]
pub struct Transaction<'graph> {
    graph: &'graph mut Graph,
    state: TransactionHandleState,
    id: u64,
    next_savepoint_id: u64,
    savepoints: Vec<TransactionSavepoint>,
    deadline: Option<Instant>,
    cancellation_token: Option<CancellationToken>,
    locally_cancelled: bool,
    max_workspace_bytes: Option<usize>,
    max_records: Option<usize>,
    max_query_memory_bytes: Option<usize>,
    read_only: bool,
    not_send: PhantomData<Rc<()>>,
}

/// An opaque checkpoint created by [`Transaction::savepoint`].
///
/// Savepoints are bound to the transaction that created them. A token becomes
/// invalid after it is released or discarded by rolling back to an earlier
/// savepoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[must_use = "retain the token to roll back to or release this savepoint"]
pub struct Savepoint {
    transaction_id: u64,
    id: u64,
}

#[derive(Debug)]
struct TransactionSavepoint {
    token: Savepoint,
    backend: Neo4jBackendSavepoint,
    usage: WorkspaceUsage,
}

static NEXT_TRANSACTION_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TransactionHandleState {
    Active,
    Failed(TransactionErrorKind),
    Completed,
}

impl Graph {
    /// Open a normally closed Neo4j record-store database as a read-only graph.
    pub fn open_neo4j(database_directory: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            backend: Neo4jBackend::ReadOnly(Box::new(Neo4jStorage::open(database_directory)?)),
            query_control: None,
        })
    }

    /// Open a Neo4j record-store database for offline writes.
    ///
    /// Writable graphs in this process share an MVCC coordinator and Neo4j's
    /// database lock. Transactions read a stable snapshot; concurrent writers
    /// validate physical record images before rebasing disjoint record patches,
    /// including in-place dynamic chains, and merge counts deltas against the
    /// latest counts root. ID, token, degree, and dynamic-chain lifecycle
    /// changes use conservative first-committer-wins conflict detection. Other
    /// processes and read-only openers remain excluded while a writable graph
    /// is alive.
    pub fn open_neo4j_writable(database_directory: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            backend: Neo4jBackend::Writable(Box::new(Neo4jWritableStorage::open(
                database_directory,
            )?)),
            query_control: None,
        })
    }

    pub fn query(&mut self, query: &str, params: Params) -> Result<QueryResult> {
        let (statement, options) = parse_statement_with_options(query)?;
        let is_write = !(options.explain || options.profile || options.periodic_commit.is_some())
            && is_write_statement(&statement)?;
        if !is_write
            || matches!(&statement, Statement::Single(query) if !query.transaction_subqueries.is_empty())
        {
            self.backend.refresh_read_view()?;
            return self.execute_statement(statement, &options, &params);
        }

        self.backend
            .begin_transaction(None, None, None, None, None, None)?;
        match self.execute_statement(statement, &options, &params) {
            Ok(result) => {
                self.backend.commit_transaction()?;
                Ok(result)
            }
            Err(error) => {
                self.backend.mark_transaction_failed();
                self.backend.rollback_transaction()?;
                Err(error)
            }
        }
    }

    /// Begin a transaction that can execute multiple queries atomically.
    ///
    /// Dropping the returned handle without committing rolls the transaction
    /// back. Once a query fails, the transaction is rollback-only.
    pub fn transaction(&mut self) -> Result<Transaction<'_>> {
        self.transaction_with_options(TransactionOptions::default())
    }

    /// Begin a transaction with deadline, cancellation, and workspace limits.
    pub fn transaction_with_options(
        &mut self,
        options: TransactionOptions,
    ) -> Result<Transaction<'_>> {
        let id = next_transaction_id()?;
        let timeout_deadline = options
            .timeout
            .map(|timeout| {
                Instant::now().checked_add(timeout).ok_or_else(|| {
                    Error::Execution("transaction timeout exceeds the supported range".to_owned())
                })
            })
            .transpose()?;
        let deadline = match (options.deadline, timeout_deadline) {
            (Some(deadline), Some(timeout_deadline)) => Some(deadline.min(timeout_deadline)),
            (deadline, timeout_deadline) => deadline.or(timeout_deadline),
        };
        self.backend.begin_transaction(
            options.max_workspace_bytes,
            options.max_records,
            options.spill_threshold_bytes,
            options.max_spill_bytes,
            options.max_journal_bytes,
            Some(id),
        )?;
        Ok(Transaction {
            graph: self,
            state: TransactionHandleState::Active,
            id,
            next_savepoint_id: 1,
            savepoints: Vec::new(),
            deadline,
            cancellation_token: options.cancellation_token,
            locally_cancelled: false,
            max_workspace_bytes: options.max_workspace_bytes,
            max_records: options.max_records,
            max_query_memory_bytes: options.max_query_memory_bytes,
            read_only: options.read_only,
            not_send: PhantomData,
        })
    }

    /// Execute a transaction closure, retrying a stale snapshot conflict.
    ///
    /// `max_retries` counts retries after the initial attempt. The closure is
    /// re-run from the beginning on each retry, so it should be deterministic
    /// and must not perform external side effects. Parse, execution, timeout,
    /// resource, and storage errors are returned without retrying.
    pub fn run_transaction<F>(&mut self, max_retries: usize, operation: F) -> Result<()>
    where
        F: FnMut(&mut Transaction<'_>) -> Result<()>,
    {
        self.run_transaction_with_options(TransactionOptions::default(), max_retries, operation)
    }

    /// Execute a transaction closure with options, retrying snapshot conflicts.
    ///
    /// The options are applied afresh to every attempt. In particular, a
    /// relative timeout starts again for each retry, while an absolute deadline
    /// remains fixed.
    pub fn run_transaction_with_options<F>(
        &mut self,
        options: TransactionOptions,
        max_retries: usize,
        mut operation: F,
    ) -> Result<()>
    where
        F: FnMut(&mut Transaction<'_>) -> Result<()>,
    {
        let mut retries = 0;
        loop {
            let mut transaction = self.transaction_with_options(options.clone())?;
            let result = match operation(&mut transaction) {
                Ok(()) => transaction.commit(),
                Err(error) => {
                    drop(transaction);
                    Err(error)
                }
            };
            match result {
                Err(Error::Transaction(TransactionErrorKind::Conflict))
                    if retries < max_retries =>
                {
                    retries += 1;
                }
                result => return result,
            }
        }
    }

    fn execute_statement(
        &mut self,
        statement: Statement,
        options: &QueryOptions,
        params: &Params,
    ) -> Result<QueryResult> {
        if let Statement::Sequence(statements) = statement {
            let mut result = QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
            };
            for (statement, statement_options) in statements {
                result = self.execute_statement(statement, &statement_options, params)?;
            }
            return Ok(result);
        }
        if options.explain {
            return explain_statement(statement, options);
        }
        if options.profile {
            return Err(Error::UnsupportedQueryFeature(
                "PROFILE result execution requires runtime plan statistics".to_owned(),
            ));
        }
        if options.periodic_commit.is_some() {
            return Err(Error::UnsupportedQueryFeature(
                "USING PERIODIC COMMIT requires a periodic transaction executor".to_owned(),
            ));
        }
        if !self.backend.is_writable() && !matches!(&statement, Statement::Single(_)) {
            return Err(Error::UnsupportedWriteQuery(
                "Neo4j storage is read-only".to_owned(),
            ));
        }
        match statement {
            Statement::Single(query) => self.execute_plan(plan(query)?, params),
            Statement::WriteSequence(statements) => {
                let mut result = QueryResult {
                    columns: Vec::new(),
                    rows: Vec::new(),
                };
                for statement in statements {
                    result = self.execute_statement(statement, options, params)?;
                }
                Ok(result)
            }
            Statement::Create(create) => self.execute_create(create, params),
            Statement::Insert(create) => self.execute_create(create, params),
            Statement::Replace(replace) => self.execute_replace(replace, params),
            Statement::ReplaceMatchedNode(replace) => {
                self.execute_replace_matched_node(replace, params)
            }
            Statement::ReplaceMatchedRelationship(replace) => {
                self.execute_replace_matched_relationship(replace, params)
            }
            Statement::CreateRelationship(create) => {
                self.execute_create_relationship(create, params)
            }
            Statement::InsertRelationship(create) => {
                self.execute_create_relationship(create, params)
            }
            Statement::ReplaceRelationship(replace) => {
                self.execute_replace_relationship(replace, params)
            }
            Statement::Set(set) => self.execute_set(set, params),
            Statement::Foreach(foreach) => self.execute_foreach(foreach, params),
            Statement::Delete(delete) => self.execute_delete(delete, params),
            Statement::Remove(remove) => self.execute_remove(remove, params),
            Statement::Merge(merge) => self.execute_merge(merge, params),
            Statement::Sequence(_) => unreachable!("sequence handled before dispatch"),
        }
    }

    fn read_storage(&self) -> ControlledStorage<'_> {
        ControlledStorage {
            storage: self.backend.read(),
            control: self.query_control.as_ref(),
        }
    }

    fn execute_plan(
        &mut self,
        mut plan: crate::cypher::planner::Plan,
        params: &Params,
    ) -> Result<QueryResult> {
        if !plan.union_parts.is_empty() {
            return self.execute_plan_with_rows(plan, params, vec![Row::new()]);
        }
        if !plan.when_branches.is_empty() {
            let branches = std::mem::take(&mut plan.when_branches);
            let segments = std::mem::take(&mut plan.next_segments);
            let context = self.execute_plan_without_next(plan, params)?;
            let input_rows = query_result_to_rows(context);
            let mut result =
                self.execute_conditional_rows(&branches, params, input_rows, !segments.is_empty())?;
            for segment in segments {
                let input_rows = query_result_to_rows(result);
                result = self.execute_plan_with_rows(segment, params, input_rows)?;
            }
            return Ok(result);
        }
        if !plan.next_segments.is_empty() {
            let segments = std::mem::take(&mut plan.next_segments);
            let mut result = self.execute_plan_without_next(plan, params)?;
            for segment in segments {
                let input_rows = query_result_to_rows(result);
                result = self.execute_plan_with_rows(segment, params, input_rows)?;
            }
            return Ok(result);
        }
        self.execute_plan_without_next(plan, params)
    }

    fn execute_conditional_rows(
        &mut self,
        branches: &[crate::cypher::planner::PlannedWhenBranch],
        params: &Params,
        input_rows: Vec<Row>,
        has_next_segment: bool,
    ) -> Result<QueryResult> {
        let columns = branches
            .first()
            .map(|branch| plan_output_columns(&branch.plan))
            .unwrap_or_default();
        let mut rows = Vec::new();
        for row in input_rows {
            self.check_query_control()?;
            let selected = select_when_branch(&self.read_storage(), params, &row, branches)?;
            let branch_result = selected
                .map(|branch| self.execute_plan_with_rows(branch.plan.clone(), params, vec![row]))
                .transpose()?;
            if columns.is_empty() {
                if has_next_segment {
                    rows.push(Record { values: Vec::new() });
                }
                continue;
            }
            let (Some(branch), Some(branch_result)) = (selected, branch_result) else {
                continue;
            };
            if branch_result.columns.len() != columns.len() {
                return Err(Error::Validation(format!(
                    "WHEN branch columns must match: expected {:?}, got {:?}",
                    columns, branch_result.columns
                )));
            }
            rows.extend(
                branch_result
                    .rows
                    .into_iter()
                    .map(|record| reorder_record(record, &branch.output_order)),
            );
        }
        Ok(QueryResult { columns, rows })
    }

    fn execute_plan_with_rows(
        &mut self,
        mut plan: crate::cypher::planner::Plan,
        params: &Params,
        input_rows: Vec<Row>,
    ) -> Result<QueryResult> {
        if !plan.transaction_subqueries.is_empty() {
            return Err(Error::UnsupportedQueryFeature(
                "transaction subqueries require a standalone query segment".to_owned(),
            ));
        }
        validate_graph_selection(&self.read_storage(), plan.graph_selection.as_ref(), params)?;

        let segments = std::mem::take(&mut plan.next_segments);
        let mut result = if !plan.union_parts.is_empty() {
            execute_with_rows(&self.read_storage(), plan, params, input_rows)?
        } else if !plan.when_branches.is_empty() {
            let branches = std::mem::take(&mut plan.when_branches);
            let context = execute_with_rows(&self.read_storage(), plan, params, input_rows)?;
            let input_rows = query_result_to_rows(context);
            self.execute_conditional_rows(&branches, params, input_rows, !segments.is_empty())?
        } else if plan.update.is_some() {
            self.execute_row_update(plan, params, input_rows, !segments.is_empty())?
        } else if Self::plan_has_writes(&plan) {
            self.execute_segment_writes(plan, params, input_rows)?
        } else if plan.finish {
            QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
            }
        } else {
            execute_with_rows(&self.read_storage(), plan, params, input_rows)?
        };
        for segment in segments {
            let input_rows = query_result_to_rows(result);
            result = self.execute_plan_with_rows(segment, params, input_rows)?;
        }
        Ok(result)
    }

    fn evaluate_row_properties(
        &self,
        row: &Row,
        properties: &[crate::cypher::ast::PropertyPredicate],
        property_map: Option<&Expression>,
        params: &Params,
    ) -> Result<Properties> {
        let mut values = properties
            .iter()
            .map(|property| {
                evaluate_row_expression(&self.read_storage(), row, &property.expression, params)
                    .map(|value| (property.key.clone(), value))
            })
            .collect::<Result<Properties>>()?;
        if let Some(property_map) = property_map {
            let value = evaluate_row_expression(&self.read_storage(), row, property_map, params)?;
            let Value::Map(map) = value else {
                return Err(Error::Validation(
                    "pattern property map must evaluate to a map".to_string(),
                ));
            };
            values.extend(map);
        }
        Ok(values)
    }

    fn create_row_node(
        &mut self,
        row: &mut Row,
        node: &NodePattern,
        params: &Params,
    ) -> Result<NodeId> {
        self.check_query_control()?;
        let mut properties = self.evaluate_row_properties(
            row,
            &node.properties,
            node.property_map.as_deref(),
            params,
        )?;
        properties.retain(|_, value| !matches!(value, Value::Null));
        let id = self
            .write_storage()?
            .create_node(node.labels.clone(), properties)?;
        if let Some(variable) = &node.variable {
            row.insert(variable.clone(), Binding::Node(id));
        }
        Ok(id)
    }

    fn create_row_endpoint(
        &mut self,
        row: &mut Row,
        node: &NodePattern,
        params: &Params,
    ) -> Result<NodeId> {
        match node.variable.as_ref().and_then(|name| row.get(name)) {
            Some(Binding::Node(id)) => Ok(*id),
            None => self.create_row_node(row, node, params),
            _ => Err(Error::Validation(
                "CREATE endpoint must bind a node".to_owned(),
            )),
        }
    }

    fn create_row_relationships(
        &mut self,
        row: &mut Row,
        pattern: &Pattern,
        params: &Params,
    ) -> Result<()> {
        let mut current = self.create_row_endpoint(row, &pattern.start, params)?;
        let mut path = pattern
            .variable
            .as_ref()
            .map(|_| (vec![current], Vec::with_capacity(pattern.chains.len())));
        for chain in &pattern.chains {
            let next = self.create_row_endpoint(row, &chain.node, params)?;
            let (start, end) =
                relationship_write_endpoints(current, next, chain.relationship.direction);
            let relationship_type = relationship_create_type(&chain.relationship)?;
            let mut properties = self.evaluate_row_properties(
                row,
                &chain.relationship.properties,
                chain.relationship.property_map.as_deref(),
                params,
            )?;
            properties.retain(|_, value| !matches!(value, Value::Null));
            let relationship_id = self.write_storage()?.create_relationship(
                start,
                end,
                relationship_type,
                properties,
            )?;
            if let Some((nodes, edges)) = &mut path {
                nodes.push(next);
                edges.push(relationship_id);
            }
            current = next;
            if let Some(variable) = &chain.relationship.variable {
                row.insert(variable.clone(), Binding::Relationship(relationship_id));
            }
        }
        if let (Some(name), Some((nodes, edges))) = (&pattern.variable, path) {
            row.insert(
                name.clone(),
                Binding::Path(crate::cypher::executor::PathBinding::new(nodes, edges)),
            );
        }
        Ok(())
    }

    fn execute_row_update(
        &mut self,
        plan: crate::cypher::planner::Plan,
        params: &Params,
        input_rows: Vec<Row>,
        has_next_segment: bool,
    ) -> Result<QueryResult> {
        let mut rows = evaluate_plan_rows(&self.read_storage(), &plan, params, input_rows)?;
        let update = plan
            .update
            .as_ref()
            .expect("row update plan is checked by caller");
        self.apply_row_update(&mut rows, update, params)?;
        if plan.finish {
            let rows = if has_next_segment {
                rows.into_iter()
                    .map(|_| Record { values: Vec::new() })
                    .collect()
            } else {
                Vec::new()
            };
            return Ok(QueryResult {
                columns: Vec::new(),
                rows,
            });
        }
        project_plan_rows(&self.read_storage(), &plan, params, rows)
    }

    fn apply_row_update(
        &mut self,
        rows: &mut [Row],
        update: &RowUpdate,
        params: &Params,
    ) -> Result<()> {
        match update {
            RowUpdate::Sequence(updates) => {
                for update in updates {
                    self.apply_row_update(rows, update, params)?;
                }
            }
            RowUpdate::CreateNode(node) | RowUpdate::InsertNode(node) => {
                for row in rows {
                    self.create_row_node(row, node, params)?;
                }
            }
            RowUpdate::CreateRelationship(pattern) | RowUpdate::InsertRelationship(pattern) => {
                for row in rows {
                    self.create_row_relationships(row, pattern, params)?;
                }
            }
            RowUpdate::ReplaceNode(node) => {
                let variable = node.variable.clone().ok_or_else(|| {
                    Error::Validation("REPLACE requires a node variable".to_owned())
                })?;
                for row in rows {
                    self.check_query_control()?;
                    let old_id = match row.get(&variable) {
                        Some(Binding::Node(id)) => Some(*id),
                        Some(Binding::Null) | None => None,
                        _ => {
                            return Err(Error::Validation(format!(
                                "REPLACE variable `{variable}` is not a node"
                            )))
                        }
                    };
                    let mut properties = self.evaluate_row_properties(
                        row,
                        &node.properties,
                        node.property_map.as_deref(),
                        params,
                    )?;
                    properties.retain(|_, value| !matches!(value, Value::Null));
                    if let Some(old_id) = old_id {
                        self.write_storage()?.detach_delete_node(old_id)?;
                    }
                    let new_id = self
                        .write_storage()?
                        .create_node(node.labels.clone(), properties)?;
                    row.insert(variable.clone(), Binding::Node(new_id));
                }
            }
            RowUpdate::ReplaceRelationship(pattern) => {
                let chain = pattern.chains.first().ok_or_else(|| {
                    Error::Validation("REPLACE requires a relationship pattern".to_owned())
                })?;
                let variable = chain.relationship.variable.clone().ok_or_else(|| {
                    Error::Validation(
                        "REPLACE relationship requires a relationship variable".to_owned(),
                    )
                })?;
                for row in rows {
                    self.check_query_control()?;
                    let relationship_id = match row.get(&variable) {
                        Some(Binding::Relationship(id)) => *id,
                        _ => {
                            return Err(Error::Validation(format!(
                                "REPLACE variable `{variable}` is not a relationship"
                            )))
                        }
                    };
                    let old_type = self
                        .read_storage()
                        .relationship(relationship_id)
                        .map(|relationship| relationship.r#type.clone())
                        .ok_or_else(|| {
                            Error::Validation("REPLACE relationship no longer exists".to_owned())
                        })?;
                    if !chain.relationship.types.is_empty()
                        && !chain.relationship.types.contains(&old_type)
                    {
                        return Err(Error::UnsupportedWriteQuery(
                            "matched relationship REPLACE cannot change relationship type"
                                .to_owned(),
                        ));
                    }
                    let mut properties = self.evaluate_row_properties(
                        row,
                        &chain.relationship.properties,
                        chain.relationship.property_map.as_deref(),
                        params,
                    )?;
                    properties.retain(|_, value| !matches!(value, Value::Null));
                    self.write_storage()?
                        .replace_relationship_properties(relationship_id, properties)?;
                }
            }
            RowUpdate::DeleteItems { variables, detach } => {
                let mut nodes = BTreeSet::new();
                let mut relationships = BTreeSet::new();
                for row in rows {
                    self.check_query_control()?;
                    for variable in variables {
                        match row.get(variable) {
                            Some(Binding::Node(id)) => {
                                nodes.insert(*id);
                            }
                            Some(Binding::Relationship(id)) => {
                                relationships.insert(*id);
                            }
                            Some(Binding::Path(path)) => {
                                nodes.extend(path.node_ids().iter().copied());
                                relationships.extend(path.relationship_ids().iter().copied());
                            }
                            Some(Binding::Null) | None => {}
                            _ => {
                                return Err(Error::Validation(format!(
                                    "DELETE variable `{variable}` is not a graph entity"
                                )))
                            }
                        }
                    }
                }
                self.delete_entities(relationships, nodes, *detach)?;
            }
            update @ (RowUpdate::Set(_)
            | RowUpdate::SetItems(_)
            | RowUpdate::Remove(_)
            | RowUpdate::RemoveItems(_)) => self.execute_property_update(rows, update, params)?,
            RowUpdate::Foreach {
                variable,
                expression,
                updates,
            } => {
                for row in rows {
                    let value =
                        evaluate_row_expression(&self.read_storage(), row, expression, params)?;
                    if value == Value::Null {
                        continue;
                    }
                    let Value::List(values) = value else {
                        return Err(Error::Validation(
                            "FOREACH expression must evaluate to a list".to_owned(),
                        ));
                    };
                    for value in values {
                        self.check_query_control()?;
                        let mut iteration = row.clone();
                        iteration.insert(
                            variable.clone(),
                            crate::cypher::executor::value_binding(value),
                        );
                        for update in updates {
                            self.apply_row_update(
                                std::slice::from_mut(&mut iteration),
                                update,
                                params,
                            )?;
                        }
                    }
                }
            }
            RowUpdate::Merge(merge) => match merge {
                MergeStatement::Node { node, actions, .. } => {
                    for row in rows {
                        self.check_query_control()?;
                        let properties = self.evaluate_row_properties(
                            row,
                            &node.properties,
                            node.property_map.as_deref(),
                            params,
                        )?;
                        let (id, created) = self.merge_node_with_properties(node, properties)?;
                        if let Some(variable) = &node.variable {
                            row.insert(variable.clone(), Binding::Node(id));
                        }
                        self.execute_row_merge_actions(row, created, actions, params)?;
                    }
                }
                MergeStatement::Relationship {
                    pattern, actions, ..
                } => {
                    for row in rows {
                        self.check_query_control()?;
                        let mut created = false;
                        let (mut current_id, start_created) =
                            self.merge_row_endpoint(row, &pattern.start, params)?;
                        created |= start_created;
                        let mut path_nodes = pattern.variable.as_ref().map(|_| vec![current_id]);
                        let mut path_relationships = Vec::new();
                        for chain in &pattern.chains {
                            let (next_id, node_created) =
                                self.merge_row_endpoint(row, &chain.node, params)?;
                            created |= node_created;
                            let direction = chain.relationship.direction;
                            let (start, end) =
                                relationship_write_endpoints(current_id, next_id, direction);
                            let properties = self.evaluate_row_properties(
                                row,
                                &chain.relationship.properties,
                                chain.relationship.property_map.as_deref(),
                                params,
                            )?;
                            let relationship_type = relationship_create_type(&chain.relationship)?;
                            let (relationship_id, relationship_created) =
                                match find_merge_relationship(
                                    &self.read_storage(),
                                    start,
                                    end,
                                    direction,
                                    &chain.relationship.types,
                                    &properties,
                                )? {
                                    Some(id) => (id, false),
                                    None => (
                                        self.write_storage()?.create_relationship(
                                            start,
                                            end,
                                            relationship_type,
                                            properties,
                                        )?,
                                        true,
                                    ),
                                };
                            created |= relationship_created;
                            if let Some(variable) = &chain.relationship.variable {
                                row.insert(
                                    variable.clone(),
                                    Binding::Relationship(relationship_id),
                                );
                            }
                            if let Some(nodes) = &mut path_nodes {
                                nodes.push(next_id);
                                path_relationships.push(relationship_id);
                            }
                            current_id = next_id;
                        }
                        if let (Some(variable), Some(nodes)) = (&pattern.variable, path_nodes) {
                            row.insert(
                                variable.clone(),
                                Binding::Path(crate::cypher::executor::PathBinding::new(
                                    nodes,
                                    path_relationships,
                                )),
                            );
                        }
                        self.execute_row_merge_actions(row, created, actions, params)?;
                    }
                }
            },
        }
        Ok(())
    }

    fn merge_row_endpoint(
        &mut self,
        row: &mut Row,
        endpoint: &NodePattern,
        params: &Params,
    ) -> Result<(NodeId, bool)> {
        let variable = endpoint
            .variable
            .clone()
            .ok_or_else(|| Error::Validation("MERGE requires named node endpoints".to_owned()))?;
        match row.get(&variable) {
            Some(Binding::Node(id)) => return Ok((*id, false)),
            Some(Binding::Null) | None => {}
            Some(_) => {
                return Err(Error::Validation(format!(
                    "MERGE endpoint `{variable}` must bind a node"
                )))
            }
        }
        let properties = self.evaluate_row_properties(
            row,
            &endpoint.properties,
            endpoint.property_map.as_deref(),
            params,
        )?;
        let (id, created) = self.merge_node_with_properties(endpoint, properties)?;
        row.insert(variable, Binding::Node(id));
        Ok((id, created))
    }

    fn execute_property_update(
        &mut self,
        rows: &[Row],
        update: &RowUpdate,
        params: &Params,
    ) -> Result<()> {
        match update {
            RowUpdate::Set(item) => {
                self.execute_row_set_items(rows, std::slice::from_ref(item), params)?;
            }
            RowUpdate::SetItems(items) => {
                self.execute_row_set_items(rows, items, params)?;
            }
            RowUpdate::Remove(item) => {
                self.execute_row_remove_items(rows, std::slice::from_ref(item))?;
            }
            RowUpdate::RemoveItems(items) => {
                self.execute_row_remove_items(rows, items)?;
            }
            _ => {
                return Err(Error::UnsupportedWriteQuery(
                    "expected SET or REMOVE".to_owned(),
                ))
            }
        }
        Ok(())
    }

    fn execute_row_set_items(
        &mut self,
        rows: &[Row],
        items: &[SetItem],
        params: &Params,
    ) -> Result<()> {
        for item in items {
            let variable = set_item_variable(item);
            for row in rows {
                self.check_query_control()?;
                let entity_id = match row.get(&variable) {
                    Some(Binding::Node(id)) => EntityId::Node(*id),
                    Some(Binding::Relationship(id)) => EntityId::Relationship(*id),
                    Some(Binding::Null) | None => continue,
                    Some(Binding::Value(_)) | Some(Binding::Path(_)) => {
                        return Err(Error::Validation(format!(
                            "SET variable `{variable}` is not a graph entity"
                        )));
                    }
                };
                let mut evaluated = item.clone();
                match &mut evaluated {
                    SetItem::Property { expression, .. }
                    | SetItem::NestedProperty { expression, .. }
                    | SetItem::PropertiesMerge { expression, .. }
                    | SetItem::PropertiesReplace { expression, .. } => {
                        *expression = Expression::Literal(evaluate_row_expression(
                            &self.read_storage(),
                            row,
                            expression,
                            params,
                        )?);
                    }
                    SetItem::Label { .. } => {}
                }
                apply_set_item(
                    self.write_storage()?,
                    &BTreeMap::new(),
                    entity_id,
                    &evaluated,
                    params,
                )?;
            }
        }
        Ok(())
    }

    fn execute_row_remove_items(&mut self, rows: &[Row], items: &[RemoveItem]) -> Result<()> {
        for item in items {
            let variable = remove_item_variable(item);
            for row in rows {
                self.check_query_control()?;
                let entity_id = match row.get(&variable) {
                    Some(Binding::Node(id)) => EntityId::Node(*id),
                    Some(Binding::Relationship(id)) => EntityId::Relationship(*id),
                    Some(Binding::Null) | None => continue,
                    Some(Binding::Value(_)) | Some(Binding::Path(_)) => {
                        return Err(Error::Validation(format!(
                            "REMOVE variable `{variable}` is not a graph entity"
                        )));
                    }
                };
                apply_remove_item(self.write_storage()?, entity_id, item)?;
            }
        }
        Ok(())
    }

    fn execute_transaction_subquery(
        &mut self,
        mut plan: crate::cypher::planner::Plan,
        params: &Params,
    ) -> Result<QueryResult> {
        let transaction = plan
            .transaction_subqueries
            .pop()
            .expect("transaction subquery checked by caller");
        let nested = &transaction.query;
        let writes = plan_has_row_update(nested);
        if writes && self.query_control.is_some() {
            return Err(Error::UnsupportedWriteQuery(
                "write transaction subqueries require an implicit Graph::query transaction"
                    .to_owned(),
            ));
        }
        if writes {
            self.write_storage()?;
        }
        let batch_size = transaction_positive_option(
            "batch size",
            transaction.batch_size,
            transaction.batch_size_parameter.as_deref(),
            1000,
            params,
        )?;
        let concurrency = transaction_positive_option(
            "concurrency",
            transaction.concurrency,
            transaction.concurrency_parameter.as_deref(),
            1,
            params,
        )?;
        let policy = TransactionFailurePolicy::resolve(
            transaction.on_error.as_ref(),
            &self.read_storage(),
            params,
        )?;
        let input_rows = evaluate_plan_rows(&self.read_storage(), &plan, params, vec![Row::new()])?;
        let imports = transaction
            .imports
            .as_deref()
            .expect("planned transaction imports");
        let output_columns = plan_output_columns(nested);
        let batches = input_rows
            .chunks(batch_size)
            .map(<[Row]>::to_vec)
            .collect::<Vec<_>>();
        let mut results = Vec::new();
        let mut stopped = false;
        if transaction.concurrent && !writes {
            let waves = transaction_batch_waves(
                &batches,
                concurrency,
                transaction.disjoint.as_ref(),
                &Some(imports.to_vec()),
                &self.read_storage(),
                params,
            )?;
            for wave in waves {
                let batch_results = if stopped {
                    Vec::new()
                } else {
                    let backend = &self.backend;
                    std::thread::scope(|scope| {
                        let workers = wave
                            .iter()
                            .map(|batch| {
                                let control = self.query_control.clone();
                                scope.spawn(move || {
                                    let storage = ControlledStorage {
                                        storage: backend.read(),
                                        control: control.as_ref(),
                                    };
                                    let rows = policy.run(|| {
                                        invoke_transaction_body(batch, imports, |row| {
                                            if nested.finish {
                                                evaluate_plan_rows(
                                                    &storage,
                                                    nested,
                                                    params,
                                                    vec![row],
                                                )?;
                                                return Ok(Vec::new());
                                            }
                                            execute_with_rows(
                                                &storage,
                                                (**nested).clone(),
                                                params,
                                                vec![row],
                                            )
                                            .map(query_result_to_rows)
                                        })
                                    })?;
                                    Ok(TransactionBatchResult { rows, id: None })
                                })
                            })
                            .collect::<Vec<_>>();
                        workers
                            .into_iter()
                            .map(|worker| {
                                worker.join().unwrap_or_else(|_| {
                                    Err(Error::Execution(
                                        "transaction subquery worker panicked".to_owned(),
                                    ))
                                })
                            })
                            .collect::<Vec<_>>()
                    })
                };
                let mut outputs = batch_results.into_iter();
                for batch in wave {
                    append_transaction_batch(
                        &mut results,
                        batch,
                        outputs.next(),
                        &output_columns,
                        transaction.status_variable.as_deref(),
                        policy.fallback,
                        &mut stopped,
                    )?;
                }
            }
        } else {
            for batch in batches {
                self.check_query_control()?;
                let output = if stopped {
                    None
                } else {
                    Some(policy.run(|| {
                        self.execute_transaction_batch(nested, imports, &batch, params, writes)
                    }))
                };
                append_transaction_batch(
                    &mut results,
                    batch,
                    output,
                    &output_columns,
                    transaction.status_variable.as_deref(),
                    policy.fallback,
                    &mut stopped,
                )?;
            }
        }
        if plan.finish || plan.returns.is_empty() {
            return Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
            });
        }
        project_plan_rows(&self.read_storage(), &plan, params, results)
    }

    fn execute_transaction_batch(
        &mut self,
        plan: &crate::cypher::planner::Plan,
        imports: &[String],
        batch: &[Row],
        params: &Params,
        writes: bool,
    ) -> Result<TransactionBatchResult> {
        let id = if writes {
            let id = next_transaction_id()?;
            self.backend
                .begin_transaction(None, None, None, None, None, Some(id))?;
            Some(id)
        } else {
            None
        };
        let result = invoke_transaction_body(batch, imports, |row| {
            self.execute_plan_with_rows(plan.clone(), params, vec![row])
                .map(query_result_to_rows)
        });
        match result {
            Ok(rows) => {
                if writes {
                    self.backend.commit_transaction()?;
                }
                Ok(TransactionBatchResult { rows, id })
            }
            Err(error) => {
                if writes {
                    self.backend.mark_transaction_failed();
                    self.backend.rollback_transaction()?;
                }
                Err(error)
            }
        }
    }

    fn execute_schema_commands(&mut self, commands: &[SchemaCommand]) -> Result<QueryResult> {
        for command in commands {
            match command {
                SchemaCommand::CreateIndex {
                    name,
                    index_type,
                    entity_type,
                    entity_token,
                    property_keys,
                    if_not_exists,
                    options: _,
                } => {
                    self.write_storage()?
                        .create_schema_index(SchemaIndexMutation {
                            name: name.clone(),
                            index_type: index_type.clone(),
                            entity_type: *entity_type,
                            entity_tokens: vec![entity_token.clone()],
                            property_keys: property_keys.clone(),
                            if_not_exists: *if_not_exists,
                        })?;
                }
                SchemaCommand::DropIndex { name, if_exists } => {
                    let exists = self
                        .read_storage()
                        .schema_metadata()
                        .is_some_and(|metadata| {
                            metadata.indexes.iter().any(|index| index.name == *name)
                        });
                    if exists || !if_exists {
                        self.write_storage()?.drop_schema_index(name)?;
                    }
                }
                SchemaCommand::CreateConstraint {
                    name,
                    entity_type,
                    entity_token,
                    property_keys,
                    constraint_type,
                } => {
                    self.write_storage()?
                        .create_schema_constraint(SchemaConstraintMutation {
                            name: name.clone(),
                            constraint_type: constraint_type.clone(),
                            entity_type: *entity_type,
                            entity_token: entity_token.clone(),
                            property_keys: property_keys.clone(),
                        })?;
                }
                SchemaCommand::DropConstraint { name, if_exists } => {
                    let exists = self
                        .read_storage()
                        .schema_metadata()
                        .is_some_and(|metadata| {
                            metadata
                                .constraints
                                .iter()
                                .any(|constraint| constraint.name == *name)
                        });
                    if exists || !if_exists {
                        self.write_storage()?.drop_schema_constraint(name)?;
                    }
                }
                SchemaCommand::Unsupported(command) => {
                    return Err(Error::UnsupportedQueryFeature(format!(
                        "schema command backend: {command}"
                    )));
                }
            }
        }
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
        })
    }

    fn execute_admin_commands(
        &self,
        commands: &[AdminCommand],
        params: &Params,
    ) -> Result<QueryResult> {
        if commands.len() != 1 {
            return Err(Error::UnsupportedQueryFeature(
                "multiple administration commands in one statement".to_owned(),
            ));
        }
        match &commands[0] {
            AdminCommand::Show(show) => self.execute_show(show, params),
            AdminCommand::ShowDatabases => {
                let storage = self.read_storage();
                let metadata = storage.database_metadata().ok_or_else(|| {
                    Error::Execution("database metadata is unavailable".to_owned())
                })?;
                let database_id = metadata
                    .external_store_id
                    .iter()
                    .map(|byte| format!("{byte:02X}"))
                    .collect::<String>();
                Ok(QueryResult {
                    columns: [
                        "name",
                        "type",
                        "aliases",
                        "access",
                        "databaseID",
                        "serverID",
                        "address",
                        "role",
                        "writer",
                        "requestedStatus",
                        "currentStatus",
                        "statusMessage",
                        "default",
                        "home",
                        "currentPrimariesCount",
                        "currentSecondariesCount",
                        "currentPropertyShardReplicas",
                        "requestedPrimariesCount",
                        "requestedSecondariesCount",
                        "requestedPropertyShardReplicas",
                        "creationTime",
                        "lastStartTime",
                        "lastStopTime",
                        "store",
                        "lastCommittedTxn",
                        "replicationLag",
                        "shardTxnLag",
                        "constituents",
                        "graphShards",
                        "propertyShards",
                        "defaultLanguage",
                        "options",
                    ]
                    .into_iter()
                    .map(str::to_owned)
                    .collect(),
                    rows: vec![Record {
                        values: vec![
                            Value::String(metadata.name.clone()),
                            Value::String("standard".to_owned()),
                            Value::List(Vec::new()),
                            Value::String("read-write".to_owned()),
                            Value::String(database_id),
                            Value::String("embedded".to_owned()),
                            Value::String("embedded".to_owned()),
                            Value::String("primary".to_owned()),
                            Value::Boolean(true),
                            Value::String("Online".to_owned()),
                            Value::String("Online".to_owned()),
                            Value::String("Database is available".to_owned()),
                            Value::Boolean(true),
                            Value::Boolean(true),
                            Value::Integer(1),
                            Value::Integer(0),
                            Value::Integer(0),
                            Value::Integer(1),
                            Value::Integer(0),
                            Value::Integer(0),
                            Value::Integer(metadata.creation_time_millis),
                            Value::Null,
                            Value::Null,
                            Value::String("record".to_owned()),
                            Value::Null,
                            Value::Integer(0),
                            Value::Integer(0),
                            Value::List(Vec::new()),
                            Value::Integer(1),
                            Value::Integer(0),
                            Value::String("CYPHER 25".to_owned()),
                            Value::Map(BTreeMap::new()),
                        ],
                    }],
                })
            }
            AdminCommand::ShowIndexes => {
                let storage = self.read_storage();
                let metadata = storage
                    .schema_metadata()
                    .ok_or_else(|| Error::Execution("schema metadata is unavailable".to_owned()))?;
                let rows = metadata
                    .indexes
                    .iter()
                    .map(|index| Record {
                        values: vec![
                            Value::String(index.name.clone()),
                            Value::String(index.index_type.clone()),
                            Value::List(
                                index
                                    .schema
                                    .entity_tokens
                                    .iter()
                                    .cloned()
                                    .map(Value::String)
                                    .collect(),
                            ),
                            Value::List(
                                index
                                    .schema
                                    .property_keys
                                    .iter()
                                    .cloned()
                                    .map(Value::String)
                                    .collect(),
                            ),
                        ],
                    })
                    .collect();
                Ok(QueryResult {
                    columns: vec![
                        "name".to_owned(),
                        "type".to_owned(),
                        "labelsOrTypes".to_owned(),
                        "properties".to_owned(),
                    ],
                    rows,
                })
            }
            AdminCommand::ShowConstraints => {
                let storage = self.read_storage();
                let metadata = storage
                    .schema_metadata()
                    .ok_or_else(|| Error::Execution("schema metadata is unavailable".to_owned()))?;
                let rows = metadata
                    .constraints
                    .iter()
                    .map(|constraint| Record {
                        values: vec![
                            Value::String(constraint.name.clone()),
                            Value::String(constraint.constraint_type.clone()),
                            Value::List(
                                constraint
                                    .schema
                                    .entity_tokens
                                    .iter()
                                    .cloned()
                                    .map(Value::String)
                                    .collect(),
                            ),
                            Value::List(
                                constraint
                                    .schema
                                    .property_keys
                                    .iter()
                                    .cloned()
                                    .map(Value::String)
                                    .collect(),
                            ),
                        ],
                    })
                    .collect();
                Ok(QueryResult {
                    columns: vec![
                        "name".to_owned(),
                        "type".to_owned(),
                        "labelsOrTypes".to_owned(),
                        "properties".to_owned(),
                    ],
                    rows,
                })
            }
            AdminCommand::ShowProcedures | AdminCommand::ShowFunctions => {
                let functions = matches!(commands[0], AdminCommand::ShowFunctions);
                if functions {
                    let columns = vec![
                        "name",
                        "category",
                        "description",
                        "signature",
                        "isBuiltIn",
                        "argumentDescription",
                        "returnDescription",
                        "aggregating",
                        "rolesExecution",
                        "rolesBoostedExecution",
                        "isDeprecated",
                        "deprecatedBy",
                    ]
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                    let rows = crate::cypher::procedure::function_catalog()
                        .iter()
                        .map(|(name, description)| Record {
                            values: vec![
                                Value::String((*name).to_owned()),
                                Value::String("BUILT-IN".to_owned()),
                                Value::String((*description).to_owned()),
                                Value::Null,
                                Value::Boolean(true),
                                Value::Null,
                                Value::Null,
                                Value::Boolean(false),
                                Value::Null,
                                Value::Null,
                                Value::Boolean(false),
                                Value::Null,
                            ],
                        })
                        .collect::<Vec<_>>();
                    Ok(QueryResult { columns, rows })
                } else {
                    let columns = vec![
                        "name",
                        "description",
                        "mode",
                        "worksOnSystem",
                        "signature",
                        "argumentDescription",
                        "returnDescription",
                        "admin",
                        "rolesExecution",
                        "rolesBoostedExecution",
                        "isDeprecated",
                        "deprecatedBy",
                        "option",
                    ]
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                    let rows = crate::cypher::procedure::catalog()
                        .iter()
                        .map(|procedure| Record {
                            values: vec![
                                Value::String(procedure.name.to_owned()),
                                Value::String(procedure.description.to_owned()),
                                Value::String(procedure.mode.to_string()),
                                Value::Boolean(false),
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::Boolean(false),
                                Value::Null,
                                Value::Null,
                                Value::Boolean(false),
                                Value::Null,
                                Value::Null,
                            ],
                        })
                        .collect();
                    Ok(QueryResult { columns, rows })
                }
            }
            AdminCommand::ShowSupportedPrivileges => {
                let privileges = [
                    ("MATCH", "Read graph data."),
                    ("TRAVERSE", "Traverse graph relationships."),
                    ("READ", "Read graph properties."),
                    ("WRITE", "Write graph data."),
                    ("CREATE", "Create graph entities."),
                    ("DELETE", "Delete graph entities."),
                    ("EXECUTE", "Execute procedures and functions."),
                ];
                Ok(QueryResult {
                    columns: vec![
                        "action".to_owned(),
                        "qualifier".to_owned(),
                        "target".to_owned(),
                        "scope".to_owned(),
                        "description".to_owned(),
                    ],
                    rows: privileges
                        .into_iter()
                        .map(|(action, description)| Record {
                            values: vec![
                                Value::String(action.to_owned()),
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::String(description.to_owned()),
                            ],
                        })
                        .collect(),
                })
            }
            AdminCommand::ShowServers => Ok(QueryResult {
                columns: vec![
                    "name".to_owned(),
                    "address".to_owned(),
                    "state".to_owned(),
                    "health".to_owned(),
                    "hosting".to_owned(),
                    "versions".to_owned(),
                ],
                rows: vec![Record {
                    values: vec![
                        Value::String("embedded".to_owned()),
                        Value::String("embedded".to_owned()),
                        Value::String("Available".to_owned()),
                        Value::String("Available".to_owned()),
                        Value::List(vec![Value::String("neo4j".to_owned())]),
                        Value::List(vec![Value::String("littlegraph".to_owned())]),
                    ],
                }],
            }),
            AdminCommand::ShowCurrentUser => Ok(QueryResult {
                columns: vec![
                    "user".to_owned(),
                    "roles".to_owned(),
                    "passwordChangeRequired".to_owned(),
                    "suspended".to_owned(),
                    "home".to_owned(),
                    "tags".to_owned(),
                ],
                rows: vec![Record {
                    values: vec![
                        Value::String("anonymous".to_owned()),
                        Value::List(vec![Value::String("reader".to_owned())]),
                        Value::Boolean(false),
                        Value::Boolean(false),
                        Value::Null,
                        Value::List(Vec::new()),
                    ],
                }],
            }),
            AdminCommand::ShowTransactions => Ok(QueryResult {
                columns: vec![
                    "transactionId".to_owned(),
                    "username".to_owned(),
                    "status".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::ShowAliases => Ok(QueryResult {
                columns: vec![
                    "name".to_owned(),
                    "composite".to_owned(),
                    "database".to_owned(),
                    "location".to_owned(),
                    "url".to_owned(),
                    "credentials".to_owned(),
                    "user".to_owned(),
                    "driver".to_owned(),
                    "properties".to_owned(),
                    "defaultLanguage".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::ShowUsers => Ok(QueryResult {
                columns: vec![
                    "user".to_owned(),
                    "roles".to_owned(),
                    "passwordChangeRequired".to_owned(),
                    "suspended".to_owned(),
                    "home".to_owned(),
                    "tags".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::ShowUsersWithAuth => Ok(QueryResult {
                columns: vec![
                    "user".to_owned(),
                    "roles".to_owned(),
                    "passwordChangeRequired".to_owned(),
                    "suspended".to_owned(),
                    "home".to_owned(),
                    "provider".to_owned(),
                    "auth".to_owned(),
                    "tags".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::ShowRoles => Ok(QueryResult {
                columns: vec![
                    "role".to_owned(),
                    "member".to_owned(),
                    "authRule".to_owned(),
                    "command".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::ShowSettings => Ok(QueryResult {
                columns: vec![
                    "name".to_owned(),
                    "value".to_owned(),
                    "isDynamic".to_owned(),
                    "defaultValue".to_owned(),
                    "description".to_owned(),
                    "startupValue".to_owned(),
                    "isExplicitlySet".to_owned(),
                    "validValues".to_owned(),
                    "isDeprecated".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::ShowPrivileges => Ok(QueryResult {
                columns: vec![
                    "access".to_owned(),
                    "action".to_owned(),
                    "resource".to_owned(),
                    "graph".to_owned(),
                    "segment".to_owned(),
                    "role".to_owned(),
                    "immutable".to_owned(),
                    "user".to_owned(),
                    "command".to_owned(),
                    "users".to_owned(),
                ],
                rows: Vec::new(),
            }),
            AdminCommand::Unsupported(command) => Err(Error::UnsupportedQueryFeature(format!(
                "administration command backend: {command}"
            ))),
        }
    }

    fn execute_show(&self, show: &ShowCommand, params: &Params) -> Result<QueryResult> {
        let storage = self.read_storage();
        let mut result = match show.source {
            AdminCommand::ShowIndexes | AdminCommand::ShowConstraints => {
                let metadata = storage
                    .schema_metadata()
                    .ok_or_else(|| Error::Execution("schema metadata is unavailable".to_owned()))?;
                show_schema_rows(metadata, show)
            }
            _ => self.execute_admin_commands(std::slice::from_ref(&show.source), params)?,
        };
        match &show.filter {
            Some(ShowFilter::Database(expression)) => {
                let value = evaluate_row_expression(&storage, &Row::new(), expression, params)?;
                let Value::String(database) = value else {
                    return Err(Error::Validation(
                        "SHOW DATABASE requires a database name".to_owned(),
                    ));
                };
                result.rows.retain(|row| {
                    matches!(&row.values[0], Value::String(name) if name.eq_ignore_ascii_case(&database))
                });
            }
            Some(ShowFilter::UserDefinedFunctions) => result.rows.clear(),
            _ => {}
        }
        let plan =
            crate::cypher::planner::plan_with_bindings(show.projection.clone(), &result.columns)?;
        execute_with_rows(&storage, plan, params, query_result_to_rows(result))
    }

    fn execute_plan_without_next(
        &mut self,
        plan: crate::cypher::planner::Plan,
        params: &Params,
    ) -> Result<QueryResult> {
        if !plan.transaction_subqueries.is_empty() {
            validate_graph_selection(&self.read_storage(), plan.graph_selection.as_ref(), params)?;
            if plan.transaction_subqueries.len() != 1 {
                return Err(Error::UnsupportedQueryFeature(
                    "multiple transaction subqueries in one query".to_owned(),
                ));
            }
            return self.execute_transaction_subquery(plan, params);
        }
        if !plan.schema_commands.is_empty() {
            return self.execute_schema_commands(&plan.schema_commands);
        }
        if !plan.admin_commands.is_empty() {
            return self.execute_admin_commands(&plan.admin_commands, params);
        }
        validate_graph_selection(&self.read_storage(), plan.graph_selection.as_ref(), params)?;
        if plan.update.is_some() {
            let has_next_segment = !plan.next_segments.is_empty();
            return self.execute_row_update(plan, params, vec![Row::new()], has_next_segment);
        }
        if Self::plan_has_writes(&plan) {
            return self.execute_segment_writes(plan, params, vec![Row::new()]);
        }
        if plan.finish {
            return Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
            });
        }
        execute(&self.read_storage(), plan, params)
    }

    fn has_write_procedure(plan: &crate::cypher::planner::Plan) -> bool {
        plan.procedure_calls
            .iter()
            .chain(&plan.post_with_procedure_calls)
            .chain(&plan.post_with_with_procedure_calls)
            .any(|call| call.mode == ProcedureMode::Write)
    }

    fn plan_has_write_call_subquery(plan: &crate::cypher::planner::Plan) -> bool {
        plan.calls
            .iter()
            .chain(plan.post_with_with_calls.iter())
            .any(|call| {
                plan_has_row_update(&call.plan)
                    || Self::has_write_procedure(&call.plan)
                    || Self::plan_has_write_call_subquery(&call.plan)
            })
    }

    fn plan_has_writes(plan: &crate::cypher::planner::Plan) -> bool {
        Self::has_write_procedure(plan) || Self::plan_has_write_call_subquery(plan)
    }

    fn execute_call_subquery_rows(
        &mut self,
        mut rows: Vec<Row>,
        calls: &[crate::cypher::planner::PlannedCallSubquery],
        params: &Params,
    ) -> Result<Vec<Row>> {
        for call in calls {
            let mut next_rows = Vec::new();
            for row in rows {
                self.check_query_control()?;
                let imported = call
                    .imports
                    .iter()
                    .map(|name| {
                        (
                            name.clone(),
                            row.get(name).cloned().unwrap_or(Binding::Null),
                        )
                    })
                    .collect();
                let result =
                    self.execute_plan_with_rows(call.plan.clone(), params, vec![imported])?;
                if call.output_columns.is_empty() {
                    next_rows.push(row);
                } else if result.rows.is_empty() && call.optional {
                    let mut null_row = row;
                    for column in &call.output_columns {
                        null_row.entry(column.clone()).or_insert(Binding::Null);
                    }
                    next_rows.push(null_row);
                } else {
                    for call_row in query_result_to_rows(result) {
                        let mut merged = row.clone();
                        merged.extend(call_row);
                        next_rows.push(merged);
                    }
                }
            }
            rows = next_rows;
        }
        Ok(rows)
    }

    fn execute_segment_writes(
        &mut self,
        mut plan: crate::cypher::planner::Plan,
        params: &Params,
        input: Vec<Row>,
    ) -> Result<QueryResult> {
        let calls = std::mem::take(&mut plan.calls);
        let post_with_with_calls = std::mem::take(&mut plan.post_with_with_calls);
        let rows = evaluate_initial_inputs(&self.read_storage(), &plan, params, input)?;
        let rows = self.execute_procedure_stage(&plan.procedure_calls, params, rows)?;
        let rows = evaluate_first_with_inputs(&self.read_storage(), &plan, params, rows)?;
        let rows = self.execute_procedure_stage(&plan.post_with_procedure_calls, params, rows)?;
        let rows = evaluate_post_with_procedure_inputs(&self.read_storage(), &plan, params, rows)?;
        let rows = self.execute_call_subquery_rows(rows, &calls, params)?;
        let rows = evaluate_second_with_tail(&self.read_storage(), &plan, params, rows)?;
        let rows =
            self.execute_procedure_stage(&plan.post_with_with_procedure_calls, params, rows)?;
        let rows =
            evaluate_post_with_with_procedure_inputs(&self.read_storage(), &plan, params, rows)?;
        let rows = self.execute_call_subquery_rows(rows, &post_with_with_calls, params)?;
        let rows = evaluate_post_call_inputs(&self.read_storage(), &plan, params, rows)?;
        if plan.finish || plan.returns.is_empty() {
            return Ok(QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
            });
        }
        project_plan_rows(&self.read_storage(), &plan, params, rows)
    }

    fn execute_procedure_stage(
        &mut self,
        calls: &[crate::cypher::planner::PlannedProcedureCall],
        params: &Params,
        mut rows: Vec<Row>,
    ) -> Result<Vec<Row>> {
        for call in calls {
            let signature = resolve_procedure(&call.name)?;
            match signature.handler {
                ProcedureHandler::Read(_) => {
                    rows = apply_procedure_call(&self.read_storage(), params, rows, call)?;
                }
                ProcedureHandler::Write(handler) => {
                    for row in &rows {
                        self.check_query_control()?;
                        let args = evaluate_procedure_arguments(
                            &self.read_storage(),
                            params,
                            row,
                            call,
                            signature,
                        )?;
                        handler(self.write_storage()?, &args)?;
                    }
                }
            }
        }
        Ok(rows)
    }

    fn check_query_control(&self) -> Result<()> {
        self.query_control
            .as_ref()
            .map_or(Ok(()), QueryControl::check)
    }

    fn execute_controlled_statement(
        &mut self,
        statement: Statement,
        options: &QueryOptions,
        params: &Params,
        control: QueryControl,
    ) -> Result<QueryResult> {
        debug_assert!(self.query_control.is_none());
        self.query_control = Some(control);
        let result = self.execute_statement(statement, options, params);
        self.query_control = None;
        result
    }

    fn write_storage(&mut self) -> Result<&mut dyn WritableStorage> {
        self.backend.write()
    }

    fn execute_create(&mut self, create: CreateStatement, params: &Params) -> Result<QueryResult> {
        let variable = create.node.variable.clone();
        let mut properties = create_properties(&self.read_storage(), &create.node, params)?;
        properties.retain(|_, value| !matches!(value, Value::Null));
        let node_id = self
            .write_storage()?
            .create_node(create.node.labels.clone(), properties)?;
        let returns = create_returns(&create.returns, variable.as_deref())?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let row = returns
            .iter()
            .map(|item| {
                project_created_item(
                    &self.read_storage(),
                    node_id,
                    variable.as_deref(),
                    item,
                    params,
                )
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult {
            columns,
            rows: vec![Record { values: row }],
        })
    }

    fn execute_replace(
        &mut self,
        replace: CreateStatement,
        params: &Params,
    ) -> Result<QueryResult> {
        // cypher-rs-zk exposes REPLACE through a dedicated backend hook. The
        // embedded record backend has the same graph-pattern materialization
        // available as CREATE, so keep the statement dispatch distinct while
        // using that existing implementation until replacement-specific
        // storage semantics are defined.
        self.execute_create(replace, params)
    }

    fn execute_replace_matched_node(
        &mut self,
        replace: crate::cypher::ast::ReplaceMatchedNodeStatement,
        params: &Params,
    ) -> Result<QueryResult> {
        let variable = replace.node.variable.clone().ok_or_else(|| {
            Error::Validation("matched REPLACE requires a node variable".to_owned())
        })?;
        let target_query = query_from_matches(
            replace.matches,
            ReturnProjection::Items(vec![ReturnItem {
                expression: ReturnExpression::ElementId(variable.clone()),
                alias: Some(variable.clone()),
            }]),
        )?;
        let targets = self.execute_plan(plan(target_query)?, params)?;
        let returns = create_returns(&replace.returns, Some(&variable))?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let mut rows = Vec::new();
        for record in targets.rows {
            let Some(Value::String(external_id)) = record.values.first() else {
                continue;
            };
            let old_id = self
                .read_storage()
                .node_by_external_id(external_id)
                .ok_or_else(|| {
                    Error::Validation("REPLACE node is no longer available".to_owned())
                })?;
            self.write_storage()?.detach_delete_node(old_id)?;
            let properties = create_properties(&self.read_storage(), &replace.node, params)?;
            let new_id = self
                .write_storage()?
                .create_node(replace.node.labels.clone(), properties)?;
            let values = returns
                .iter()
                .map(|item| {
                    project_created_item(
                        &self.read_storage(),
                        new_id,
                        Some(&variable),
                        item,
                        params,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            rows.push(Record { values });
        }
        Ok(QueryResult { columns, rows })
    }

    fn execute_replace_matched_relationship(
        &mut self,
        replace: ReplaceMatchedRelationshipStatement,
        params: &Params,
    ) -> Result<QueryResult> {
        let create_patterns = relationship_create_patterns(&replace.pattern)?;
        if create_patterns.len() != 1 {
            return Err(Error::UnsupportedWriteQuery(
                "matched relationship REPLACE supports one relationship".to_owned(),
            ));
        }
        let create_pattern = &create_patterns[0];
        let mut variables = vec![
            create_pattern.start_variable.clone(),
            create_pattern.end_variable.clone(),
            replace.relationship_variable.clone(),
        ];
        variables.dedup();
        let target_query = query_from_matches(
            replace.matches,
            ReturnProjection::Items(element_id_return_items(&variables)),
        )?;
        let targets = self.execute_plan(plan(target_query)?, params)?;
        let relationship_variables = relationship_create_variables(&create_patterns);
        let returns = create_relationship_returns(
            &replace.returns,
            replace.pattern.variable.as_deref(),
            &relationship_variables,
        )?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let mut rows = Vec::new();
        let relationship_set = BTreeSet::from([replace.relationship_variable.clone()]);
        for record in targets.rows {
            self.check_query_control()?;
            let ids = entity_ids_from_row(
                &self.read_storage(),
                &targets.columns,
                &record,
                &relationship_set,
            )?;
            let old_id = match ids.get(&replace.relationship_variable) {
                Some(EntityId::Relationship(id)) => *id,
                _ => {
                    return Err(Error::Validation(
                        "matched relationship REPLACE target is not a relationship".to_owned(),
                    ))
                }
            };
            let relationship_type = relationship_create_type(&create_pattern.relationship)?;
            let properties = relationship_properties_with_entities(
                &self.read_storage(),
                &ids,
                &create_pattern.relationship,
                params,
            )?;
            let old_type = self
                .read_storage()
                .relationship(old_id)
                .map(|relationship| relationship.r#type.clone())
                .ok_or_else(|| {
                    Error::Validation("matched relationship no longer exists".to_owned())
                })?;
            if old_type != relationship_type {
                return Err(Error::UnsupportedWriteQuery(
                    "matched relationship REPLACE cannot change relationship type".to_owned(),
                ));
            }
            self.write_storage()?
                .replace_relationship_properties(old_id, properties)?;
            let new_id = old_id;
            let created = CreatedRelationshipRow {
                relationships: BTreeMap::from([(
                    create_pattern
                        .relationship
                        .variable
                        .clone()
                        .unwrap_or_else(|| replace.relationship_variable.clone()),
                    new_id,
                )]),
                ..CreatedRelationshipRow::default()
            };
            let values = returns
                .iter()
                .map(|item| {
                    project_created_relationships_item(&self.read_storage(), &created, item, params)
                })
                .collect::<Result<Vec<_>>>()?;
            rows.push(Record { values });
        }
        Ok(QueryResult { columns, rows })
    }

    fn execute_create_relationship(
        &mut self,
        create: CreateRelationshipStatement,
        params: &Params,
    ) -> Result<QueryResult> {
        let create_patterns = relationship_create_patterns(&create.pattern)?;
        let relationship_variables = relationship_create_variables(&create_patterns);
        let endpoint_variables = relationship_create_endpoint_variables(&create_patterns);
        let endpoint_query = query_from_matches(
            create.matches.clone(),
            ReturnProjection::Items(element_id_return_items(&endpoint_variables)),
        )?;
        let endpoint_result = self.execute_plan(plan(endpoint_query)?, params)?;
        let mut created_relationships = Vec::new();

        for row in endpoint_result.rows {
            self.check_query_control()?;
            let ids = entity_ids_from_row(
                &self.read_storage(),
                &endpoint_result.columns,
                &row,
                &BTreeSet::new(),
            )?;
            let mut created_row = CreatedRelationshipRow::default();
            let mut path_nodes = Vec::new();
            let mut path_relationships = Vec::new();
            if create.pattern.variable.is_some() {
                let start_id =
                    node_id_from_entities(&ids, &create_patterns[0].start_variable, "start")?;
                path_nodes.push(start_id);
            }

            for create_pattern in &create_patterns {
                self.check_query_control()?;
                let start = node_id_from_entities(&ids, &create_pattern.start_variable, "start")?;
                let end = node_id_from_entities(&ids, &create_pattern.end_variable, "end")?;
                let (start, end) =
                    relationship_write_endpoints(start, end, create_pattern.relationship.direction);
                let relationship_type = relationship_create_type(&create_pattern.relationship)?;
                let mut properties = relationship_properties_with_entities(
                    &self.read_storage(),
                    &ids,
                    &create_pattern.relationship,
                    params,
                )?;
                properties.retain(|_, value| !matches!(value, Value::Null));
                let relationship_id = self.write_storage()?.create_relationship(
                    start,
                    end,
                    relationship_type,
                    properties,
                )?;
                if let Some(variable) = &create_pattern.relationship.variable {
                    created_row
                        .relationships
                        .insert(variable.clone(), relationship_id);
                }
                if create.pattern.variable.is_some() {
                    let end_id = node_id_from_entities(&ids, &create_pattern.end_variable, "end")?;
                    path_nodes.push(end_id);
                    path_relationships.push(relationship_id);
                }
            }
            if let Some(variable) = &create.pattern.variable {
                created_row.path = Some(CreatedPath {
                    variable: variable.clone(),
                    nodes: path_nodes,
                    relationships: path_relationships,
                });
            }

            created_relationships.push(created_row);
        }

        let returns = create_relationship_returns(
            &create.returns,
            create.pattern.variable.as_deref(),
            &relationship_variables,
        )?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let rows = created_relationships
            .iter()
            .map(|relationship_ids| {
                returns
                    .iter()
                    .map(|item| {
                        project_created_relationships_item(
                            &self.read_storage(),
                            relationship_ids,
                            item,
                            params,
                        )
                    })
                    .collect::<Result<Vec<_>>>()
                    .map(|values| Record { values })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult { columns, rows })
    }

    fn execute_replace_relationship(
        &mut self,
        replace: CreateRelationshipStatement,
        params: &Params,
    ) -> Result<QueryResult> {
        // See execute_replace. Relationship REPLACE uses the existing
        // relationship materialization backend and retains its own dispatch
        // variant for callers and future storage-specific behavior.
        self.execute_create_relationship(replace, params)
    }

    fn execute_set(&mut self, set: SetStatement, params: &Params) -> Result<QueryResult> {
        let relationship_variables = matched_relationship_variables(&set.matches);
        let target_variables = set
            .items
            .iter()
            .map(set_item_variable)
            .collect::<BTreeSet<_>>();
        let target_items = target_variables
            .iter()
            .map(|variable| ReturnItem {
                expression: ReturnExpression::ElementId(variable.clone()),
                alias: Some(variable.clone()),
            })
            .collect::<Vec<_>>();
        let target_query =
            query_from_matches(set.matches.clone(), ReturnProjection::Items(target_items))?;
        let target_result = self.execute_plan(plan(target_query)?, params)?;
        let mut matched_rows = Vec::<BTreeMap<String, EntityId>>::new();

        for row in &target_result.rows {
            self.check_query_control()?;
            let mut ids = BTreeMap::new();
            for (index, variable) in target_result.columns.iter().enumerate() {
                match row.values.get(index) {
                    Some(Value::String(external_id)) => {
                        let entity_id = entity_id_from_external_id(
                            &self.read_storage(),
                            external_id,
                            relationship_variables.contains(variable),
                        )?;
                        ids.insert(variable.clone(), entity_id);
                    }
                    Some(Value::Null) => {}
                    _ => {
                        return Err(Error::Validation(
                            "SET currently supports node and relationship property assignments"
                                .to_string(),
                        ))
                    }
                }
            }
            matched_rows.push(ids);
        }

        for ids in &matched_rows {
            self.check_query_control()?;
            for item in &set.items {
                let Some(entity_id) = ids.get(&set_item_variable(item)).copied() else {
                    continue;
                };
                apply_set_item(self.write_storage()?, ids, entity_id, item, params)?;
            }
        }

        let returns = set_returns(&set.returns, &target_variables)?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let rows = matched_rows
            .iter()
            .map(|ids| {
                returns
                    .iter()
                    .map(|item| project_set_item(&self.read_storage(), ids, item, params))
                    .collect::<Result<Vec<_>>>()
                    .map(|values| Record { values })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult { columns, rows })
    }

    fn execute_foreach(
        &mut self,
        foreach: ForeachStatement,
        params: &Params,
    ) -> Result<QueryResult> {
        let relationship_variables = matched_relationship_variables(&foreach.matches);
        let mut target_variables = BTreeSet::<String>::new();
        for item in &foreach.items {
            target_variables.insert(set_item_variable(item));
            target_variables.extend(collect_set_item_variables(item));
        }
        for variable in collect_expression_variables(&foreach.expression) {
            target_variables.insert(variable);
        }
        target_variables.remove(&foreach.variable);

        let target_items = target_variables
            .iter()
            .map(|variable| ReturnItem {
                expression: ReturnExpression::ElementId(variable.clone()),
                alias: Some(variable.clone()),
            })
            .collect::<Vec<_>>();
        let target_query = query_from_matches(
            foreach.matches.clone(),
            ReturnProjection::Items(target_items),
        )?;
        let target_result = self.execute_plan(plan(target_query)?, params)?;
        let mut matched_rows = Vec::<BTreeMap<String, EntityId>>::new();

        for row in &target_result.rows {
            self.check_query_control()?;
            let ids = entity_ids_from_row(
                &self.read_storage(),
                &target_result.columns,
                row,
                &relationship_variables,
            )?;
            matched_rows.push(ids);
        }

        for ids in &matched_rows {
            self.check_query_control()?;
            let list_value = evaluate_write_expression_with_entities(
                &self.read_storage(),
                ids,
                &foreach.expression,
                params,
            )?;
            let Value::List(values) = list_value else {
                return Err(Error::Validation(
                    "FOREACH expression must evaluate to a list".to_string(),
                ));
            };

            for value in values {
                self.check_query_control()?;
                for item in &foreach.items {
                    let Some(entity_id) = ids.get(&set_item_variable(item)).copied() else {
                        continue;
                    };
                    let item = substitute_set_item_value(item, &foreach.variable, &value);
                    apply_set_item(self.write_storage()?, ids, entity_id, &item, params)?;
                }
            }
        }

        let returns = set_returns(&foreach.returns, &target_variables)?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let rows = matched_rows
            .iter()
            .map(|ids| {
                returns
                    .iter()
                    .map(|item| project_set_item(&self.read_storage(), ids, item, params))
                    .collect::<Result<Vec<_>>>()
                    .map(|values| Record { values })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult { columns, rows })
    }

    fn execute_delete(&mut self, delete: DeleteStatement, params: &Params) -> Result<QueryResult> {
        let relationship_variables = matched_relationship_variables(&delete.matches);
        let target_items = delete
            .variables
            .iter()
            .map(|variable| ReturnItem {
                expression: ReturnExpression::ElementId(variable.clone()),
                alias: Some(variable.clone()),
            })
            .collect::<Vec<_>>();
        let target_query = query_from_matches(
            delete.matches.clone(),
            ReturnProjection::Items(target_items),
        )?;
        let target_result = self.execute_plan(plan(target_query)?, params)?;
        let mut relationship_ids = BTreeSet::new();
        let mut node_ids = BTreeSet::new();

        for row in &target_result.rows {
            self.check_query_control()?;
            for (variable, value) in delete.variables.iter().zip(&row.values) {
                let Value::String(external_id) = value else {
                    continue;
                };
                if relationship_variables.contains(variable) {
                    let relationship_id = self
                        .read_storage()
                        .relationship_by_external_id(external_id)
                        .ok_or_else(|| {
                            Error::Validation(format!(
                                "DELETE relationship `{variable}` is no longer available"
                            ))
                        })?;
                    relationship_ids.insert(relationship_id);
                } else {
                    let node_id = self
                        .read_storage()
                        .node_by_external_id(external_id)
                        .ok_or_else(|| {
                            Error::Validation(format!(
                                "DELETE node `{variable}` is no longer available"
                            ))
                        })?;
                    node_ids.insert(node_id);
                }
            }
        }

        self.delete_entities(relationship_ids, node_ids, delete.detach)?;
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
        })
    }

    fn delete_entities(
        &mut self,
        relationship_ids: BTreeSet<RelationshipId>,
        node_ids: BTreeSet<NodeId>,
        detach: bool,
    ) -> Result<()> {
        for relationship_id in relationship_ids {
            self.check_query_control()?;
            self.write_storage()?.delete_relationship(relationship_id)?;
        }
        for node_id in node_ids {
            self.check_query_control()?;
            if detach {
                self.write_storage()?.detach_delete_node(node_id)?;
            } else {
                self.write_storage()?.delete_node(node_id)?;
            }
        }

        Ok(())
    }

    fn execute_remove(&mut self, remove: RemoveStatement, params: &Params) -> Result<QueryResult> {
        let relationship_variables = matched_relationship_variables(&remove.matches);
        let target_variables = remove
            .items
            .iter()
            .map(remove_item_variable)
            .collect::<BTreeSet<_>>();
        let target_items = target_variables
            .iter()
            .map(|variable| ReturnItem {
                expression: ReturnExpression::ElementId(variable.clone()),
                alias: Some(variable.clone()),
            })
            .collect::<Vec<_>>();
        let target_query = query_from_matches(
            remove.matches.clone(),
            ReturnProjection::Items(target_items),
        )?;
        let target_result = self.execute_plan(plan(target_query)?, params)?;
        let mut matched_rows = Vec::<BTreeMap<String, EntityId>>::new();

        for row in &target_result.rows {
            self.check_query_control()?;
            let mut ids = BTreeMap::new();
            for (index, variable) in target_result.columns.iter().enumerate() {
                match row.values.get(index) {
                    Some(Value::String(external_id)) => {
                        let entity_id = entity_id_from_external_id(
                            &self.read_storage(),
                            external_id,
                            relationship_variables.contains(variable),
                        )?;
                        ids.insert(variable.clone(), entity_id);
                    }
                    Some(Value::Null) => {}
                    _ => {
                        return Err(Error::Validation(
                            "REMOVE currently supports node and relationship property removals"
                                .to_string(),
                        ))
                    }
                }
            }
            matched_rows.push(ids);
        }

        for ids in &matched_rows {
            self.check_query_control()?;
            for item in &remove.items {
                let Some(entity_id) = ids.get(&remove_item_variable(item)).copied() else {
                    continue;
                };
                apply_remove_item(self.write_storage()?, entity_id, item)?;
            }
        }

        let returns = set_returns(&remove.returns, &target_variables)?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let rows = matched_rows
            .iter()
            .map(|ids| {
                returns
                    .iter()
                    .map(|item| project_set_item(&self.read_storage(), ids, item, params))
                    .collect::<Result<Vec<_>>>()
                    .map(|values| Record { values })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult { columns, rows })
    }

    fn execute_merge(&mut self, merge: MergeStatement, params: &Params) -> Result<QueryResult> {
        match merge {
            MergeStatement::Node {
                node,
                actions,
                returns,
            } => self.execute_merge_node(node, actions, returns, params),
            MergeStatement::Relationship {
                matches,
                pattern,
                actions,
                returns,
            } => self.execute_merge_relationship(matches, pattern, actions, returns, params),
        }
    }

    fn merge_node_with_properties(
        &mut self,
        node: &NodePattern,
        properties: Properties,
    ) -> Result<(NodeId, bool)> {
        validate_merge_properties(&properties)?;
        let (node_id, created) = match find_merge_node(&self.read_storage(), node, &properties)? {
            Some(node_id) => (node_id, false),
            None => (
                self.write_storage()?
                    .create_node(node.labels.clone(), properties)?,
                true,
            ),
        };
        Ok((node_id, created))
    }

    fn execute_row_merge_actions(
        &mut self,
        row: &Row,
        created: bool,
        actions: &[MergeAction],
        params: &Params,
    ) -> Result<()> {
        let branch = if created {
            MergeBranch::OnCreate
        } else {
            MergeBranch::OnMatch
        };
        for action in actions.iter().filter(|action| action.branch == branch) {
            self.execute_row_set_items(std::slice::from_ref(row), &action.items, params)?;
        }
        Ok(())
    }

    fn execute_merge_node(
        &mut self,
        node: NodePattern,
        actions: Vec<MergeAction>,
        returns: ReturnProjection,
        params: &Params,
    ) -> Result<QueryResult> {
        let variable = node.variable.clone();
        let properties = create_properties(&self.read_storage(), &node, params)?;
        let (node_id, created) = self.merge_node_with_properties(&node, properties)?;
        if let Some(variable) = variable.as_deref() {
            apply_merge_actions(
                self.write_storage()?,
                EntityId::Node(node_id),
                variable,
                created,
                &actions,
                params,
            )?;
        } else if !actions.is_empty() {
            return Err(Error::Validation(
                "MERGE actions require a pattern variable".to_string(),
            ));
        }
        let returns = create_returns(&returns, variable.as_deref())?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let row = returns
            .iter()
            .map(|item| {
                project_created_item(
                    &self.read_storage(),
                    node_id,
                    variable.as_deref(),
                    item,
                    params,
                )
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult {
            columns,
            rows: vec![Record { values: row }],
        })
    }

    fn execute_merge_relationship(
        &mut self,
        matches: Vec<MatchClause>,
        pattern: Pattern,
        actions: Vec<MergeAction>,
        returns: ReturnProjection,
        params: &Params,
    ) -> Result<QueryResult> {
        let merge_pattern = relationship_create_pattern(&pattern)?;
        let start_variable = merge_pattern.start_variable.clone();
        let end_variable = merge_pattern.end_variable.clone();
        let relationship_variable = merge_pattern.relationship.variable.clone();
        let endpoint_variables =
            relationship_merge_endpoint_variables(&matches, &start_variable, &end_variable);
        let endpoint_query = query_from_matches(
            matches,
            ReturnProjection::Items(element_id_return_items(&endpoint_variables)),
        )?;
        let endpoint_result = self.execute_plan(plan(endpoint_query)?, params)?;
        let relationship_type = relationship_create_type(&merge_pattern.relationship)?;
        let mut relationship_ids = Vec::new();

        for row in endpoint_result.rows {
            self.check_query_control()?;
            let ids = entity_ids_from_row(
                &self.read_storage(),
                &endpoint_result.columns,
                &row,
                &BTreeSet::new(),
            )?;
            let start = node_id_from_entities(&ids, &start_variable, "start")?;
            let end = node_id_from_entities(&ids, &end_variable, "end")?;
            let direction = merge_pattern.relationship.direction;
            let (start, end) = relationship_write_endpoints(start, end, direction);
            let properties = relationship_properties_with_entities(
                &self.read_storage(),
                &ids,
                &merge_pattern.relationship,
                params,
            )?;
            let (relationship_id, created) = match find_merge_relationship(
                &self.read_storage(),
                start,
                end,
                direction,
                &merge_pattern.relationship.types,
                &properties,
            )? {
                Some(relationship_id) => (relationship_id, false),
                None => (
                    self.write_storage()?.create_relationship(
                        start,
                        end,
                        relationship_type.clone(),
                        properties.clone(),
                    )?,
                    true,
                ),
            };
            if let Some(variable) = relationship_variable.as_deref() {
                apply_merge_actions(
                    self.write_storage()?,
                    EntityId::Relationship(relationship_id),
                    variable,
                    created,
                    &actions,
                    params,
                )?;
            } else if !actions.is_empty() {
                return Err(Error::Validation(
                    "MERGE actions require a relationship variable".to_string(),
                ));
            }
            relationship_ids.push(relationship_id);
        }

        let relationship_variables = relationship_variable.iter().cloned().collect::<Vec<_>>();
        let returns = create_relationship_returns(&returns, None, &relationship_variables)?;
        let columns = returns.iter().map(create_return_column).collect::<Vec<_>>();
        let rows = relationship_ids
            .iter()
            .map(|relationship_id| {
                returns
                    .iter()
                    .map(|item| {
                        project_created_relationship_item(
                            &self.read_storage(),
                            *relationship_id,
                            relationship_variable.as_deref(),
                            item,
                            params,
                        )
                    })
                    .collect::<Result<Vec<_>>>()
                    .map(|values| Record { values })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(QueryResult { columns, rows })
    }
}

impl Transaction<'_> {
    pub fn query(&mut self, query: &str, params: Params) -> Result<QueryResult> {
        match self.state {
            TransactionHandleState::Active => {}
            TransactionHandleState::Failed(kind) => {
                return Err(Error::Transaction(kind));
            }
            TransactionHandleState::Completed => unreachable!("completed transaction is consumed"),
        }

        self.check_control_state()?;

        let control = QueryControl {
            deadline: self.deadline,
            cancellation_token: self.cancellation_token.clone(),
            max_query_memory_bytes: self.max_query_memory_bytes,
            query_memory_bytes: Cell::new(0),
        };
        let result = parse_statement_with_options(query).and_then(|(statement, options)| {
            if self.read_only
                && !(options.explain || options.profile || options.periodic_commit.is_some())
                && is_write_statement(&statement)?
            {
                return Err(Error::AccessMode);
            }
            self.graph
                .execute_controlled_statement(statement, &options, &params, control)
        });
        if let Err(error) = &result {
            let kind = match error {
                Error::Transaction(
                    kind @ (TransactionErrorKind::ResourceLimit
                    | TransactionErrorKind::TimedOut
                    | TransactionErrorKind::Cancelled),
                ) => *kind,
                _ => TransactionErrorKind::RollbackOnly,
            };
            self.fail(kind);
            return result;
        }
        self.check_control_state()?;
        self.check_resource_limits(WorkspaceUsage::default())?;
        result
    }

    /// Cancel this transaction. Rollback remains available.
    pub fn cancel(&mut self) {
        self.locally_cancelled = true;
        if self.state == TransactionHandleState::Active {
            self.fail(TransactionErrorKind::Cancelled);
        }
    }

    /// Capture the transaction's current working state without touching disk.
    pub fn savepoint(&mut self) -> Result<Savepoint> {
        if let TransactionHandleState::Failed(kind) = self.state {
            return Err(Error::Transaction(kind));
        }
        self.check_control_state()?;
        let usage = self.savepoint_usage()?;
        self.check_resource_limits(usage)?;
        let backend = self.graph.backend.savepoint()?;
        let token = Savepoint {
            transaction_id: self.id,
            id: self.next_savepoint_id,
        };
        self.next_savepoint_id = self
            .next_savepoint_id
            .checked_add(1)
            .ok_or_else(|| Error::Execution("savepoint identifier space exhausted".to_owned()))?;
        self.savepoints.push(TransactionSavepoint {
            token,
            backend,
            usage,
        });
        self.sync_backend_workspace_limits()?;
        Ok(token)
    }

    /// Restore a savepoint and discard every savepoint created after it.
    pub fn rollback_to(&mut self, savepoint: Savepoint) -> Result<()> {
        let index = self.savepoint_index(savepoint)?;
        self.graph
            .backend
            .rollback_to_savepoint(&self.savepoints[index].backend)?;
        self.savepoints.truncate(index + 1);
        self.state = TransactionHandleState::Active;
        self.sync_backend_workspace_limits()?;
        Ok(())
    }

    /// Release a savepoint without changing the transaction's working state.
    pub fn release_savepoint(&mut self, savepoint: Savepoint) -> Result<()> {
        let index = self.savepoint_index(savepoint)?;
        self.savepoints.remove(index);
        self.sync_backend_workspace_limits()?;
        Ok(())
    }

    fn savepoint_index(&self, savepoint: Savepoint) -> Result<usize> {
        if savepoint.transaction_id != self.id {
            return Err(Error::Transaction(TransactionErrorKind::InvalidSavepoint));
        }
        self.savepoints
            .iter()
            .position(|checkpoint| checkpoint.token == savepoint)
            .ok_or(Error::Transaction(TransactionErrorKind::InvalidSavepoint))
    }

    fn check_control_state(&mut self) -> Result<()> {
        let failure = if self.locally_cancelled
            || self
                .cancellation_token
                .as_ref()
                .is_some_and(CancellationToken::is_cancelled)
        {
            Some(TransactionErrorKind::Cancelled)
        } else if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            Some(TransactionErrorKind::TimedOut)
        } else {
            None
        };
        if let Some(kind) = failure {
            self.fail(kind);
            Err(Error::Transaction(kind))
        } else {
            Ok(())
        }
    }

    fn check_resource_limits(&mut self, additional: WorkspaceUsage) -> Result<()> {
        let usage = (|| {
            let mut usage = self
                .graph
                .backend
                .workspace_usage()?
                .checked_add(additional)?;
            usage = usage.checked_add(self.retained_savepoint_usage()?)?;
            Ok::<_, Error>(usage)
        })();
        let usage = match usage {
            Ok(usage) => usage,
            Err(error) => {
                self.fail(TransactionErrorKind::ResourceLimit);
                return Err(error);
            }
        };
        if self
            .max_workspace_bytes
            .is_some_and(|limit| usage.bytes > limit)
            || self.max_records.is_some_and(|limit| usage.records > limit)
        {
            self.fail(TransactionErrorKind::ResourceLimit);
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        } else {
            Ok(())
        }
    }

    fn retained_savepoint_usage(&self) -> Result<WorkspaceUsage> {
        self.savepoints
            .iter()
            .try_fold(WorkspaceUsage::default(), |usage, savepoint| {
                usage.checked_add(savepoint.usage)
            })
    }

    fn savepoint_usage(&self) -> Result<WorkspaceUsage> {
        self.graph
            .backend
            .savepoint_usage()?
            .checked_add(WorkspaceUsage {
                bytes: std::mem::size_of::<TransactionSavepoint>(),
                records: 0,
            })
    }

    fn sync_backend_workspace_limits(&mut self) -> Result<()> {
        let limits = (|| {
            let retained = self.retained_savepoint_usage()?;
            let max_workspace_bytes = self
                .max_workspace_bytes
                .map(|limit| {
                    limit
                        .checked_sub(retained.bytes)
                        .ok_or(Error::Transaction(TransactionErrorKind::ResourceLimit))
                })
                .transpose()?;
            let max_records = self
                .max_records
                .map(|limit| {
                    limit
                        .checked_sub(retained.records)
                        .ok_or(Error::Transaction(TransactionErrorKind::ResourceLimit))
                })
                .transpose()?;
            Ok::<_, Error>((max_workspace_bytes, max_records))
        })();
        let (max_workspace_bytes, max_records) = match limits {
            Ok(limits) => limits,
            Err(error) => {
                self.fail(TransactionErrorKind::ResourceLimit);
                return Err(error);
            }
        };
        if let Err(error) = self
            .graph
            .backend
            .set_workspace_limits(max_workspace_bytes, max_records)
        {
            self.fail(TransactionErrorKind::ResourceLimit);
            return Err(error);
        }
        Ok(())
    }

    fn fail(&mut self, kind: TransactionErrorKind) {
        self.state = TransactionHandleState::Failed(kind);
        self.graph.backend.mark_transaction_failed();
    }

    pub fn commit(mut self) -> Result<()> {
        if let TransactionHandleState::Failed(kind) = self.state {
            return Err(Error::Transaction(kind));
        }
        self.check_control_state()?;
        self.check_resource_limits(WorkspaceUsage::default())?;
        let result = self.graph.backend.commit_transaction();
        self.state = TransactionHandleState::Completed;
        result
    }

    pub fn rollback(mut self) -> Result<()> {
        let result = self.graph.backend.rollback_transaction();
        self.state = TransactionHandleState::Completed;
        result
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        if self.state != TransactionHandleState::Completed {
            let _ = self.graph.backend.rollback_transaction();
            self.state = TransactionHandleState::Completed;
        }
    }
}

fn is_write_statement(statement: &Statement) -> Result<bool> {
    fn query_writes(query: &Query) -> Result<bool> {
        if query.update.is_some() || !query.schema_commands.is_empty() {
            return Ok(true);
        }
        for nested in query
            .next_segments
            .iter()
            .chain(
                query
                    .when_branches
                    .iter()
                    .map(|branch| branch.query.as_ref()),
            )
            .chain(query.union_parts.iter().map(|part| &part.query))
            .chain(
                query
                    .transaction_subqueries
                    .iter()
                    .map(|subquery| subquery.query.as_ref()),
            )
        {
            if query_writes(nested)? {
                return Ok(true);
            }
        }
        for call in query.calls.iter().chain(query.post_with_with_calls.iter()) {
            if query_writes(&call.query)? {
                return Ok(true);
            }
        }
        query
            .procedure_calls
            .iter()
            .chain(query.post_with_procedure_calls.iter())
            .chain(query.post_with_with_procedure_calls.iter())
            .try_fold(false, |writes, call| {
                Ok(writes || resolve_procedure(&call.name)?.mode == ProcedureMode::Write)
            })
    }

    match statement {
        Statement::Single(query) => query_writes(query),
        Statement::Sequence(statements) => {
            for (statement, _) in statements {
                if is_write_statement(statement)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(true),
    }
}

fn create_properties(
    storage: &dyn StorageInterface,
    node: &NodePattern,
    params: &Params,
) -> Result<Properties> {
    let ids = BTreeMap::new();
    let mut properties = node
        .properties
        .iter()
        .map(|property| {
            evaluate_write_expression_with_entities(storage, &ids, &property.expression, params)
                .map(|value| (property.key.clone(), value))
        })
        .collect::<Result<Properties>>()?;
    if let Some(property_map) = &node.property_map {
        let value = evaluate_write_expression_with_entities(storage, &ids, property_map, params)?;
        let Value::Map(map) = value else {
            return Err(Error::Validation(
                "node property map must evaluate to a map".to_string(),
            ));
        };
        properties.extend(map);
    }
    Ok(properties)
}

#[cfg(test)]
mod transaction_option_tests {
    use std::cell::Cell;

    use super::*;

    struct CancellingStorage {
        checks: Cell<usize>,
        cancel_at: usize,
    }

    impl StorageInterface for CancellingStorage {
        fn check_query_control(&self) -> Result<()> {
            let checks = self.checks.get() + 1;
            self.checks.set(checks);
            if checks >= self.cancel_at {
                Err(Error::Transaction(TransactionErrorKind::Cancelled))
            } else {
                Ok(())
            }
        }

        fn node_ids(&self) -> Vec<NodeId> {
            Vec::new()
        }

        fn relationship_ids(&self) -> Vec<RelationshipId> {
            Vec::new()
        }

        fn node(&self, _id: NodeId) -> Option<&crate::graph_model::Node> {
            None
        }

        fn relationship(&self, _id: RelationshipId) -> Option<&crate::graph_model::Relationship> {
            None
        }

        fn outgoing_relationships(&self, _id: NodeId) -> &[RelationshipId] {
            &[]
        }

        fn incoming_relationships(&self, _id: NodeId) -> &[RelationshipId] {
            &[]
        }

        fn nodes_with_label(&self, _label: &str) -> &[NodeId] {
            &[]
        }

        fn node_by_external_id(&self, _external_id: &str) -> Option<NodeId> {
            None
        }

        fn relationship_by_external_id(&self, _external_id: &str) -> Option<RelationshipId> {
            None
        }

        fn label_tokens(&self) -> Vec<String> {
            Vec::new()
        }

        fn relationship_type_tokens(&self) -> Vec<String> {
            Vec::new()
        }

        fn property_key_tokens(&self) -> Vec<String> {
            Vec::new()
        }
    }

    #[test]
    fn read_procedures_use_public_api_and_transaction_read_view() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let empty = graph.query("CALL db.labels()", Params::new()).unwrap();
        assert_eq!(empty.columns, ["label"]);
        assert!(empty.rows.is_empty());
        let initial_info = graph.query("CALL db.info()", Params::new()).unwrap();
        assert_eq!(initial_info.columns, ["id", "name", "creationDate"]);
        assert_eq!(initial_info.rows.len(), 1);
        assert_eq!(
            initial_info.rows[0].values[1],
            Value::String("neo4j".to_owned())
        );
        let post_with_ping = graph
            .query(
                "UNWIND [1, 2] AS n WITH n \
                 CALL db.ping() YIELD success RETURN n, success",
                Params::new(),
            )
            .unwrap();
        assert_eq!(post_with_ping.columns, ["n", "success"]);
        assert_eq!(post_with_ping.rows.len(), 2);

        let mut transaction = graph.transaction().unwrap();
        transaction
            .query("CREATE (:Start {id: 1, name: 'start'})", Params::new())
            .unwrap();
        transaction
            .query("CREATE (:Finish {id: 2})", Params::new())
            .unwrap();
        transaction
            .query(
                "MATCH (a:Start {id: 1}), (b:Finish {id: 2}) \
                 CREATE (a)-[:CONNECTS]->(b)",
                Params::new(),
            )
            .unwrap();

        let match_after_call = transaction
            .query(
                "CALL db.ping() YIELD success MATCH (start:Start) \
                 RETURN start.id, success",
                Params::new(),
            )
            .unwrap();
        assert_eq!(match_after_call.columns, ["start.id", "success"]);
        assert_eq!(
            match_after_call.rows[0].values,
            [Value::Integer(1), Value::Boolean(true)]
        );

        let labels = transaction
            .query("CALL db.labels() YIELD label RETURN label", Params::new())
            .unwrap();
        assert_eq!(labels.columns, ["label"]);
        assert_eq!(
            labels
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::String("Start".to_owned()),
                Value::String("Finish".to_owned())
            ]
        );

        let relationship_types = transaction
            .query("CALL db.relationshipTypes()", Params::new())
            .unwrap();
        assert_eq!(relationship_types.columns, ["relationshipType"]);
        assert_eq!(
            relationship_types.rows[0].values,
            [Value::String("CONNECTS".to_owned())]
        );

        let property_keys = transaction
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap();
        assert_eq!(property_keys.columns, ["propertyKey"]);
        assert_eq!(
            property_keys
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::String("id".to_owned()),
                Value::String("name".to_owned())
            ]
        );

        let node_schema = transaction
            .query("CALL db.schema.nodeTypeProperties()", Params::new())
            .unwrap();
        assert_eq!(
            node_schema.columns,
            [
                "nodeType",
                "nodeLabels",
                "propertyName",
                "propertyTypes",
                "mandatory"
            ]
        );
        assert_eq!(node_schema.rows.len(), 3);
        assert!(node_schema.rows.iter().any(|row| {
            row.values
                == [
                    Value::String(":`Start`".to_owned()),
                    Value::List(vec![Value::String("Start".to_owned())]),
                    Value::String("name".to_owned()),
                    Value::List(vec![Value::String("String".to_owned())]),
                    Value::Boolean(true),
                ]
        }));

        let relationship_schema = transaction
            .query("CALL db.schema.relTypeProperties()", Params::new())
            .unwrap();
        assert_eq!(
            relationship_schema.columns,
            ["relType", "propertyName", "propertyTypes", "mandatory"]
        );
        assert_eq!(
            relationship_schema.rows[0].values,
            [
                Value::String(":`CONNECTS`".to_owned()),
                Value::Null,
                Value::Null,
                Value::Boolean(false),
            ]
        );

        let visualization = transaction
            .query("CALL db.schema.visualization()", Params::new())
            .unwrap();
        assert_eq!(visualization.columns, ["nodes", "relationships"]);
        let [Value::List(virtual_nodes), Value::List(virtual_relationships)] =
            visualization.rows[0].values.as_slice()
        else {
            panic!("expected virtual schema graph lists")
        };
        assert_eq!(virtual_nodes.len(), 2);
        assert_eq!(virtual_relationships.len(), 1);
        assert!(virtual_nodes.iter().all(|value| {
            matches!(value, Value::Node(node)
                if node.properties["indexes"] == Value::List(Vec::new())
                    && node.properties["constraints"] == Value::List(Vec::new()))
        }));

        let before_delete = transaction.savepoint().unwrap();
        transaction
            .query("MATCH (n) DETACH DELETE n", Params::new())
            .unwrap();
        assert!(transaction
            .query("CALL db.labels()", Params::new())
            .unwrap()
            .rows
            .is_empty());
        assert!(transaction
            .query("CALL db.relationshipTypes()", Params::new())
            .unwrap()
            .rows
            .is_empty());
        assert!(transaction
            .query("CALL db.schema.nodeTypeProperties()", Params::new())
            .unwrap()
            .rows
            .is_empty());
        assert!(transaction
            .query("CALL db.schema.relTypeProperties()", Params::new())
            .unwrap()
            .rows
            .is_empty());
        assert_eq!(
            transaction
                .query("CALL db.schema.visualization()", Params::new())
                .unwrap()
                .rows[0]
                .values,
            [Value::List(Vec::new()), Value::List(Vec::new())]
        );
        assert_eq!(
            transaction
                .query("CALL db.propertyKeys()", Params::new())
                .unwrap()
                .rows
                .len(),
            2
        );
        transaction.rollback_to(before_delete).unwrap();
        transaction.commit().unwrap();
        drop(graph);

        let mut reopened = Graph::open_neo4j(&database).unwrap();
        let ping = reopened.query("CALL db.ping()", Params::new()).unwrap();
        assert_eq!(ping.rows[0].values, [Value::Boolean(true)]);
        assert_eq!(
            reopened
                .query("CALL db.info()", Params::new())
                .unwrap()
                .rows[0],
            initial_info.rows[0]
        );
        assert_eq!(
            reopened
                .query("CALL db.labels()", Params::new())
                .unwrap()
                .rows
                .len(),
            2
        );
        assert_eq!(
            reopened
                .query("CALL db.propertyKeys()", Params::new())
                .unwrap()
                .rows
                .len(),
            2
        );
        assert_eq!(
            reopened
                .query("CALL db.relationshipTypes()", Params::new())
                .unwrap()
                .rows[0]
                .values,
            [Value::String("CONNECTS".to_owned())]
        );
    }

    #[test]
    fn foreach_set_executes_through_public_query_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Item {id: 1})", Params::new())
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:Item {id: 1}) FOREACH (value IN [1, 2] | SET n.value = value) RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(2));
        let empty = graph
            .query(
                "MATCH (n:Item {id: 1}) FOREACH (value IN [] | SET n.value = value) RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(empty.rows[0].values[0], Value::Integer(2));
        let invalid = graph
            .query(
                "MATCH (n:Item {id: 1}) FOREACH (value IN 1 | SET n.value = value)",
                Params::new(),
            )
            .expect_err("FOREACH requires a list");
        assert!(invalid
            .to_string()
            .contains("FOREACH expression must evaluate to a list"));
    }

    #[test]
    fn cypher25_operator_and_collection_expressions_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ExprOp {name: 'Alice', score: 3})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ExprOp {name: 'Bob', score: 1})", Params::new())
            .unwrap();

        let result = graph
            .query(
                "MATCH (n:ExprOp {name: 'Alice'}) RETURN \
                 2 ^ 3 ^ 2 AS pow_value, \
                 n.name =~ 'A.*' AS regex_value, \
                 true XOR false AS xor_value, \
                 0 < n.score < 5 AS chain_value, \
                 n:ExprOp AS is_label, \
                 FILTER(x IN [1, 2, 3, 4] WHERE x % 2 = 0) AS filtered, \
                 EXTRACT(x IN [1, 2, 3] | x * 2) AS extracted, \
                 REDUCE(total = 0, x IN [1, 2, 3] | total + x) AS total, \
                 {a: 1, b: 2}['a'] AS map_value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [
                Value::Integer(512),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::Boolean(true),
                Value::List(vec![Value::Integer(2), Value::Integer(4)]),
                Value::List(vec![
                    Value::Integer(2),
                    Value::Integer(4),
                    Value::Integer(6)
                ]),
                Value::Integer(6),
                Value::Integer(1),
            ]
        );

        let labels = graph
            .query(
                "MATCH (n:ExprOp) WHERE n:ExprOp AND NOT n:Missing RETURN count(n) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(labels.rows[0].values[0], Value::Integer(2));

        let dynamic = graph
            .query(
                "WITH [10, 20, 30] AS xs, {answer: 42} AS m RETURN xs[1] AS list_value, m['answer'] AS map_value, m.answer AS property_value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            dynamic.rows[0].values,
            [Value::Integer(20), Value::Integer(42), Value::Integer(42)]
        );
    }

    #[test]
    fn cypher25_pattern_property_maps_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let props = Value::Map(BTreeMap::from([
            ("name".to_owned(), Value::String("Ada".to_owned())),
            ("age".to_owned(), Value::Integer(36)),
        ]));
        let params = Params::from([("props".to_owned(), props.clone())]);
        graph
            .query("CREATE (n:Person $props) RETURN n", params.clone())
            .unwrap();
        graph
            .query("CREATE (:Person {name: 'Grace'})", Params::new())
            .unwrap();
        let matched = graph
            .query(
                "MATCH (n:Person $props) RETURN n.name AS name",
                params.clone(),
            )
            .unwrap();
        assert_eq!(matched.rows[0].values, [Value::String("Ada".to_owned())]);

        let created = graph
            .query(
                "MATCH (a:Person {name: 'Ada'}), (b:Person {name: 'Grace'}) \
                 CREATE (a)-[r:KNOWS $rel_props]->(b) RETURN r.since AS since",
                Params::from([(
                    "rel_props".to_owned(),
                    Value::Map(BTreeMap::from([("since".to_owned(), Value::Integer(2020))])),
                )]),
            )
            .unwrap();
        assert_eq!(created.rows[0].values, [Value::Integer(2020)]);
        let relationship_match = graph
            .query(
                "MATCH ()-[r:KNOWS {since: 2020}]->() RETURN r.since AS since",
                Params::new(),
            )
            .unwrap();
        assert_eq!(relationship_match.rows[0].values, [Value::Integer(2020)]);
        let unmatched = graph
            .query(
                "MATCH (n:Person $missing) RETURN count(n) AS total",
                Params::from([(
                    "missing".to_owned(),
                    Value::Map(BTreeMap::from([(
                        "name".to_owned(),
                        Value::String("Other".to_owned()),
                    )])),
                )]),
            )
            .unwrap();
        assert_eq!(unmatched.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn conditional_replace_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ReplaceItem {id: 1, name: 'old'})", Params::new())
            .unwrap();
        let replaced = graph
            .query(
                "CYPHER 25 MATCH (n:ReplaceItem {id: 1}) \
                 WHEN true THEN REPLACE (n:ReplaceItem {name: 'new'}) \
                 RETURN n.name AS name, n.id AS id",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            replaced.rows[0].values,
            [Value::String("new".to_owned()), Value::Null]
        );

        graph
            .query("CREATE (:ReplaceNode {name: 'a'})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ReplaceNode {name: 'b'})", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:ReplaceNode {name: 'a'}), (b:ReplaceNode {name: 'b'}) \
                 CREATE (a)-[:REPLACE_LINK {since: 1}]->(b)",
                Params::new(),
            )
            .unwrap();
        let replaced_relationship = graph
            .query(
                "CYPHER 25 MATCH (a)-[r:REPLACE_LINK]->(b) \
                 WHEN true THEN REPLACE (a)-[r:REPLACE_LINK {since: 2}]->(b) \
                 RETURN r.since AS since",
                Params::new(),
            )
            .unwrap();
        assert_eq!(replaced_relationship.rows[0].values, [Value::Integer(2)]);
        let type_change = graph
            .query(
                "CYPHER 25 MATCH (a)-[r:REPLACE_LINK]->(b) \
                 WHEN true THEN REPLACE (a)-[r:OTHER_LINK {since: 2}]->(b) \
                 RETURN r",
                Params::new(),
            )
            .expect_err("relationship type changes are rejected");
        assert!(type_change
            .to_string()
            .contains("cannot change relationship type"));
    }

    #[test]
    fn cypher25_composed_write_clauses_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let created = graph
            .query(
                "CREATE (a:MultiWrite {id: 1}), (b:MultiWrite {id: 2}) RETURN a.id AS a, b.id AS b",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            created.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );

        let created_relationship = graph
            .query(
                "CREATE (a:MultiEdge {id: 1})-[:LINK {weight: 2}]->(b:MultiEdge {id: 2}) \
                 RETURN a.id AS a, b.id AS b",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            created_relationship.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );

        graph
            .query("CREATE (:Source {id: 1})", Params::new())
            .unwrap();
        let matched_create = graph
            .query(
                "MATCH (s:Source) CREATE (t:Target {copy: s.id}) RETURN s.id AS source, t.copy AS copy",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            matched_create.rows[0].values,
            [Value::Integer(1), Value::Integer(1)]
        );

        let with_create = graph
            .query(
                "MATCH (s:Source) WITH s.id AS id CREATE (t:WithTarget {copy: id}) RETURN t.copy AS copy",
                Params::new(),
            )
            .unwrap();
        assert_eq!(with_create.rows[0].values, [Value::Integer(1)]);

        let multiple = graph
            .query(
                "INSERT (a:MultiInsert {id: 1}), (b:MultiInsert {id: 2}) RETURN a.id AS a, b.id AS b",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            multiple.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );

        let chained_write = graph
            .query(
                "CREATE (n:ChainedWrite) SET n.x = 1 RETURN n.x AS x",
                Params::new(),
            )
            .unwrap();
        assert_eq!(chained_write.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn cypher25_relationship_merge_without_match_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for _ in 0..2 {
            let result = graph
                .query(
                    "MERGE (a:MergeEndpoint {name: 'Alice'})-[r:KNOWS {since: 2020}]->\
                     (b:MergeEndpoint {name: 'Bob'}) \
                     RETURN a.name AS a, b.name AS b, r.since AS since",
                    Params::new(),
                )
                .unwrap();
            assert_eq!(
                result.rows[0].values,
                [
                    Value::String("Alice".to_owned()),
                    Value::String("Bob".to_owned()),
                    Value::Integer(2020)
                ]
            );
        }
        let nodes = graph
            .query(
                "MATCH (n:MergeEndpoint) RETURN count(n) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(nodes.rows[0].values[0], Value::Integer(2));
        let relationships = graph
            .query(
                "MATCH (:MergeEndpoint)-[r:KNOWS]->(:MergeEndpoint) RETURN count(r) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(relationships.rows[0].values[0], Value::Integer(1));

        for _ in 0..2 {
            let chain = graph
                .query(
                    "MERGE (a:ChainNode {id: 1})-[:CHAIN_A]->(b:ChainNode {id: 2}) \
                     -[:CHAIN_B]->(c:ChainNode {id: 3}) \
                     RETURN a.id AS a, b.id AS b, c.id AS c",
                    Params::new(),
                )
                .unwrap();
            assert_eq!(
                chain.rows[0].values,
                [Value::Integer(1), Value::Integer(2), Value::Integer(3)]
            );
        }
        let chain_nodes = graph
            .query(
                "MATCH (n:ChainNode) RETURN count(n) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(chain_nodes.rows[0].values[0], Value::Integer(3));
        let chain_relationships = graph
            .query(
                "MATCH ()-[r:CHAIN_A|CHAIN_B]->() RETURN count(r) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(chain_relationships.rows[0].values[0], Value::Integer(2));
    }

    #[test]
    fn cypher25_arbitrary_projection_segments_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let chained = graph
            .query(
                "UNWIND [1, 2, 3] AS x WITH x WITH x * 2 AS y WITH y + 1 AS z \
                 RETURN z ORDER BY z",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            chained
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [Value::Integer(3), Value::Integer(5), Value::Integer(7)]
        );

        graph
            .query("CREATE (:SegA {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:SegA {id: 2})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:SegB {id: 10})", Params::new())
            .unwrap();
        let interleaved = graph
            .query(
                "MATCH (a:SegA) WITH a MATCH (b:SegB) WITH a.id AS a, b.id AS b \
                 MATCH (c:SegA) WHERE c.id = a RETURN a, b, c.id AS c ORDER BY a, c",
                Params::new(),
            )
            .unwrap();
        assert_eq!(interleaved.rows.len(), 2);
        assert_eq!(
            interleaved.rows[0].values,
            [Value::Integer(1), Value::Integer(10), Value::Integer(1)]
        );

        let lets = graph
            .query(
                "LET 1 AS a LET a + 1 AS b LET b + 1 AS c RETURN a, b, c",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            lets.rows[0].values,
            [Value::Integer(1), Value::Integer(2), Value::Integer(3)]
        );
    }

    #[test]
    fn cypher25_show_selectors_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CYPHER 25 SHOW SETTINGS 'a' YIELD name RETURN name",
            "CYPHER 25 SHOW TRANSACTIONS 'neo4j-transaction-1' YIELD transactionId RETURN transactionId",
            "CYPHER 25 SHOW ROLES WITH USERS YIELD role RETURN role",
            "CYPHER 25 SHOW ROLE neo4j PRIVILEGES AS COMMANDS YIELD command RETURN command",
            "CYPHER 25 SHOW ALIASES composite.reporting FOR DATABASE YIELD name RETURN name",
        ] {
            let result = graph.query(query, Params::new()).unwrap();
            assert!(result.rows.is_empty(), "{query}");
        }
        let procedures = graph
            .query(
                "CYPHER 25 SHOW PROCEDURES EXECUTABLE BY CURRENT USER YIELD name RETURN name",
                Params::new(),
            )
            .unwrap();
        assert!(procedures
            .rows
            .iter()
            .any(|row| row.values.first() == Some(&Value::String("db.ping".to_owned()))));
        for query in [
            "CREATE DATABASE other",
            "DROP DATABASE neo4j",
            "CREATE USER alice",
            "GRANT admin TO alice",
            "TERMINATE TRANSACTIONS ['x']",
        ] {
            let error = graph.query(query, Params::new()).unwrap_err();
            assert!(
                error.to_string().contains("administration command backend"),
                "{query}: {error}"
            );
        }
    }

    #[test]
    fn cypher25_schema_indexes_and_constraints_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        for command in [
            "CREATE RANGE INDEX range_idx FOR (n:Movie) ON (n.year)",
            "CREATE TEXT INDEX text_idx FOR (n:Movie) ON (n.title)",
            "CREATE POINT INDEX point_idx FOR (n:Movie) ON (n.location)",
            "CREATE VECTOR INDEX vector_idx FOR (n:Movie) ON (n.embedding)",
            "CREATE FULLTEXT INDEX fulltext_idx FOR ()-[r:ACTED_IN]-() ON EACH [r.role]",
            "CREATE CONSTRAINT movie_title FOR (n:Movie) REQUIRE n.title IS UNIQUE",
            "CREATE CONSTRAINT movie_year FOR (n:Movie) REQUIRE n.year IS NOT NULL",
            "CREATE CONSTRAINT rel_since FOR ()-[r:ACTED_IN]-() REQUIRE r.since IS NOT NULL",
        ] {
            graph
                .query(command, Params::new())
                .unwrap_or_else(|error| panic!("{command}: {error}"));
        }
        let indexes = graph
            .query(
                "CYPHER 25 SHOW INDEXES YIELD name, type, indexProvider, createStatement \
                 RETURN name, type ORDER BY name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(indexes.rows.len(), 5);
        assert_eq!(
            indexes.rows[0].values,
            [
                Value::String("fulltext_idx".to_owned()),
                Value::String("FULLTEXT".to_owned())
            ]
        );
        let constraints = graph
            .query(
                "CYPHER 25 SHOW CONSTRAINTS YIELD name, type RETURN name, type ORDER BY name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(constraints.rows.len(), 3);

        let invalid_vector = graph
            .query(
                "CREATE VECTOR INDEX invalid_vector FOR (n:Movie) ON (n.embedding) OPTIONS { DIMENSIONS: 0 }",
                Params::new(),
            )
            .expect_err("zero vector dimensions must fail");
        assert!(
            invalid_vector.to_string().contains("dimensions"),
            "{invalid_vector}"
        );
        let invalid_similarity = graph
            .query(
                "CREATE VECTOR INDEX invalid_similarity FOR (n:Movie) ON (n.embedding) OPTIONS { DIMENSIONS: 8, SIMILARITY_FUNCTION: manhattan }",
                Params::new(),
            )
            .expect_err("unknown vector similarity must fail");
        assert!(
            invalid_similarity
                .to_string()
                .contains("similarity function"),
            "{invalid_similarity}"
        );
        let duplicate = graph
            .query(
                "CREATE TEXT INDEX text_idx FOR (n:Movie) ON (n.title)",
                Params::new(),
            )
            .expect_err("duplicate index name must fail");
        assert!(duplicate.to_string().contains("already exists"));
        graph
            .query(
                "CREATE TEXT INDEX text_idx IF NOT EXISTS FOR (n:Movie) ON (n.title)",
                Params::new(),
            )
            .unwrap();
        graph.query("DROP INDEX vector_idx", Params::new()).unwrap();
        graph
            .query("DROP CONSTRAINT rel_since", Params::new())
            .unwrap();
        graph
            .query("DROP CONSTRAINT rel_since IF EXISTS", Params::new())
            .unwrap();
        drop(graph);

        let mut reopened = Graph::open_neo4j(&database).unwrap();
        let indexes = reopened
            .query(
                "CYPHER 25 SHOW INDEXES YIELD name RETURN name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(indexes.rows.len(), 4);
        let constraints = reopened
            .query(
                "CYPHER 25 SHOW CONSTRAINTS YIELD name RETURN name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(constraints.rows.len(), 2);
    }

    #[test]
    fn cypher25_write_call_subqueries_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:CallSource {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:CallSource {id: 2})", Params::new())
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:CallSource) \
                 CALL (n) { CREATE (m:CallCreated {copy: n.id}) RETURN m } \
                 RETURN n.id AS source, m.copy AS copy ORDER BY source",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(1), Value::Integer(1)]
        );
        assert_eq!(
            result.rows[1].values,
            [Value::Integer(2), Value::Integer(2)]
        );
        let bare = graph
            .query(
                "MATCH (n:CallSource) CALL (n) { CREATE (:CallBare {owner: n.id}) } RETURN n.id AS id ORDER BY id",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            bare.rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [Value::Integer(1), Value::Integer(2)]
        );
        let bare_count = graph
            .query("MATCH (b:CallBare) RETURN count(b) AS total", Params::new())
            .unwrap();
        assert_eq!(bare_count.rows[0].values[0], Value::Integer(2));

        let optional = graph
            .query(
                "MATCH (n:Missing) OPTIONAL CALL (n) { RETURN n.id AS value } \
                 RETURN n, value",
                Params::new(),
            )
            .unwrap();
        assert!(optional.rows.is_empty());
    }

    #[test]
    fn cypher25_pattern_expressions_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:PatternNode {name: 'a'})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:PatternNode {name: 'b'})", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:PatternNode {name: 'a'}), (b:PatternNode {name: 'b'}) \
                 CREATE (a)-[:PATTERN_LINK]->(b)",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (a:PatternNode {name: 'a'}), (b:PatternNode {name: 'b'}) \
                 RETURN EXISTS((a)-[:PATTERN_LINK]->(b)) AS forward, \
                        EXISTS((b)-[:PATTERN_LINK]->(a)) AS reverse, \
                        size((a)-[:PATTERN_LINK]->()) AS paths, \
                        size(shortestPath((a)-[*]-(b))) AS shortest",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Integer(1),
                Value::Integer(1)
            ]
        );
        let values = graph
            .query(
                "MATCH (a:PatternNode {name: 'a'}), (b:PatternNode {name: 'b'}) \
                 RETURN (a)-[:PATTERN_LINK]->(b) AS paths",
                Params::new(),
            )
            .unwrap();
        let Value::List(paths) = &values.rows[0].values[0] else {
            panic!("expected path list");
        };
        assert_eq!(paths.len(), 1);
        assert!(matches!(paths[0], Value::Path(_)));
    }

    #[test]
    fn cypher25_multiple_statements_preserve_options_and_share_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 CREATE (:SequenceNode {id: 1}); \
                 CYPHER 25 MATCH (n:SequenceNode) RETURN n.id AS id; \
                 RETURN 2 AS last",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["last"]);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
        let count = graph
            .query(
                "MATCH (n:SequenceNode) RETURN count(n) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(1)]);
        let failure = graph
            .query(
                "CREATE (:SequenceRollback {id: 1}); CYPHER 25 RETURN missing_function()",
                Params::new(),
            )
            .unwrap_err();
        assert!(failure.to_string().contains("missing_function"));
        let count = graph
            .query(
                "MATCH (n:SequenceRollback) RETURN count(n) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn cypher25_schema_constraints_validate_writes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query(
                "CREATE CONSTRAINT unique_email FOR (n:UniqueNode) REQUIRE n.email IS UNIQUE",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CREATE CONSTRAINT required_name FOR (n:RequiredNode) REQUIRE n.name IS NOT NULL",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CREATE (:UniqueNode {email: 'a@example.com'})",
                Params::new(),
            )
            .unwrap();
        let duplicate = graph
            .query(
                "CREATE (:UniqueNode {email: 'a@example.com'})",
                Params::new(),
            )
            .unwrap_err();
        assert!(
            duplicate.to_string().contains("unique constraint"),
            "{duplicate}"
        );
        graph
            .query("CREATE (:UniqueNode {email: null})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:UniqueNode {email: null})", Params::new())
            .unwrap();
        let missing = graph
            .query("CREATE (:RequiredNode {id: 1})", Params::new())
            .unwrap_err();
        assert!(
            missing.to_string().contains("requires property"),
            "{missing}"
        );
        graph
            .query("CREATE (:RequiredNode {name: 'ok'})", Params::new())
            .unwrap();
        let removal = graph
            .query("MATCH (n:RequiredNode) REMOVE n.name", Params::new())
            .unwrap_err();
        assert!(
            removal.to_string().contains("requires property"),
            "{removal}"
        );
    }

    #[test]
    fn wildcard_projections_execute_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Item {id: 1})", Params::new())
            .unwrap();
        let result = graph
            .query("MATCH (n:Item) RETURN *", Params::new())
            .unwrap();
        assert_eq!(result.columns, ["n"]);
        assert_eq!(result.rows.len(), 1);
        let expressions = graph
            .query("RETURN toLower('ALICE') AS name, size([1, 2]) AS length, CASE WHEN true THEN 1 ELSE 0 END AS flag", Params::new())
            .unwrap();
        assert_eq!(
            expressions.rows[0].values[0],
            Value::String("alice".to_owned())
        );
        assert_eq!(expressions.rows[0].values[1], Value::Integer(2));
        assert_eq!(expressions.rows[0].values[2], Value::Integer(1));
        let lists = graph
            .query(
                "RETURN [x IN [1, 2] | x + 1] AS values, all(x IN [1, 2] WHERE x > 0) AS valid",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            lists.rows[0].values[0],
            Value::List(vec![Value::Integer(2), Value::Integer(3)])
        );
        assert_eq!(lists.rows[0].values[1], Value::Boolean(true));
        let strings = graph
            .query("RETURN substring('abcd', 1, 2) AS text, replace('aba', 'a', 'x') AS replaced, split('a,b', ',') AS parts", Params::new())
            .unwrap();
        assert_eq!(strings.rows[0].values[0], Value::String("bc".to_owned()));
        assert_eq!(strings.rows[0].values[1], Value::String("xbx".to_owned()));
        assert_eq!(
            strings.rows[0].values[2],
            Value::List(vec![
                Value::String("a".to_owned()),
                Value::String("b".to_owned())
            ])
        );
        let numeric = graph
            .query(
                "RETURN range(1, 3) AS numbers, round(1.6) AS rounded",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            numeric.rows[0].values[0],
            Value::List(vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(3)
            ])
        );
        assert_eq!(numeric.rows[0].values[1], Value::Float(2.0));
        graph
            .query("CREATE (:Aggregate {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:Aggregate {id: 2})", Params::new())
            .unwrap();
        let aggregates = graph
            .query(
                "MATCH (n:Aggregate) RETURN count(n) AS total, collect(n.id) AS ids",
                Params::new(),
            )
            .unwrap();
        assert_eq!(aggregates.rows[0].values[0], Value::Integer(2));
        assert!(matches!(aggregates.rows[0].values[1], Value::List(_)));
        let mut dynamic_params = Params::new();
        dynamic_params.insert("key".to_owned(), Value::String("id".to_owned()));
        let dynamic = graph
            .query(
                "MATCH (n:Aggregate) RETURN n[$key] AS value",
                dynamic_params,
            )
            .unwrap();
        assert_eq!(dynamic.rows.len(), 2);
        assert!(dynamic
            .rows
            .iter()
            .all(|row| matches!(row.values[0], Value::Integer(_))));
        let slices = graph
            .query(
                "RETURN [1, 2, 3][1..] AS suffix, left('abcd', 2) AS prefix, right('abcd', 2) AS tail",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            slices.rows[0].values[0],
            Value::List(vec![Value::Integer(2), Value::Integer(3)])
        );
        assert_eq!(slices.rows[0].values[1], Value::String("ab".to_owned()));
        assert_eq!(slices.rows[0].values[2], Value::String("cd".to_owned()));
        let math = graph
            .query(
                "RETURN sin(0) AS sine, radians(180) AS angle, abs(-2) AS absolute",
                Params::new(),
            )
            .unwrap();
        assert_eq!(math.rows[0].values[0], Value::Float(0.0));
        assert_eq!(math.rows[0].values[1], Value::Float(std::f64::consts::PI));
        assert_eq!(math.rows[0].values[2], Value::Integer(2));
        let metadata = graph
            .query("MATCH (n:Aggregate) RETURN labels(n) AS labels, properties(n) AS props, keys(n) AS keys", Params::new())
            .unwrap();
        assert_eq!(metadata.rows.len(), 2);
        assert!(matches!(metadata.rows[0].values[0], Value::List(_)));
        assert!(matches!(metadata.rows[0].values[1], Value::Map(_)));
        let wildcard = graph
            .query("MATCH (n:Aggregate) WITH * RETURN n", Params::new())
            .unwrap();
        assert_eq!(wildcard.columns, ["n"]);
        assert_eq!(wildcard.rows.len(), 2);
        let exists = graph
            .query(
                "MATCH (n:Aggregate) WHERE exists(n.id) RETURN n",
                Params::new(),
            )
            .unwrap();
        assert_eq!(exists.rows.len(), 2);
        let null_case = graph
            .query(
                "RETURN CASE WHEN null IS NULL THEN 'null' ELSE 'value' END AS result",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            null_case.rows[0].values[0],
            Value::String("null".to_owned())
        );
        let mut list_params = Params::new();
        list_params.insert(
            "values".to_owned(),
            Value::List(vec![Value::Integer(1), Value::Integer(2)]),
        );
        let parameter_list = graph
            .query("RETURN [x IN $values | x + 1] AS values", list_params)
            .unwrap();
        assert_eq!(
            parameter_list.rows[0].values[0],
            Value::List(vec![Value::Integer(2), Value::Integer(3)])
        );
    }

    #[test]
    fn explain_and_profile_have_explicit_execution_boundaries() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let explain = graph
            .query("EXPLAIN RETURN 1 AS value", Params::new())
            .expect("EXPLAIN returns a plan summary");
        assert_eq!(explain.columns, ["plan"]);
        assert!(matches!(explain.rows[0].values[0], Value::Map(_)));
        let write = graph
            .query(
                "CYPHER 25 EXPLAIN CREATE (n:ExplainOnly) RETURN n",
                Params::new(),
            )
            .unwrap();
        let Value::Map(summary) = &write.rows[0].values[0] else {
            panic!("expected write plan summary");
        };
        assert_eq!(summary["operator"], Value::String("CREATE".to_owned()));
        assert_eq!(summary["cypherVersion"], Value::String("25".to_owned()));
        assert_eq!(
            summary["returnColumns"],
            Value::List(vec![Value::String("n".to_owned())])
        );
        let union = graph
            .query(
                "EXPLAIN RETURN 1 AS n UNION ALL RETURN 2 AS n",
                Params::new(),
            )
            .unwrap();
        let Value::Map(summary) = &union.rows[0].values[0] else {
            panic!("expected union plan summary");
        };
        let Value::List(branches) = &summary["branches"] else {
            panic!("expected union branches");
        };
        assert_eq!(branches.len(), 2);
        let profile = graph
            .query("PROFILE CREATE (:ExplainOnly)", Params::new())
            .expect_err("PROFILE requires runtime statistics");
        assert!(profile.to_string().contains("runtime plan statistics"));
        let stored = graph
            .query("MATCH (n) RETURN count(n) AS n", Params::new())
            .unwrap();
        assert_eq!(stored.rows[0].values, [Value::Integer(0)]);

        let mut transaction = graph
            .transaction_with_options(TransactionOptions {
                read_only: true,
                ..TransactionOptions::default()
            })
            .unwrap();
        assert!(transaction
            .query("EXPLAIN CREATE (:ExplainOnly)", Params::new())
            .is_ok());
        transaction.rollback().unwrap();
    }

    #[test]
    fn let_bindings_enforce_cypher25_scope_rules() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let combined = graph
            .query(
                "CYPHER 25 LET 1 AS seed, 2 AS other RETURN seed, other",
                Params::new(),
            )
            .unwrap();
        assert_eq!(combined.columns, ["seed", "other"]);
        assert_eq!(
            combined.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );

        let sequential = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS value LET value * 2 AS doubled, doubled + 1 AS later \
                 RETURN value, doubled, later",
                Params::new(),
            )
            .unwrap();
        assert_eq!(sequential.rows.len(), 2);
        assert_eq!(
            sequential.rows[1].values,
            [Value::Integer(2), Value::Integer(4), Value::Integer(5)]
        );

        let multiple_clauses = graph
            .query(
                "CYPHER 25 LET 1 AS seed LET seed + 1 AS later RETURN seed, later",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            multiple_clauses.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );

        let quoted = graph
            .query("CYPHER 25 LET 1 AS `LET` RETURN `LET`", Params::new())
            .unwrap();
        assert_eq!(quoted.rows[0].values[0], Value::Integer(1));

        for query in [
            "CYPHER 25 LET 1 AS seed LET 2 AS seed RETURN seed",
            "CYPHER 25 WITH 1 AS seed LET 2 AS seed RETURN seed",
            "CYPHER 25 UNWIND [1] AS seed LET 2 AS seed RETURN seed",
            "CYPHER 25 LET 1 AS seed, 2 AS seed RETURN seed",
        ] {
            let error = graph
                .query(query, Params::new())
                .expect_err("LET cannot redeclare a visible variable");
            assert!(
                error.to_string().contains("already declared"),
                "{query}: {error}"
            );
        }

        let match_redeclare = graph
            .query("CYPHER 25 MATCH (n) LET 1 AS n RETURN n", Params::new())
            .expect_err("LET cannot redeclare a matched variable");
        assert!(match_redeclare.to_string().contains("already declared"));

        let aggregate = graph
            .query(
                "CYPHER 25 LET count(*) AS total RETURN total",
                Params::new(),
            )
            .expect_err("LET cannot contain aggregate projections");
        assert!(aggregate
            .to_string()
            .contains("aggregating functions are not allowed in LET"));
    }

    #[test]
    fn use_embedded_graph_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query("CYPHER 25 USE 'neo4j' RETURN 1 AS value", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
        let result = graph
            .query(
                "CYPHER 25 USE 'neo' + '4j' RETURN 1 AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
        let mut params = Params::new();
        params.insert("graph".to_owned(), Value::String("neo4j".to_owned()));
        let parameterized = graph
            .query("CYPHER 25 USE $graph RETURN 1 AS value", params)
            .unwrap();
        assert_eq!(parameterized.rows[0].values[0], Value::Integer(1));
        let mut invalid_params = Params::new();
        invalid_params.insert("graph".to_owned(), Value::String("other".to_owned()));
        let invalid = graph
            .query("CYPHER 25 USE $graph RETURN 1 AS value", invalid_params)
            .expect_err("unknown graph must be rejected");
        assert!(invalid.to_string().contains("embedded neo4j graph"));
        let missing = graph
            .query("CYPHER 25 USE $missing RETURN 1 AS value", Params::new())
            .expect_err("missing graph parameter must be rejected");
        assert!(
            missing.to_string().contains("missing") && missing.to_string().contains("parameter")
        );
        let dynamic = graph
            .query(
                "CYPHER 25 USE toString('neo4j') RETURN 1 AS value",
                Params::new(),
            )
            .expect("static dynamic graph expression resolves to embedded neo4j");
        assert_eq!(dynamic.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn finish_terminates_query_with_empty_result() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 FINISH", Params::new()).unwrap();
        assert!(result.columns.is_empty());
        assert!(result.rows.is_empty());
        let after = graph
            .query("CYPHER 25 FINISH RETURN 1 AS value", Params::new())
            .expect_err("FINISH must terminate the query");
        assert!(!after.to_string().is_empty());
    }

    #[test]
    fn next_and_when_return_explicit_execution_boundaries() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let next = graph
            .query(
                "CYPHER 25 RETURN 1 AS value NEXT RETURN value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(next.rows[0].values[0], Value::Integer(1));
        let when = graph
            .query("CYPHER 25 WHEN true THEN RETURN 1 AS value", Params::new())
            .unwrap();
        assert_eq!(when.rows[0].values[0], Value::Integer(1));

        let nested_when = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS input RETURN input \
                 NEXT WHEN input = 1 THEN RETURN input AS value \
                 ELSE RETURN input + 10 AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(nested_when.columns, ["value"]);
        assert_eq!(
            nested_when
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [Value::Integer(1), Value::Integer(12)]
        );

        let no_match = graph
            .query("CYPHER 25 WHEN false THEN RETURN 1 AS value", Params::new())
            .unwrap();
        assert_eq!(no_match.columns, ["value"]);
        assert!(no_match.rows.is_empty());

        let no_row_branch = graph
            .query(
                "CYPHER 25 UNWIND [1] AS input RETURN input NEXT \
                 WHEN false THEN RETURN input AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(no_row_branch.columns, ["value"]);
        assert!(no_row_branch.rows.is_empty());
    }

    #[test]
    fn conditional_branches_enforce_column_and_scope_semantics() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let outer = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS input \
                 WHEN input = 1 THEN RETURN input AS value \
                 ELSE RETURN input + 10 AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(outer.columns, ["value"]);
        assert_eq!(
            outer
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [Value::Integer(1), Value::Integer(12)]
        );

        let multiple = graph
            .query(
                "CYPHER 25 UNWIND [1, 2, 3] AS n \
                 WHEN n = 1 THEN RETURN 'one' AS label \
                 WHEN n = 2 THEN RETURN 'two' AS label \
                 ELSE RETURN 'other' AS label",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            multiple
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::String("one".to_owned()),
                Value::String("two".to_owned()),
                Value::String("other".to_owned())
            ]
        );

        let next_columns = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS input RETURN input \
                 NEXT WHEN input = 1 THEN RETURN input AS result \
                 ELSE RETURN input + 10 AS result \
                 NEXT RETURN result",
                Params::new(),
            )
            .unwrap();
        assert_eq!(next_columns.columns, ["result"]);
        assert_eq!(
            next_columns
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [Value::Integer(1), Value::Integer(12)]
        );

        let braced_next = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS n RETURN n NEXT \
                 WHEN n = 1 THEN { \
                     RETURN n + 10 AS inner_value NEXT \
                     RETURN inner_value + n AS value \
                 } ELSE RETURN n AS value \
                 NEXT RETURN value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(braced_next.columns, ["value"]);
        assert_eq!(
            braced_next
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [Value::Integer(12), Value::Integer(2)]
        );

        let nested = graph
            .query(
                "CYPHER 25 WHEN true THEN { \
                     WHEN false THEN RETURN 1 AS value ELSE RETURN 2 AS value \
                 } ELSE RETURN 3 AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(nested.columns, ["value"]);
        assert_eq!(nested.rows[0].values[0], Value::Integer(2));

        let nested_call = graph
            .query(
                "CYPHER 25 WHEN true THEN \
                 CALL { WHEN false THEN RETURN 1 AS value ELSE RETURN 2 AS value } \
                 ELSE RETURN 3 AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(nested_call.columns, ["value"]);
        assert_eq!(nested_call.rows[0].values[0], Value::Integer(2));

        let call_conditional = graph
            .query(
                "CYPHER 25 CALL { WHEN true THEN RETURN 1 AS value ELSE RETURN 2 AS value } \
                 RETURN value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(call_conditional.columns, ["value"]);
        assert_eq!(call_conditional.rows[0].values[0], Value::Integer(1));

        let preserved_outer = graph
            .query(
                "CYPHER 25 RETURN 10 AS original NEXT \
                 WHEN original > 0 THEN { \
                     RETURN original + 1 AS adjusted NEXT \
                     RETURN adjusted + original AS result \
                 } ELSE { \
                     RETURN 0 AS adjusted NEXT RETURN adjusted AS result \
                 } \
                 NEXT RETURN result",
                Params::new(),
            )
            .unwrap();
        assert_eq!(preserved_outer.columns, ["result"]);
        assert_eq!(preserved_outer.rows[0].values[0], Value::Integer(21));

        let reordered = graph
            .query(
                "CYPHER 25 WHEN false THEN RETURN 2 AS y, 3 AS x ELSE RETURN 2 AS x, 5 AS y",
                Params::new(),
            )
            .unwrap();
        assert_eq!(reordered.columns, ["y", "x"]);
        assert_eq!(
            reordered.rows[0].values,
            [Value::Integer(5), Value::Integer(2)]
        );

        for (query, expected) in [
            (
                "CYPHER 25 WHEN true THEN RETURN 1 ELSE RETURN 2",
                "must use AS",
            ),
            (
                "CYPHER 25 WHEN true THEN RETURN 1 AS x NEXT WHEN false THEN RETURN 1 AS x, 2 AS y",
                "same number of columns",
            ),
            (
                "CYPHER 25 WHEN true THEN RETURN 1 AS first NEXT WHEN false THEN RETURN 2 AS second",
                "different column names",
            ),
            (
                "CYPHER 25 WHEN true THEN RETURN 1 AS first ELSE RETURN 2 AS second",
                "different column names",
            ),
            (
                "CYPHER 25 WHEN true THEN RETURN 1 AS value, 2 AS value",
                "duplicate output column",
            ),
            (
                "CYPHER 25 WHEN 1 THEN RETURN 1 AS value",
                "boolean expression",
            ),
        ] {
            let error = graph
                .query(query, Params::new())
                .expect_err("invalid conditional query must fail validation");
            assert!(
                error.to_string().contains(expected),
                "{query}: {error}"
            );
        }

        let non_boolean_parameter = graph
            .query(
                "CYPHER 25 WHEN $flag THEN RETURN 1 AS value",
                Params::from([("flag".to_owned(), Value::Integer(1))]),
            )
            .expect_err("non-boolean runtime WHEN predicate must fail");
        assert!(non_boolean_parameter.to_string().contains("boolean"));

        let leaked = graph
            .query(
                "CYPHER 25 RETURN 1 AS value NEXT \
                 WHEN true THEN RETURN value AS result NEXT RETURN value",
                Params::new(),
            )
            .expect_err("conditional output columns must replace outer bindings");
        assert!(leaked.to_string().contains("value"), "{leaked}");
    }

    #[test]
    fn subquery_expressions_execute_supported_read_queries() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for id in 1..=3 {
            graph
                .query(&format!("CREATE (:ExprItem {{id: {id}}})"), Params::new())
                .unwrap();
        }

        let exists = graph
            .query(
                "CYPHER 25 RETURN \
                 EXISTS { MATCH (n:ExprItem) RETURN n } AS present, \
                 EXISTS { MATCH (n:Missing) RETURN n } AS absent, \
                 EXISTS { RETURN 1 } AS unit",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            exists.rows[0].values,
            [
                Value::Boolean(true),
                Value::Boolean(false),
                Value::Boolean(true)
            ]
        );

        let count = graph
            .query(
                "CYPHER 25 RETURN \
                 COUNT { MATCH (n:ExprItem) RETURN n } AS total, \
                 COUNT { UNWIND [1, 2, 3] AS x RETURN x SKIP 1 LIMIT 1 } AS sliced, \
                 COUNT { UNWIND [1, 2, 3] AS x WITH x WHERE x > 1 RETURN x } AS filtered",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            count.rows[0].values,
            [Value::Integer(3), Value::Integer(1), Value::Integer(2)]
        );

        let correlated = graph
            .query(
                "CYPHER 25 UNWIND [1, 4] AS seed \
                 RETURN seed, EXISTS { \
                     MATCH (n:ExprItem) WHERE n.id = seed RETURN n \
                 } AS found",
                Params::new(),
            )
            .unwrap();
        assert_eq!(correlated.rows.len(), 2);
        assert_eq!(
            correlated.rows[0].values,
            [Value::Integer(1), Value::Boolean(true)]
        );
        assert_eq!(
            correlated.rows[1].values,
            [Value::Integer(4), Value::Boolean(false)]
        );

        let missing_return = graph
            .query(
                "CYPHER 25 RETURN \
                 EXISTS { MATCH (n:ExprItem) } AS present, \
                 COUNT { MATCH (n:ExprItem) } AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            missing_return.rows[0].values,
            [Value::Boolean(true), Value::Integer(3)]
        );

        let nested = graph
            .query(
                "CYPHER 25 RETURN COUNT { \
                     MATCH (n:ExprItem) \
                     WHERE EXISTS { \
                         MATCH (m:ExprItem) WHERE m.id = n.id RETURN m \
                     } \
                     RETURN n \
                 } AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(nested.rows[0].values, [Value::Integer(3)]);

        let write_count = graph
            .query(
                "CYPHER 25 MATCH (n:ExprItem {id: 1}) \
                 SET n.total = COUNT { MATCH (m:ExprItem) RETURN m } \
                 RETURN n.total AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(write_count.rows[0].values, [Value::Integer(3)]);

        let isolated = graph
            .query(
                "CYPHER 25 RETURN EXISTS { MATCH (inner) RETURN inner }, inner",
                Params::new(),
            )
            .expect_err("subquery expression bindings must not leak");
        assert!(isolated.to_string().contains("inner"));
    }

    #[test]
    fn conditional_node_writes_share_the_statement_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let result = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS n RETURN n NEXT \
                 WHEN n = 2 THEN { CREATE (m:BranchWrite {value: n}) RETURN m.value AS value } \
                 ELSE RETURN n AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result
                .rows
                .into_iter()
                .map(|row| row.values)
                .collect::<Vec<_>>(),
            [vec![Value::Integer(1)], vec![Value::Integer(2)]],
        );

        let mut transaction = graph.transaction().unwrap();
        let inserted = transaction
            .query(
                "CYPHER 25 WHEN true THEN { INSERT (:BranchWrite {value: 3}) FINISH }",
                Params::new(),
            )
            .unwrap();
        assert!(inserted.rows.is_empty());
        let count = transaction
            .query("MATCH (n:BranchWrite) RETURN count(n) AS n", Params::new())
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(2)]);
        transaction.rollback().unwrap();

        let failed = graph.query(
            "CYPHER 25 UNWIND [1, 0] AS n RETURN n NEXT \
             WHEN true THEN CREATE (:BranchWrite {value: 10 / n})",
            Params::new(),
        );
        assert!(failed.is_err());
        let persisted = graph
            .query(
                "MATCH (n:BranchWrite) RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(persisted.rows.len(), 1);
        assert_eq!(persisted.rows[0].values, [Value::Integer(2)]);

        let mut read_only = graph
            .transaction_with_options(TransactionOptions {
                read_only: true,
                ..TransactionOptions::default()
            })
            .unwrap();
        assert!(matches!(
            read_only.query(
                "CYPHER 25 WHEN false THEN CREATE (:BranchWrite)",
                Params::new()
            ),
            Err(Error::AccessMode)
        ));
    }

    #[test]
    fn conditional_delete_updates_selected_rows_and_rolls_back_on_failure() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchDelete {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:BranchDelete {id: 2})", Params::new())
            .unwrap();

        let result = graph
            .query(
                "CYPHER 25 MATCH (n:BranchDelete) WHERE n.id = 1 RETURN n NEXT \
                 WHEN n.id = 1 THEN DELETE n",
                Params::new(),
            )
            .unwrap();
        assert!(result.rows.is_empty());
        let count = graph
            .query(
                "MATCH (n:BranchDelete) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(1)]);

        let failed = graph.query(
            "CYPHER 25 MATCH (n:BranchDelete) RETURN n NEXT \
             WHEN n.id = 2 THEN DELETE n",
            Params::new(),
        );
        assert!(failed.is_ok());
        let remaining = graph
            .query(
                "MATCH (n:BranchDelete) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(remaining.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn conditional_delete_removes_multiple_bound_nodes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:DeleteMulti {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:DeleteMulti {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:DeleteMulti {id: 1}), (b:DeleteMulti {id: 2}) RETURN a, b NEXT \
                 WHEN true THEN DETACH DELETE a, b FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:DeleteMulti) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn deleting_parallel_relationships_preserves_sparse_chain_degrees() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:SparseLeft)", "CREATE (:SparseRight)",
            "MATCH (a:SparseLeft), (b:SparseRight) CREATE (a)-[:OLDER]->(b)",
            "MATCH (a:SparseLeft), (b:SparseRight) CREATE (a)-[:NEWER]->(b)",
            "CYPHER 25 MATCH (a)-[r:OLDER]->(b), (a)-[s:NEWER]->(b) RETURN r,s NEXT WHEN true THEN DELETE r,s FINISH"] {
            graph.query(query, Params::new()).unwrap();
        }
        drop(graph);
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query("MATCH ()-[r]->() RETURN count(r)", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn conditional_delete_removes_multiple_bound_relationships() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for label in [
            "DeleteRelLeftOne",
            "DeleteRelRightOne",
            "DeleteRelLeftTwo",
            "DeleteRelRightTwo",
        ] {
            graph
                .query(&format!("CREATE (:{label})"), Params::new())
                .unwrap();
        }
        graph
            .query("MATCH (a:DeleteRelLeftOne), (b:DeleteRelRightOne) CREATE (a)-[:DELETE_REL_ONE]->(b)", Params::new())
            .unwrap();
        graph
            .query("MATCH (a:DeleteRelLeftTwo), (b:DeleteRelRightTwo) CREATE (a)-[:DELETE_REL_TWO]->(b)", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:DeleteRelLeftOne)-[r1:DELETE_REL_ONE]->(b:DeleteRelRightOne) \
                 MATCH (c:DeleteRelLeftTwo)-[r2:DELETE_REL_TWO]->(d:DeleteRelRightTwo) \
                 RETURN r1, r2 NEXT WHEN true THEN DELETE r1, r2 FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query("MATCH ()-[r]->() RETURN count(r) AS count", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn conditional_delete_removes_mixed_node_and_relationship_bindings() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:DeleteMixedLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:DeleteMixedRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:DeleteMixedLeft), (b:DeleteMixedRight) CREATE (a)-[:DELETE_MIXED]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:DeleteMixedLeft)-[r:DELETE_MIXED]->(b:DeleteMixedRight) RETURN a, r NEXT \
                 WHEN true THEN DETACH DELETE r, a FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:DeleteMixedLeft) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn conditional_set_updates_selected_graph_entities() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchSet {id: 1})", Params::new())
            .unwrap();

        graph
            .query(
                "CYPHER 25 MATCH (n:BranchSet) RETURN n NEXT \
                 WHEN n.id = 1 THEN SET n.value = 3",
                Params::new(),
            )
            .unwrap();
        let value = graph
            .query("MATCH (n:BranchSet) RETURN n.value AS value", Params::new())
            .unwrap();
        assert_eq!(value.rows[0].values, [Value::Integer(3)]);
    }

    #[test]
    fn conditional_set_applies_multiple_items_per_branch() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchMultiSet {id: 1})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:BranchMultiSet) RETURN n NEXT \
                 WHEN true THEN SET n.first = 1, n.second = 2 FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchMultiSet) RETURN n.first AS first, n.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
        assert_eq!(result.rows[0].values[1], Value::Integer(2));
    }

    #[test]
    fn conditional_set_applies_multiple_labels_and_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchLabelSet {id: 1})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:BranchLabelSet) RETURN n NEXT \
                 WHEN true THEN SET n.first = 1, n:ExtraOne:ExtraTwo FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchLabelSet) RETURN labels(n) AS labels, n.first AS first",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[1], Value::Integer(1));
        let Value::List(labels) = &result.rows[0].values[0] else {
            panic!("labels should be a list");
        };
        assert!(labels.contains(&Value::String("ExtraOne".to_owned())));
        assert!(labels.contains(&Value::String("ExtraTwo".to_owned())));
    }

    #[test]
    fn conditional_set_updates_relationship_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph.query("CREATE (:SetRelLeft)", Params::new()).unwrap();
        graph.query("CREATE (:SetRelRight)", Params::new()).unwrap();
        graph
            .query(
                "MATCH (a:SetRelLeft), (b:SetRelRight) CREATE (a)-[:SET_REL]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:SetRelLeft)-[r:SET_REL]->(b:SetRelRight) RETURN r NEXT \
                 WHEN true THEN SET r.first = 1, r.second = 2 FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:SET_REL]->() RETURN r.first AS first, r.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );
    }

    #[test]
    fn conditional_remove_updates_relationship_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:RemoveRelLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:RemoveRelRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:RemoveRelLeft), (b:RemoveRelRight) CREATE (a)-[:REMOVE_REL {first: 1, second: 2}]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:RemoveRelLeft)-[r:REMOVE_REL]->(b:RemoveRelRight) RETURN r NEXT \
                 WHEN true THEN REMOVE r.first, r.second FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:REMOVE_REL]->() RETURN r.first AS first, r.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Null, Value::Null]);
    }

    #[test]
    fn conditional_set_replaces_relationship_properties_with_a_map() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph.query("CREATE (:MapRelLeft)", Params::new()).unwrap();
        graph.query("CREATE (:MapRelRight)", Params::new()).unwrap();
        graph
            .query(
                "MATCH (a:MapRelLeft), (b:MapRelRight) CREATE (a)-[:MAP_REL {old: 1}]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:MapRelLeft)-[r:MAP_REL]->(b:MapRelRight) RETURN r NEXT \
                 WHEN true THEN SET r = {fresh: 2} FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:MAP_REL]->() RETURN r.fresh AS fresh, r.old AS old",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Integer(2), Value::Null]);
    }

    #[test]
    fn conditional_set_replaces_node_properties_with_a_map() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MapNode {old: 1})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:MapNode) RETURN n NEXT \
                 WHEN true THEN SET n = {fresh: 2} FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:MapNode) RETURN n.fresh AS fresh, n.old AS old",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Integer(2), Value::Null]);
    }

    #[test]
    fn conditional_set_merges_node_properties_with_a_map() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MapMergeNode {old: 1})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:MapMergeNode) RETURN n NEXT \
                 WHEN true THEN SET n += {fresh: 2} FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:MapMergeNode) RETURN n.fresh AS fresh, n.old AS old",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(1)]
        );
    }

    #[test]
    fn conditional_set_merges_relationship_properties_with_a_map() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MapMergeRelLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:MapMergeRelRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:MapMergeRelLeft), (b:MapMergeRelRight) CREATE (a)-[:MAP_MERGE_REL {old: 1}]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:MapMergeRelLeft)-[r:MAP_MERGE_REL]->(b:MapMergeRelRight) RETURN r NEXT \
                 WHEN true THEN SET r += {fresh: 2} FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:MAP_MERGE_REL]->() RETURN r.fresh AS fresh, r.old AS old",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(1)]
        );
    }

    #[test]
    fn conditional_map_set_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MapRollback {old: 1})", Params::new())
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 MATCH (n:MapRollback) RETURN n NEXT \
                 WHEN true THEN SET n += {fresh: 2} FINISH",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH (n:MapRollback) RETURN n.fresh AS fresh, n.old AS old",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Null, Value::Integer(1)]);
    }

    #[test]
    fn conditional_foreach_updates_relationship_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ForeachRelLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ForeachRelRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:ForeachRelLeft), (b:ForeachRelRight) CREATE (a)-[:FOREACH_REL]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:ForeachRelLeft)-[r:FOREACH_REL]->(b:ForeachRelRight) RETURN r NEXT \
                 WHEN true THEN FOREACH (x IN [8, 9] | SET r.value = x) FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:FOREACH_REL]->() RETURN r.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(9));
    }

    #[test]
    fn conditional_foreach_merges_relationship_properties_with_a_map() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ForeachMapLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ForeachMapRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:ForeachMapLeft), (b:ForeachMapRight) CREATE (a)-[:FOREACH_MAP {old: 1}]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:ForeachMapLeft)-[r:FOREACH_MAP]->(b:ForeachMapRight) RETURN r NEXT \
                 WHEN true THEN FOREACH (x IN [2, 3] | SET r += {fresh: x}) FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:FOREACH_MAP]->() RETURN r.fresh AS fresh, r.old AS old",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(3), Value::Integer(1)]
        );
    }

    #[test]
    fn conditional_foreach_applies_set_items_per_list_value() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchForeach {id: 1})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:BranchForeach) RETURN n NEXT \
                 WHEN true THEN FOREACH (x IN [1, 2] | SET n.value = x) FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchForeach) RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(2));
    }

    #[test]
    fn conditional_foreach_applies_multiple_set_items() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchForeachMulti {id: 1})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:BranchForeachMulti) RETURN n NEXT \
                 WHEN true THEN FOREACH (x IN [5, 6] | SET n.first = x, n.second = x + 1) FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchForeachMulti) RETURN n.first AS first, n.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(6), Value::Integer(7)]
        );
    }

    #[test]
    fn conditional_foreach_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchForeachRollback {id: 1})", Params::new())
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 MATCH (n:BranchForeachRollback) RETURN n NEXT \
                 WHEN true THEN FOREACH (x IN [1, 2] | SET n.value = x) FINISH",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchForeachRollback) RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Null);
    }

    #[test]
    fn conditional_merge_creates_or_matches_a_node() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BranchMerge {id: 1}) FINISH",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BranchMerge {id: 1}) FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchMerge) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn conditional_merge_applies_on_create_and_on_match_actions() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BranchMergeAction {id: 1}) \
                 ON CREATE SET n.created = true ON MATCH SET n.matched = true FINISH",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BranchMergeAction {id: 1}) \
                 ON CREATE SET n.created = true ON MATCH SET n.matched = true FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchMergeAction) RETURN n.created AS created, n.matched AS matched",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Boolean(true));
        assert_eq!(result.rows[0].values[1], Value::Boolean(true));
    }

    #[test]
    fn conditional_merge_creates_or_matches_a_relationship() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph.query("CREATE (:MergeLeft)", Params::new()).unwrap();
        graph.query("CREATE (:MergeRight)", Params::new()).unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:MergeLeft), (b:MergeRight) RETURN a, b NEXT \
                 WHEN true THEN MERGE (a)-[:MERGE_LINK]->(b) FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (:MergeLeft)-[r:MERGE_LINK]->(:MergeRight) RETURN count(r) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn conditional_relationship_merge_applies_on_create_and_on_match_actions() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MergeActionLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:MergeActionRight)", Params::new())
            .unwrap();
        let query = "CYPHER 25 MATCH (a:MergeActionLeft), (b:MergeActionRight) RETURN a, b NEXT \
                     WHEN true THEN MERGE (a)-[r:MERGE_ACTION]->(b) \
                     ON CREATE SET r.created = true ON MATCH SET r.matched = true FINISH";
        graph.query(query, Params::new()).unwrap();
        graph.query(query, Params::new()).unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:MERGE_ACTION]->() RETURN r.created AS created, r.matched AS matched",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Boolean(true));
        assert_eq!(result.rows[0].values[1], Value::Boolean(true));
    }

    #[test]
    fn conditional_merge_actions_apply_multiple_set_items() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let query = "CYPHER 25 WHEN true THEN MERGE (n:BranchMergeMultiAction {id: 1}) \
                     ON CREATE SET n.first = 1, n.second = 2 \
                     ON MATCH SET n.first = 3, n.second = 4 FINISH";
        graph.query(query, Params::new()).unwrap();
        graph.query(query, Params::new()).unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchMergeMultiAction) RETURN n.first AS first, n.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(3), Value::Integer(4)]
        );
    }

    #[test]
    fn conditional_relationship_merge_actions_apply_multiple_set_items() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MergeMultiLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:MergeMultiRight)", Params::new())
            .unwrap();
        let query = "CYPHER 25 MATCH (a:MergeMultiLeft), (b:MergeMultiRight) RETURN a, b NEXT \
                     WHEN true THEN MERGE (a)-[r:MERGE_MULTI]->(b) \
                     ON CREATE SET r.first = 1, r.second = 2 \
                     ON MATCH SET r.first = 3, r.second = 4 FINISH";
        graph.query(query, Params::new()).unwrap();
        graph.query(query, Params::new()).unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:MERGE_MULTI]->() RETURN r.first AS first, r.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(3), Value::Integer(4)]
        );
    }

    #[test]
    fn conditional_relationship_merge_returns_relationship_projection() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MergeReturnLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:MergeReturnRight)", Params::new())
            .unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH (a:MergeReturnLeft), (b:MergeReturnRight) RETURN a, b NEXT \
                 WHEN true THEN MERGE (a)-[r:MERGE_RETURN {value: 7}]->(b) RETURN r.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(7));
    }

    #[test]
    fn conditional_merge_writes_roll_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BranchMergeRollback {id: 1}) FINISH",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchMergeRollback) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn conditional_merge_returns_merged_node_projection() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BranchMergeReturn {id: 7}) \
                 RETURN n.id AS id",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["id"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(7));
    }

    #[test]
    fn conditional_remove_updates_selected_graph_entities() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:BranchRemove {id: 1, stale: true})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:BranchRemove) RETURN n NEXT \
                 WHEN true THEN REMOVE n.stale FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchRemove) RETURN n.stale AS stale",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Null);
    }

    #[test]
    fn conditional_remove_applies_multiple_items_per_branch() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query(
                "CREATE (:BranchMultiRemove {id: 1, first: true, second: true})",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:BranchMultiRemove) RETURN n NEXT \
                 WHEN true THEN REMOVE n.first, n.second FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:BranchMultiRemove) RETURN n.first AS first, n.second AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Null, Value::Null]);
    }

    #[test]
    fn conditional_remove_applies_multiple_labels_and_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query(
                "CREATE (:RemoveLabelOne:RemoveLabelTwo {first: 1, second: 2})",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:RemoveLabelOne) RETURN n NEXT \
                 WHEN true THEN REMOVE n.first, n.second, n:RemoveLabelOne:RemoveLabelTwo FINISH",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n) WHERE n.second IS NULL RETURN labels(n) AS labels, n.first AS first",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values[1], Value::Null);
        let Value::List(labels) = &result.rows[0].values[0] else {
            panic!("labels should be a list");
        };
        assert!(!labels.contains(&Value::String("RemoveLabelOne".to_owned())));
        assert!(!labels.contains(&Value::String("RemoveLabelTwo".to_owned())));
    }

    #[test]
    fn conditional_relationship_create_uses_outer_node_bindings() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (a:BranchRel {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (b:BranchRel {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:BranchRel {id: 1}), (b:BranchRel {id: 2}) \
                 RETURN a, b NEXT WHEN true THEN CREATE (a)-[:BRANCH_LINK]->(b)",
                Params::new(),
            )
            .unwrap();
        let count = graph
            .query(
                "MATCH (:BranchRel)-[r:BRANCH_LINK]->(:BranchRel) RETURN count(r) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn conditional_relationship_create_returns_created_relationship() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:CreateReturnLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:CreateReturnRight)", Params::new())
            .unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH (a:CreateReturnLeft), (b:CreateReturnRight) RETURN a, b NEXT \
                 WHEN true THEN CREATE (a)-[r:CREATE_RETURN {value: 9}]->(b) RETURN r.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(9));
    }

    #[test]
    fn conditional_relationship_create_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:RollbackLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:RollbackRight)", Params::new())
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 MATCH (a:RollbackLeft), (b:RollbackRight) RETURN a, b NEXT \
                 WHEN true THEN CREATE (a)-[:ROLLBACK_REL]->(b) FINISH",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:ROLLBACK_REL]->() RETURN count(r) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn conditional_relationship_insert_returns_created_relationship() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:InsertReturnLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:InsertReturnRight)", Params::new())
            .unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH (a:InsertReturnLeft), (b:InsertReturnRight) RETURN a, b NEXT \
                 WHEN true THEN INSERT (a)-[r:INSERT_RETURN {value: 11}]->(b) RETURN r.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(11));
    }

    #[test]
    fn conditional_node_insert_returns_created_node() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 WHEN true THEN INSERT (n:InsertReturnNode {value: 13}) \
                 RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(13));
    }

    #[test]
    fn conditional_node_insert_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 WHEN true THEN INSERT (:InsertRollback {id: 1}) FINISH",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH (n:InsertRollback) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn conditional_node_create_returns_created_node() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 WHEN true THEN CREATE (n:CreateReturnNode {value: 17}) \
                 RETURN n.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(17));
    }

    #[test]
    fn conditional_node_create_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 WHEN true THEN CREATE (:CreateRollback {id: 1}) FINISH",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH (n:CreateRollback) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
    }

    #[test]
    fn conditional_multi_relationship_create_returns_each_relationship() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph.query("CREATE (:ChainLeft)", Params::new()).unwrap();
        graph.query("CREATE (:ChainMiddle)", Params::new()).unwrap();
        graph.query("CREATE (:ChainRight)", Params::new()).unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH (a:ChainLeft), (b:ChainMiddle), (c:ChainRight) RETURN a, b, c NEXT \
                 WHEN true THEN CREATE (a)-[r:CHAIN_AB {value: 1}]->(b)-[s:CHAIN_BC {value: 2}]->(c) \
                 RETURN r.value AS first, s.value AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );
    }

    #[test]
    fn conditional_multi_relationship_insert_returns_each_relationship() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:InsertChainLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:InsertChainMiddle)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:InsertChainRight)", Params::new())
            .unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH (a:InsertChainLeft), (b:InsertChainMiddle), (c:InsertChainRight) RETURN a, b, c NEXT \
                 WHEN true THEN INSERT (a)-[r:INSERT_CHAIN_AB {value: 3}]->(b)-[s:INSERT_CHAIN_BC {value: 4}]->(c) \
                 RETURN r.value AS first, s.value AS second",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(3), Value::Integer(4)]
        );
    }

    #[test]
    fn conditional_delete_handles_aliases_and_node_first_order() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:OrderLeft)",
            "CREATE (:OrderRight)",
            "MATCH (a:OrderLeft),(b:OrderRight) CREATE (a)-[:ORDER_LINK]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:OrderLeft)-[r:ORDER_LINK]->(b) RETURN a,r,r AS alias NEXT WHEN true THEN DETACH DELETE a,r,alias FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH (n) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn conditional_merge_keeps_relationship_endpoints_in_scope() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:OuterStart {id: 1})", "CREATE (:OuterEnd {id: 2})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:OuterStart),(b:OuterEnd) RETURN a,b NEXT WHEN true THEN MERGE (a)-[r:OUTER_EDGE]->(b) RETURN a.id AS x, type(r) AS t, b.id AS y", Params::new()).unwrap();
        assert_eq!(
            result.rows[0].values,
            [
                Value::Integer(1),
                Value::String("OUTER_EDGE".into()),
                Value::Integer(2)
            ]
        );
        let result = graph
            .query("MATCH ()-[r:OUTER_EDGE]->() RETURN count(r)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn conditional_merge_uses_outer_keys_and_returns_outer_columns() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:OuterKey {id: 5})", Params::new())
            .unwrap();
        let result = graph.query("CYPHER 25 UNWIND [5,6] AS key RETURN key NEXT WHEN true THEN MERGE (n:OuterKey {id: key}) RETURN key AS input, n.id AS output", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 2);
        assert_eq!(
            result.rows[1].values,
            [Value::Integer(6), Value::Integer(6)]
        );
        let result = graph
            .query("MATCH (n:OuterKey) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn conditional_merge_validates_unselected_branch_dependencies() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:ScopeAnchor)", "CREATE (:ScopeOther)"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph
            .query(
                "CYPHER 25 WHEN false THEN MERGE (n:BadScope {id: missing}) FINISH",
                Params::new(),
            )
            .unwrap_err();
        assert!(result.to_string().contains("missing"));
        graph
            .query(
                "CYPHER 25 WHEN true THEN MERGE (n:BadScope) ON MATCH SET n.v = undefined FINISH",
                Params::new(),
            )
            .unwrap_err();
        let result = graph
            .query("MATCH (n) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn conditional_create_resolves_row_create_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:PropLeft {id: 4})", "CREATE (:PropRight {id: 5})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:PropLeft),(b:PropRight) RETURN a,b,7 AS key NEXT WHEN true THEN CREATE (a)<-[r:ROW_CREATE {v: key, leftId: a.id}]-(b) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query(
                "MATCH (:PropRight)-[r:ROW_CREATE]->(:PropLeft) RETURN r.v, r.leftId",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(7), Value::Integer(4)]
        );
    }

    #[test]
    fn conditional_merge_resolves_row_merge_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:PropLeft {id: 4})", "CREATE (:PropRight {id: 5})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:PropLeft),(b:PropRight) RETURN a,b,7 AS key NEXT WHEN true THEN MERGE (a)<-[r:ROW_MERGE {v: key, leftId: a.id}]-(b) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query(
                "MATCH (:PropRight)-[r:ROW_MERGE]->(:PropLeft) RETURN r.v, r.leftId",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(7), Value::Integer(4)]
        );
    }

    #[test]
    fn conditional_create_checks_later_properties_and_duplicate_bindings() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for pattern in [
            "(a)-[:T {ok:1, bad:missing}]->(b)",
            "(a)-[a:T]->(b)",
            "(a)-[:T]->(b:Redeclared)",
        ] {
            let query = format!(
                "CYPHER 25 MATCH (a),(b) RETURN a,b NEXT WHEN false THEN CREATE {pattern} FINISH"
            );
            assert!(matches!(
                graph.query(&query, Params::new()),
                Err(Error::Validation(_))
            ));
        }
    }

    #[test]
    fn conditional_set_uses_outer_scalar_and_peer_node() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN SET n.v = m.id + k, n.copy = n.v FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH (n:RowTarget) RETURN n.v, n.copy", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(8), Value::Integer(8)]
        );
    }

    #[test]
    fn conditional_foreach_uses_outer_bindings() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN FOREACH (x IN [1,2] | SET n.v = m.id + k + x) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH (n:RowTarget) RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(10)]);
    }

    #[test]
    fn conditional_foreach_skips_null_input() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN FOREACH (x IN null | SET n.v = x) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH (n:RowTarget) RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn conditional_merge_node_actions_read_imported_values() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN MERGE (x:RowMerged {id: k}) ON CREATE SET x.v = m.id + k FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH (n:RowMerged) RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(8)]);
    }

    #[test]
    fn conditional_relationship_actions_read_endpoints() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN MERGE (n)-[r:PEER_ACTION]->(m) ON CREATE SET r.v = m.id + k FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH ()-[n:PEER_ACTION]->() RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(8)]);
    }

    #[test]
    fn conditional_foreach_orders_remove_and_set() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN FOREACH (x IN [2,3] | REMOVE n.v SET n.v = x REMOVE n.v) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query("MATCH (n:RowTarget) RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Null]);
    }

    #[test]
    fn conditional_foreach_creates_local_nodes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN FOREACH (x IN [1,2] | CREATE (c:LoopChild {id:x}) SET c.v = x + k) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query(
                "MATCH (n:LoopChild) RETURN count(n), sum(n.v)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(13)]
        );
    }

    #[test]
    fn conditional_foreach_links_local_nodes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN FOREACH (x IN [1,2] | CREATE (c:LoopChild {id:x}) CREATE (n)-[r:LOOP_EDGE]->(c) SET r.v = x) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query(
                "MATCH (:RowTarget)-[n:LOOP_EDGE]->(:LoopChild) RETURN sum(n.v)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(3)]);
    }

    #[test]
    fn conditional_foreach_inserts_local_nodes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (n:RowTarget),(m:RowSource) RETURN n,m,5 AS k NEXT WHEN true THEN FOREACH (x IN [1,2] | INSERT (c:LoopInserted {id:x}) INSERT (n)-[:ITERATED]->(c)) FINISH", Params::new()).unwrap();
        assert!(result.rows.is_empty());
        let result = graph
            .query(
                "MATCH (:RowTarget)-[:ITERATED]->(n:LoopInserted) RETURN count(n)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn union_next_dispatches_writes_after_distinct_and_all() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for (operator, expected) in [("UNION", 1), ("UNION ALL", 2)] {
            let query = format!("CYPHER 25 RETURN 1 AS k {operator} RETURN 1 AS k NEXT WHEN true THEN CREATE (n:UnionWrite {{v:k}}) RETURN n.v AS v");
            let result = graph.query(&query, Params::new()).unwrap();
            assert_eq!(result.rows.len(), expected);
            assert_eq!(result.rows[0].values, [Value::Integer(1)]);
        }
        let error = graph.query("CYPHER 25 RETURN 1 AS k UNION ALL RETURN 0 AS k NEXT WHEN true THEN CREATE (:UnionWrite {v: 10 / k}) FINISH", Params::new());
        assert!(error.is_err());
        let result = graph
            .query("MATCH (n:UnionWrite) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Integer(3)]);
    }

    #[test]
    fn consecutive_create_writes_are_atomic() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 CREATE (:Sequence {id: 1}) CREATE (:Sequence {id: 2})",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        let count = graph
            .query("MATCH (n:Sequence) RETURN count(n) AS count", Params::new())
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(2)]);

        let failed = graph.query(
            "CYPHER 25 CREATE (:Sequence {id: 3}) CREATE (:Sequence {id: 4}) \
             CREATE (n:Sequence {id: $missing})",
            Params::new(),
        );
        assert!(failed.is_err());
        let count = graph
            .query("MATCH (n:Sequence) RETURN count(n) AS count", Params::new())
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn load_csv_reads_rows_and_headers_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let csv = home.path().join("people.csv");
        std::fs::write(&csv, "name,age\nAda,36\nGrace,28\n").unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                &format!(
                    "LOAD CSV WITH HEADERS FROM '{}' AS row RETURN row.name AS name",
                    csv.display()
                ),
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["name"]);
        assert_eq!(result.rows.len(), 2);
        assert_eq!(result.rows[0].values[0], Value::String("Ada".to_owned()));
    }

    #[test]
    fn load_csv_reads_http_urls_through_public_api() {
        use std::io::{Read, Write};
        use std::net::TcpListener;
        use std::thread;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let worker = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request);
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\nConnection: close\r\n\r\nname\nAda\n",
                )
                .unwrap();
        });
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                &format!(
                    "LOAD CSV WITH HEADERS FROM 'http://{address}/people.csv' AS row RETURN row.name AS name"
                ),
                Params::new(),
            )
            .unwrap();
        worker.join().unwrap();
        assert_eq!(result.rows[0].values[0], Value::String("Ada".to_owned()));
    }

    #[test]
    fn load_csv_https_reports_tls_or_network_error() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let error = graph
            .query(
                "LOAD CSV FROM 'https://example.com/people.csv' AS row RETURN row",
                Params::new(),
            )
            .expect_err("HTTPS requires a TLS backend");
        assert!(error.to_string().contains("HTTPS") || error.to_string().contains("TLS"));
    }

    #[test]
    fn start_node_id_lookup_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Person {name: 'Ada'})", Params::new())
            .unwrap();
        let result = graph
            .query("START n=node(0) RETURN n.name AS name", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::String("Ada".to_owned()));
    }

    #[test]
    fn query_block_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("{ RETURN 1 AS value }", Params::new()).unwrap();
        assert_eq!(result.columns, ["value"]);
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn multi_hop_pattern_predicate_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for id in 1..=3 {
            graph
                .query(&format!("CREATE (:PathTest {{id: {id}}})"), Params::new())
                .unwrap();
        }
        graph
            .query(
                "MATCH (a:PathTest {id: 1}), (b:PathTest {id: 2})
                 CREATE (a)-[:STEP]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "MATCH (b:PathTest {id: 2}), (c:PathTest {id: 3})
                 CREATE (b)-[:STEP]->(c)",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (a:PathTest) WHERE (a)-[:STEP]->()-[:STEP]->() RETURN a.id AS id",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn pattern_comprehension_projects_matched_path_values() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (a:PatternComp {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (b:PatternComp {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:PatternComp {id: 1}), (b:PatternComp {id: 2}) \
                 CREATE (a)-[:`NEXT`]->(b)",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (a:PatternComp {id: 1}) \
                 RETURN [(a)-[:`NEXT`]->(b) | b.id] AS ids",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            result.rows[0].values,
            [Value::List(vec![Value::Integer(2)])]
        );
    }

    #[test]
    fn map_projection_accepts_map_bindings() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "UNWIND [{name: 'Ada', age: 36}] AS person RETURN person { .name } AS projected",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values[0],
            Value::Map(BTreeMap::from([(
                "name".to_owned(),
                Value::String("Ada".to_owned())
            )]))
        );
    }

    #[test]
    fn temporal_spatial_and_vector_constructors_return_typed_values() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "RETURN date('2026-12-22') AS d, point({x: 1.0, y: 2.0}) AS p, vector([1.0, 2.0]) AS v",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        for value in &result.rows[0].values {
            assert!(matches!(value, Value::Map(_)));
        }
    }

    #[test]
    fn quantified_path_pattern_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for id in 1..=3 {
            graph
                .query(&format!("CREATE (:Quantified {{id: {id}}})"), Params::new())
                .unwrap();
        }
        graph
            .query(
                "MATCH (a:Quantified {id: 1}), (b:Quantified {id: 2}) CREATE (a)-[:STEP]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "MATCH (a:Quantified {id: 2}), (b:Quantified {id: 3}) CREATE (a)-[:STEP]->(b)",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH ((a:Quantified)-[:STEP]->(b:Quantified)){1,2} RETURN a.id AS start_id, b.id AS end_id",
                Params::new(),
            )
            .unwrap();
        assert!(result
            .rows
            .iter()
            .any(|row| { row.values == [Value::Integer(1), Value::Integer(2)] }));

        let exact = graph
            .query(
                "MATCH ((a:Quantified)-[:STEP]->(b:Quantified)){2} \
                 RETURN a.id AS start_id, b.id AS end_id",
                Params::new(),
            )
            .unwrap();
        assert!(exact
            .rows
            .iter()
            .any(|row| row.values == [Value::Integer(1), Value::Integer(3)]));

        let plus = graph
            .query(
                "MATCH ((a:Quantified)-[:STEP]->(b:Quantified))+ \
                 RETURN a.id AS start_id, b.id AS end_id",
                Params::new(),
            )
            .unwrap();
        assert!(plus
            .rows
            .iter()
            .any(|row| row.values == [Value::Integer(1), Value::Integer(3)]));
    }

    #[test]
    fn repeatable_elements_simple_pattern_executes_through_public_api() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (a:Repeatable {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (b:Repeatable {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:Repeatable {id: 1}), (b:Repeatable {id: 2}) \
                 CREATE (a)-[:`NEXT`]->(b)",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH REPEATABLE ELEMENTS (a)-[:`NEXT`]->(b) \
                 RETURN a.id AS beginId, b.id AS endId",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(1), Value::Integer(2)]
        );
    }

    #[test]
    fn optional_call_subquery_preserves_outer_rows() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 UNWIND [1] AS input OPTIONAL CALL () { RETURN 2 AS value } RETURN input, value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.columns, ["input", "value"]);
        assert_eq!(result.rows.len(), 1);
        let empty = graph
            .query(
                "CYPHER 25 UNWIND [1] AS input OPTIONAL CALL () { MATCH (missing:NoSuchLabel) RETURN missing } RETURN input",
                Params::new(),
            )
            .unwrap();
        assert_eq!(empty.columns, ["input"]);
        assert_eq!(empty.rows.len(), 1);
        let nested = graph
            .query(
                "CYPHER 25 UNWIND [1] AS input CALL (input) { RETURN input + 1 AS value } RETURN input, value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(nested.rows[0].values[0], Value::Integer(1));
        assert_eq!(nested.rows[0].values[1], Value::Integer(2));
        let deeply_nested = graph
            .query(
                "CYPHER 25 CALL () { CALL () { RETURN 3 AS value } RETURN value } RETURN value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(deeply_nested.rows[0].values[0], Value::Integer(3));
        let post_with_nested = graph
            .query(
                "CYPHER 25 CALL () { WITH 1 AS seed CALL () { RETURN 2 AS value } RETURN value } RETURN value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(post_with_nested.rows[0].values[0], Value::Integer(2));
        let isolated = graph
            .query(
                "CYPHER 25 UNWIND [1] AS outer CALL () { RETURN outer } RETURN outer",
                Params::new(),
            )
            .expect_err("CALL () must isolate outer variables");
        assert!(isolated.to_string().contains("not bound"));
        let imported = graph
            .query(
                "CYPHER 25 UNWIND [4] AS outer CALL (outer) { RETURN outer + 1 AS value } RETURN value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(imported.rows[0].values[0], Value::Integer(5));
    }

    #[test]
    fn transaction_subquery_executes_supported_read_body() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS value } IN TRANSACTIONS OF 1 ROW",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
        let result = graph
            .query("MATCH (n) RETURN count(n) AS total", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(0));
        let count = graph
            .query(
                "RETURN COUNT { MATCH (n) RETURN n } AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(count.rows[0].values[0], Value::Integer(0));

        let batched = graph
            .query(
                "CYPHER 25 UNWIND [1, 2, 3] AS value CALL (value) { RETURN value AS result } \
                 IN TRANSACTIONS OF 1 ROW",
                Params::new(),
            )
            .unwrap();
        assert_eq!(batched.rows.len(), 3);

        let concurrent = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS value } \
                 IN 2 CONCURRENT TRANSACTIONS OF 1 ROW DISJOINT BY NONE \
                 ON ERROR CONTINUE",
                Params::new(),
            )
            .unwrap();
        assert_eq!(concurrent.rows.len(), 1);

        let concurrent_rows = graph
            .query(
                "CYPHER 25 UNWIND [1, 2, 3, 4] AS value CALL (value) { RETURN value AS result } \
                 IN 2 CONCURRENT TRANSACTIONS OF 1 ROW DISJOINT BY NONE",
                Params::new(),
            )
            .unwrap();
        assert_eq!(concurrent_rows.rows.len(), 4);

        let concurrent_status = graph
            .query(
                "CYPHER 25 UNWIND [1, 2, 3] AS value CALL (value) { RETURN value AS result } \
                 IN 2 CONCURRENT TRANSACTIONS OF 1 ROW DISJOINT BY NONE \
                 REPORT STATUS AS status",
                Params::new(),
            )
            .unwrap();
        assert_eq!(concurrent_status.columns, ["result", "status"]);
        assert_eq!(concurrent_status.rows.len(), 3);
        assert!(concurrent_status
            .rows
            .iter()
            .all(|row| row.values.len() == concurrent_status.columns.len()));
        assert!(matches!(concurrent_status.rows[0].values[1], Value::Map(_)));

        let status = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS value } \
                 IN TRANSACTIONS OF 1 ROW ON ERROR CONTINUE REPORT STATUS AS status",
                Params::new(),
            )
            .unwrap();
        assert_eq!(status.columns, ["value", "status"]);
        assert!(matches!(status.rows[0].values[1], Value::Map(_)));
    }

    #[test]
    fn transaction_batches_keep_outer_rows_and_publish_only_successful_writes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let grouped = graph
            .query(
                "CYPHER 25 UNWIND [1, 2, 3] AS n \
                 CALL (n) { RETURN sum(n) AS total } IN TRANSACTIONS OF 2 ROWS \
                 RETURN n, total ORDER BY n",
                Params::new(),
            )
            .unwrap();
        assert_eq!(grouped.columns, ["n", "total"]);
        assert_eq!(
            grouped
                .rows
                .into_iter()
                .map(|row| row.values)
                .collect::<Vec<_>>(),
            (1..=3)
                .map(|n| vec![Value::Integer(n), Value::Integer(n)])
                .collect::<Vec<_>>(),
        );

        let write = "CYPHER 25 UNWIND [1, 2, 3, 0, 4] AS n \
                     CALL (n) { CREATE (m:BatchWrite {value: 12 / n}) RETURN m.value AS value } \
                     IN TRANSACTIONS OF 2 ROWS ON ERROR BREAK REPORT STATUS AS status \
                     RETURN n, value, status";
        let result = graph.query(write, Params::new()).unwrap();
        assert_eq!(result.columns, ["n", "value", "status"]);
        assert_eq!(result.rows.len(), 5);
        for (index, (value, started, committed)) in [
            (Value::Float(12.0), true, true),
            (Value::Float(6.0), true, true),
            (Value::Null, true, false),
            (Value::Null, true, false),
            (Value::Null, false, false),
        ]
        .into_iter()
        .enumerate()
        {
            assert_eq!(result.rows[index].values[1], value);
            let Value::Map(status) = &result.rows[index].values[2] else {
                panic!("expected batch status");
            };
            assert_eq!(status["started"], Value::Boolean(started));
            assert_eq!(status["committed"], Value::Boolean(committed));
        }

        let mut transaction = graph.transaction().unwrap();
        let error = transaction.query(write, Params::new()).unwrap_err();
        assert!(error.to_string().contains("implicit"));
        transaction.rollback().unwrap();
        let stored = graph
            .query(
                "MATCH (n:BatchWrite) RETURN n.value AS value ORDER BY value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            stored
                .rows
                .into_iter()
                .map(|row| row.values)
                .collect::<Vec<_>>(),
            [vec![Value::Float(6.0)], vec![Value::Float(12.0)]],
        );
    }

    #[test]
    fn concurrent_transaction_subquery_writes_commit_disjoint_batches() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query(
                "CYPHER 25 UNWIND [1, 2, 3] AS n \
                 CALL (n) { CREATE (:ConcurrentWrite {id: n}) RETURN n AS value } \
                 IN 2 CONCURRENT TRANSACTIONS OF 1 ROW DISJOINT BY (n) \
                 REPORT STATUS AS status RETURN value, status ORDER BY value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 3);
        assert!(result
            .rows
            .iter()
            .all(|row| matches!(row.values[1], Value::Map(_))));
        let count = graph
            .query(
                "MATCH (n:ConcurrentWrite) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(count.rows[0].values, [Value::Integer(3)]);
    }

    #[test]
    fn subquery_outputs_and_transaction_options_are_validated() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        for query in [
            "CYPHER 25 CALL () { RETURN 1 AS value, 2 AS value } RETURN value",
            "CYPHER 25 OPTIONAL CALL () { RETURN 1 AS value, 2 AS value } RETURN value",
            "CYPHER 25 CALL () { RETURN 1 AS value, 2 AS value } IN TRANSACTIONS OF 1 ROW",
        ] {
            let error = graph
                .query(query, Params::new())
                .expect_err("duplicate subquery output must be rejected");
            assert!(
                error.to_string().contains("duplicate output column"),
                "{query}: {error}"
            );
        }

        let unnamed = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 } IN TRANSACTIONS OF 1 ROW",
                Params::new(),
            )
            .expect_err("transaction outputs must be named");
        assert!(unnamed.to_string().contains("must use AS"), "{unnamed}");

        let non_concurrent_disjoint = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS value } IN TRANSACTIONS \
                 DISJOINT BY NONE",
                Params::new(),
            )
            .expect_err("DISJOINT BY requires concurrent transactions");
        assert!(non_concurrent_disjoint
            .to_string()
            .contains("CONCURRENT TRANSACTIONS"));

        let unbound_disjoint = graph
            .query(
                "CYPHER 25 CALL () { MATCH (local) RETURN local AS value } \
                 IN CONCURRENT TRANSACTIONS DISJOINT BY (local.id)",
                Params::new(),
            )
            .expect_err("disjoint keys must reference outer bindings");
        assert!(unbound_disjoint.to_string().contains("local"));

        let zero_batch = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS value } IN TRANSACTIONS OF 0 ROWS",
                Params::new(),
            )
            .expect_err("zero batch size must be rejected");
        assert!(zero_batch.to_string().contains("batch size"));

        let zero_concurrency = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS value } \
                 IN 0 CONCURRENT TRANSACTIONS",
                Params::new(),
            )
            .expect_err("zero concurrency must be rejected");
        assert!(zero_concurrency.to_string().contains("concurrency"));

        let status_conflict = graph
            .query(
                "CYPHER 25 WITH 1 AS status \
                 CALL () { RETURN 2 AS value } \
                 IN CONCURRENT TRANSACTIONS ON ERROR CONTINUE \
                 REPORT STATUS AS status",
                Params::new(),
            )
            .expect_err("status column cannot overwrite an outer binding");
        assert!(status_conflict.to_string().contains("status"));

        let output_status_conflict = graph
            .query(
                "CYPHER 25 CALL () { RETURN 1 AS result } \
                 IN CONCURRENT TRANSACTIONS ON ERROR CONTINUE \
                 REPORT STATUS AS result",
                Params::new(),
            )
            .expect_err("status column cannot overwrite a subquery output");
        assert!(output_status_conflict.to_string().contains("result"));

        let valid_disjoint = graph
            .query(
                "CYPHER 25 UNWIND [1, 2] AS n \
                 CALL (n) { RETURN n AS value } \
                 IN CONCURRENT TRANSACTIONS OF 1 ROW DISJOINT BY (n) \
                 ON ERROR CONTINUE",
                Params::new(),
            )
            .unwrap();
        assert_eq!(valid_disjoint.rows.len(), 2);

        for call in [
            "CALL (a) { RETURN a AS output }",
            "CALL { WITH a RETURN a AS output }",
        ] {
            let query = format!(
                "CYPHER 25 WITH 1 AS a, 2 AS b {call} \
                 IN CONCURRENT TRANSACTIONS DISJOINT BY (b)"
            );
            let error = graph.query(&query, Params::new()).unwrap_err();
            assert!(error.to_string().contains("`b`"), "{error}");
        }

        let all_imports = graph
            .query(
                "CYPHER 25 WITH 1 AS a, 2 AS b CALL (*) { RETURN a AS output } \
                 IN CONCURRENT TRANSACTIONS DISJOINT BY (a + b)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(all_imports.rows[0].values, [Value::Integer(1)]);

        let isolated = graph
            .query(
                "CYPHER 25 WITH 1 AS a CALL () { RETURN a AS output } IN TRANSACTIONS",
                Params::new(),
            )
            .unwrap_err();
        assert!(isolated.to_string().contains("`a`"), "{isolated}");
    }

    #[test]
    fn transaction_disjoint_waves_track_each_expression_key() {
        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: usize::MAX,
        };
        let batch = |left, right| {
            vec![Row::from([
                ("left".to_owned(), Binding::Value(left)),
                ("right".to_owned(), Binding::Value(right)),
            ])]
        };
        let batches = vec![
            batch(Value::Integer(1), Value::Integer(2)),
            batch(Value::Integer(3), Value::Float(1.0)),
            batch(Value::Integer(4), Value::Integer(3)),
            batch(Value::Integer(5), Value::Integer(6)),
        ];
        let policy = TransactionDisjoint::Expressions(
            ["left", "right"]
                .map(|name| Expression::Operand(Operand::Variable(name.to_owned())))
                .to_vec(),
        );
        let waves = transaction_batch_waves(
            &batches,
            3,
            Some(&policy),
            &Some(vec!["left".to_owned(), "right".to_owned()]),
            &storage,
            &Params::new(),
        )
        .unwrap();
        assert_eq!(
            waves,
            [
                vec![batches[0].clone(), batches[3].clone()],
                vec![batches[1].clone()],
                vec![batches[2].clone()],
            ],
        );
    }

    #[test]
    fn transaction_disjoint_auto_uses_imported_variables() {
        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: usize::MAX,
        };
        let batches = vec![
            vec![Row::from([(
                "key".to_owned(),
                Binding::Value(Value::Integer(1)),
            )])],
            vec![Row::from([(
                "key".to_owned(),
                Binding::Value(Value::Integer(1)),
            )])],
            vec![Row::from([(
                "key".to_owned(),
                Binding::Value(Value::Integer(2)),
            )])],
        ];
        let waves = transaction_batch_waves(
            &batches,
            3,
            Some(&TransactionDisjoint::Auto),
            &Some(vec!["key".to_owned()]),
            &storage,
            &Params::new(),
        )
        .unwrap();
        assert_eq!(waves.len(), 2);
        assert_eq!(waves[0], vec![batches[0].clone(), batches[2].clone()]);
        assert_eq!(waves[1], vec![batches[1].clone()]);
    }

    #[test]
    fn schema_commands_dispatch_and_admin_commands_execute() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Movie {name: 'Alien', year: 1979})", Params::new())
            .expect("seed schema tokens");
        let schema = graph
            .query(
                "CYPHER 25 CREATE INDEX movie_name FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .expect("schema backend writes a range index");
        assert!(schema.columns.is_empty());
        drop(graph);
        let mut graph = Graph::open_neo4j_writable(&database).expect("reopen schema store");
        let indexes = graph
            .query("CYPHER 25 SHOW INDEXES", Params::new())
            .expect("schema metadata after index creation");
        assert!(indexes.rows.iter().any(|row| {
            row.values
                .iter()
                .any(|value| value == &Value::String("movie_name".to_owned()))
        }));
        graph
            .query(
                "CYPHER 25 CREATE INDEX movie_name IF NOT EXISTS FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .expect("IF NOT EXISTS keeps an existing index");
        assert!(graph
            .query(
                "CYPHER 25 CREATE INDEX movie_name FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .is_err());
        assert!(graph
            .query(
                "CYPHER 25 CREATE INDEX movie_name_alias FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .is_err());
        graph
            .query(
                "CYPHER 25 CREATE INDEX movie_name_alias IF NOT EXISTS FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .expect("IF NOT EXISTS accepts an existing schema under another name");
        graph
            .query(
                "CYPHER 25 CREATE INDEX movie_year FOR (m:Movie) ON (m.year)",
                Params::new(),
            )
            .expect("multiple range indexes share the schema store");
        drop(graph);
        let mut graph = Graph::open_neo4j_writable(&database).expect("reopen multiple indexes");
        let indexes = graph
            .query("CYPHER 25 SHOW INDEXES", Params::new())
            .expect("read multiple indexes");
        assert!(indexes.rows.len() >= 2);
        let projected = graph
            .query(
                "CYPHER 25 SHOW RANGE INDEXES YIELD name AS idx, entityType \
                 ORDER BY name DESC SKIP 1 LIMIT 1 WHERE idx = 'movie_name' \
                 RETURN idx AS indexName, entityType ORDER BY indexName",
                Params::new(),
            )
            .unwrap();
        assert_eq!(projected.columns, ["indexName", "entityType"]);
        assert_eq!(projected.rows.len(), 1);
        assert_eq!(
            projected.rows[0].values,
            [
                Value::String("movie_name".to_owned()),
                Value::String("NODE".to_owned()),
            ],
        );
        let filtered_after_page = graph
            .query(
                "CYPHER 25 SHOW RANGE INDEXES YIELD name \
                 ORDER BY name LIMIT 1 WHERE name = 'movie_year' RETURN name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(filtered_after_page.columns, ["name"]);
        assert!(filtered_after_page.rows.is_empty());
        let no_text_indexes = graph
            .query("CYPHER 25 SHOW TEXT INDEXES YIELD id", Params::new())
            .unwrap();
        assert_eq!(no_text_indexes.columns, ["id"]);
        assert!(no_text_indexes.rows.is_empty());
        graph
            .query("CYPHER 25 DROP INDEX movie_name", Params::new())
            .expect("drop persisted range index");
        graph
            .query("CYPHER 25 DROP INDEX movie_name IF EXISTS", Params::new())
            .expect("IF EXISTS accepts an absent index");
        assert!(graph
            .query("CYPHER 25 DROP INDEX movie_name", Params::new())
            .is_err());
        drop(graph);
        let mut graph = Graph::open_neo4j_writable(&database).expect("reopen after index drop");
        let indexes = graph
            .query("CYPHER 25 SHOW INDEXES", Params::new())
            .expect("schema metadata after index drop");
        assert!(!indexes.rows.iter().any(|row| {
            row.values
                .iter()
                .any(|value| value == &Value::String("movie_name".to_owned()))
        }));
        let admin = graph
            .query("CYPHER 25 SHOW DATABASES", Params::new())
            .expect("SHOW DATABASES backend");
        assert_eq!(admin.columns[0], "name");
        assert!(admin.columns.contains(&"databaseID".to_owned()));
        assert_eq!(admin.rows.len(), 1);
        let selected_database = graph
            .query(
                "CYPHER 25 SHOW DATABASE $database YIELD name AS database",
                Params::from([("database".to_owned(), Value::String("NEO4J".to_owned()))]),
            )
            .unwrap();
        assert_eq!(selected_database.columns, ["database"]);
        assert_eq!(
            selected_database.rows[0].values,
            [Value::String("neo4j".to_owned())]
        );
        let procedures = graph
            .query("CYPHER 25 SHOW PROCEDURES", Params::new())
            .expect("SHOW PROCEDURES backend");
        assert!(procedures
            .rows
            .iter()
            .any(|row| { row.values.first() == Some(&Value::String("db.ping".to_owned())) }));
        let functions = graph
            .query("CYPHER 25 SHOW FUNCTIONS", Params::new())
            .expect("SHOW FUNCTIONS backend");
        assert!(functions
            .rows
            .iter()
            .any(|row| { row.values.first() == Some(&Value::String("date".to_owned())) }));
        let privileges = graph
            .query("CYPHER 25 SHOW SUPPORTED PRIVILEGES", Params::new())
            .expect("SHOW SUPPORTED PRIVILEGES backend");
        assert!(privileges
            .rows
            .iter()
            .any(|row| { row.values.first() == Some(&Value::String("READ".to_owned())) }));
        let servers = graph
            .query("CYPHER 25 SHOW SERVERS", Params::new())
            .expect("SHOW SERVERS backend");
        assert_eq!(servers.rows.len(), 1);
        assert_eq!(
            servers.rows[0].values[0],
            Value::String("embedded".to_owned())
        );
        let current_user = graph
            .query("CYPHER 25 SHOW CURRENT USER", Params::new())
            .expect("SHOW CURRENT USER backend");
        assert_eq!(
            current_user.rows[0].values[0],
            Value::String("anonymous".to_owned())
        );
        let transactions = graph
            .query("CYPHER 25 SHOW TRANSACTIONS", Params::new())
            .expect("SHOW TRANSACTIONS backend");
        assert!(transactions.rows.is_empty());
        let aliases = graph
            .query("CYPHER 25 SHOW ALIASES", Params::new())
            .expect("SHOW ALIASES backend");
        assert!(aliases.rows.is_empty());
        let users = graph
            .query("CYPHER 25 SHOW USERS", Params::new())
            .expect("SHOW USERS backend");
        assert!(users.rows.is_empty());
        let users_with_auth = graph
            .query("CYPHER 25 SHOW USERS WITH AUTH", Params::new())
            .expect("SHOW USERS WITH AUTH backend");
        assert!(users_with_auth.rows.is_empty());
        let roles = graph
            .query("CYPHER 25 SHOW ROLES", Params::new())
            .expect("SHOW ROLES backend");
        assert!(roles.rows.is_empty());
        let settings = graph
            .query("CYPHER 25 SHOW SETTINGS", Params::new())
            .expect("SHOW SETTINGS backend");
        assert!(settings.rows.is_empty());
        let privileges = graph
            .query("CYPHER 25 SHOW PRIVILEGES", Params::new())
            .expect("SHOW PRIVILEGES backend");
        assert!(privileges.rows.is_empty());
        let result = graph
            .query("MATCH (n) RETURN count(n) AS total", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn schema_index_rollback_leaves_no_persisted_rule() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Movie {name: 'Alien'})", Params::new())
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 CREATE INDEX movie_name FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .unwrap();
        transaction.rollback().unwrap();
        drop(graph);
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let indexes = graph
            .query("CYPHER 25 SHOW INDEXES", Params::new())
            .unwrap();
        assert!(!indexes.rows.iter().any(|row| {
            row.values
                .iter()
                .any(|value| value == &Value::String("movie_name".to_owned()))
        }));
    }

    #[test]
    fn schema_index_metadata_is_visible_before_transaction_commit() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Movie {name: 'Alien'})", Params::new())
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 CREATE INDEX movie_name FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .unwrap();
        let indexes = transaction
            .query("CYPHER 25 SHOW INDEXES", Params::new())
            .unwrap();
        assert!(indexes.rows.iter().any(|row| {
            row.values
                .iter()
                .any(|value| value == &Value::String("movie_name".to_owned()))
        }));
        transaction.rollback().unwrap();
    }

    #[test]
    fn schema_index_drop_metadata_is_visible_before_transaction_commit() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Movie {name: 'Alien'})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 CREATE INDEX movie_name FOR (m:Movie) ON (m.name)",
                Params::new(),
            )
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query("CYPHER 25 DROP INDEX movie_name", Params::new())
            .unwrap();
        let indexes = transaction
            .query("CYPHER 25 SHOW INDEXES", Params::new())
            .unwrap();
        assert!(!indexes.rows.iter().any(|row| {
            row.values
                .iter()
                .any(|value| value == &Value::String("movie_name".to_owned()))
        }));
        transaction.rollback().unwrap();
    }

    #[test]
    fn insert_and_replace_use_their_write_backends() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CYPHER 25 INSERT (:Item {id: 1})", Params::new())
            .expect("INSERT uses the create backend");
        graph
            .query("CYPHER 25 REPLACE (:Item {id: 2})", Params::new())
            .expect("REPLACE uses the dedicated write dispatch");
        let missing = graph
            .query("CYPHER 25 INSERT ($missing)", Params::new())
            .expect_err("invalid insert syntax or validation");
        assert!(!missing.to_string().is_empty());
        let remaining = graph
            .query("MATCH (n:Item) RETURN count(n) AS total", Params::new())
            .unwrap();
        assert_eq!(remaining.rows[0].values[0], Value::Integer(2));
    }

    #[test]
    fn insert_relationship_uses_create_relationship_backend() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Left {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:Right {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:Left {id: 1}), (b:Right {id: 2}) INSERT (a)-[:LINKS]->(b)",
                Params::new(),
            )
            .expect("relationship INSERT uses create backend");
        let wildcard = graph
            .query(
                "MATCH (a:Left {id: 1}), (b:Right {id: 2}) INSERT (a)-[link:OTHER_LINKS]->(b) RETURN *",
                Params::new(),
            )
            .unwrap();
        assert_eq!(wildcard.columns, ["link"]);
        assert_eq!(wildcard.rows.len(), 1);
        let result = graph
            .query(
                "MATCH (a:Left {id: 1})-[r:LINKS]->(b:Right {id: 2}) RETURN r",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
    }

    #[test]
    fn replace_relationship_uses_the_dedicated_write_dispatch() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:Left {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:Right {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (a:Left {id: 1}), (b:Right {id: 2}) REPLACE (a)-[:LINKS]->(b)",
                Params::new(),
            )
            .expect("relationship REPLACE uses the dedicated write dispatch");
        let result = graph
            .query(
                "MATCH (:Left {id: 1})-[r:LINKS]->(:Right {id: 2}) RETURN count(r) AS total",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn matched_replace_replaces_node_properties_and_labels() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ReplaceOld {id: 1, stale: true})", Params::new())
            .unwrap();
        graph
            .query(
                "CYPHER 25 MATCH (n:ReplaceOld {id: 1}) \
                 REPLACE (n:ReplaceNew {id: 1, fresh: true}) RETURN n",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (n:ReplaceNew) RETURN labels(n) AS labels, n.fresh AS fresh, n.stale AS stale",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values[1], Value::Boolean(true));
        assert_eq!(result.rows[0].values[2], Value::Null);
        assert!(graph
            .query("MATCH (n:ReplaceOld) RETURN n", Params::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn matched_node_replace_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ReplaceRollbackOld {id: 1})", Params::new())
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 MATCH (n:ReplaceRollbackOld {id: 1}) \
                 REPLACE (n:ReplaceRollbackNew {id: 1})",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH (n:ReplaceRollbackOld) RETURN count(n) AS count",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn matched_replace_replaces_relationship_type_and_properties() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ReplaceLeft {id: 1})", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ReplaceRight {id: 2})", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:ReplaceLeft), (b:ReplaceRight) CREATE (a)-[:OLD {stale: true}]->(b)",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "MATCH (a:ReplaceLeft)-[old:OLD {stale: true}]->(b:ReplaceRight) \
                 REPLACE (a)-[new:OLD {fresh: true}]->(b) RETURN new",
                Params::new(),
            )
            .unwrap();
        let result = graph
            .query(
                "MATCH (:ReplaceLeft)-[r:OLD]->(:ReplaceRight) \
                 RETURN type(r) AS kind, r.fresh AS fresh, r.stale AS stale",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values[0], Value::String("OLD".to_owned()));
        assert_eq!(result.rows[0].values[1], Value::Boolean(true));
        assert_eq!(result.rows[0].values[2], Value::Null);
    }

    #[test]
    fn matched_relationship_replace_rejects_type_changes_before_mutation() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ReplaceTypeLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ReplaceTypeRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:ReplaceTypeLeft), (b:ReplaceTypeRight) CREATE (a)-[:OLD_TYPE {value: 1}]->(b)",
                Params::new(),
            )
            .unwrap();
        let error = graph
            .query(
                "CYPHER 25 MATCH (a:ReplaceTypeLeft)-[r:OLD_TYPE]->(b:ReplaceTypeRight) \
                 REPLACE (a)-[r:NEW_TYPE {value: 2}]->(b)",
                Params::new(),
            )
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("cannot change relationship type"));
        let result = graph
            .query(
                "MATCH ()-[r:OLD_TYPE]->() RETURN r.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn matched_relationship_replace_rolls_back_with_the_transaction() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:ReplaceRelRollbackLeft)", Params::new())
            .unwrap();
        graph
            .query("CREATE (:ReplaceRelRollbackRight)", Params::new())
            .unwrap();
        graph
            .query(
                "MATCH (a:ReplaceRelRollbackLeft), (b:ReplaceRelRollbackRight) \
                 CREATE (a)-[:ROLLBACK_REPLACE {value: 1}]->(b)",
                Params::new(),
            )
            .unwrap();
        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "CYPHER 25 MATCH (a:ReplaceRelRollbackLeft)-[r:ROLLBACK_REPLACE]->(b:ReplaceRelRollbackRight) \
                 REPLACE (a)-[r:ROLLBACK_REPLACE {value: 2}]->(b)",
                Params::new(),
            )
            .unwrap();
        assert!(transaction
            .query("CYPHER 25 RETURN missing_function()", Params::new())
            .is_err());
        transaction.rollback().unwrap();
        let result = graph
            .query(
                "MATCH ()-[r:ROLLBACK_REPLACE]->() RETURN r.value AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows[0].values[0], Value::Integer(1));
    }

    #[test]
    fn insert_supports_return_projection() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph
            .query("CYPHER 25 INSERT (n:Item {id: 1}) RETURN n", Params::new())
            .unwrap();
        assert_eq!(result.columns, ["n"]);
        assert_eq!(result.rows.len(), 1);
        let wildcard = graph
            .query("CYPHER 25 INSERT (m:Movie {id: 2}) RETURN *", Params::new())
            .unwrap();
        assert_eq!(wildcard.columns, ["m"]);
        assert_eq!(wildcard.rows.len(), 1);
    }

    #[test]
    fn database_info_keeps_store_identity_when_the_directory_is_copied() {
        fn copy_directory(source: &Path, target: &Path) {
            std::fs::create_dir_all(target).unwrap();
            for entry in std::fs::read_dir(source).unwrap() {
                let entry = entry.unwrap();
                let source_path = entry.path();
                let target_path = target.join(entry.file_name());
                if entry.file_type().unwrap().is_dir() {
                    copy_directory(&source_path, &target_path);
                } else {
                    std::fs::copy(source_path, target_path).unwrap();
                }
            }
        }

        let home = tempfile::tempdir().unwrap();
        let source = home.path().join("data/databases/original");
        Neo4jStorage::initialize_if_empty(&source).unwrap();
        let source_info = {
            let mut graph = Graph::open_neo4j(&source).unwrap();
            graph
                .query("CALL db.info()", Params::new())
                .unwrap()
                .rows
                .remove(0)
        };

        let copied = home.path().join("data/databases/copied");
        copy_directory(&source, &copied);
        let copied_info = {
            let mut graph = Graph::open_neo4j(&copied).unwrap();
            graph
                .query("CALL db.info()", Params::new())
                .unwrap()
                .rows
                .remove(0)
        };

        assert_eq!(source_info.values[0], copied_info.values[0]);
        assert_eq!(source_info.values[2], copied_info.values[2]);
        assert_eq!(source_info.values[1], Value::String("original".to_owned()));
        assert_eq!(copied_info.values[1], Value::String("copied".to_owned()));
    }

    #[test]
    fn token_creation_procedures_follow_transaction_and_reader_semantics() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let result = graph
            .query("CALL db.createLabel('Reserved')", Params::new())
            .unwrap();
        assert!(result.columns.is_empty());
        assert!(result.rows.is_empty());
        let projected = graph
            .query(
                "CALL db.createLabel('Projected') RETURN 1 AS value",
                Params::new(),
            )
            .unwrap();
        assert_eq!(projected.columns, ["value"]);
        assert_eq!(projected.rows[0].values, [Value::Integer(1)]);
        graph
            .query("CALL db.createLabel('Reserved')", Params::new())
            .unwrap();
        graph
            .query(
                "CALL db.createRelationshipType('RESERVED_FOR')",
                Params::new(),
            )
            .unwrap();
        graph
            .query(
                "CALL db.createProperty($name)",
                Params::from([("name".to_owned(), Value::String("reservedKey".to_owned()))]),
            )
            .unwrap();

        assert!(graph
            .query("CALL db.labels()", Params::new())
            .unwrap()
            .rows
            .is_empty());
        assert!(graph
            .query("CALL db.relationshipTypes()", Params::new())
            .unwrap()
            .rows
            .is_empty());
        assert_eq!(
            graph
                .query("CALL db.propertyKeys()", Params::new())
                .unwrap()
                .rows[0]
                .values,
            [Value::String("reservedKey".to_owned())]
        );

        let mut transaction = graph.transaction().unwrap();
        let before_tokens = transaction.savepoint().unwrap();
        transaction
            .query("CALL db.createProperty('rolledBackKey')", Params::new())
            .unwrap();
        assert_eq!(
            transaction
                .query("CALL db.propertyKeys()", Params::new())
                .unwrap()
                .rows
                .len(),
            2
        );
        transaction.rollback_to(before_tokens).unwrap();
        assert_eq!(
            transaction
                .query("CALL db.propertyKeys()", Params::new())
                .unwrap()
                .rows
                .len(),
            1
        );
        transaction.commit().unwrap();
        drop(graph);

        let mut reopened = Graph::open_neo4j(&database).unwrap();
        assert_eq!(
            reopened
                .query("CALL db.propertyKeys()", Params::new())
                .unwrap()
                .rows
                .len(),
            1
        );
        assert!(matches!(
            reopened.query("CALL db.createProperty('denied')", Params::new()),
            Err(Error::UnsupportedWriteQuery(_))
                | Err(Error::Transaction(TransactionErrorKind::NotActive))
        ));
    }

    #[test]
    fn write_procedures_execute_once_per_input_row() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let batch = graph
            .query(
                "UNWIND ['batchOne', 'batchTwo'] AS name \
                 CALL db.createProperty(name) RETURN name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(batch.columns, ["name"]);
        assert_eq!(
            batch
                .rows
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::String("batchOne".to_owned()),
                Value::String("batchTwo".to_owned()),
            ]
        );

        graph
            .query("CREATE (:TokenSource {name: 'fromMatch'})", Params::new())
            .unwrap();
        let matched = graph
            .query(
                "MATCH (source:TokenSource) CALL db.createProperty(source.name) \
                 RETURN source.name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(
            matched.rows[0].values,
            [Value::String("fromMatch".to_owned())]
        );
        let empty = graph
            .query(
                "UNWIND [] AS name CALL db.createProperty('emptyInput') RETURN name",
                Params::new(),
            )
            .unwrap();
        assert!(empty.rows.is_empty());

        let property_keys = graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap()
            .rows
            .into_iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>();
        for expected in ["batchOne", "batchTwo", "name", "fromMatch"] {
            assert!(property_keys.contains(&Value::String(expected.to_owned())));
        }
        assert!(!property_keys.contains(&Value::String("emptyInput".to_owned())));

        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "UNWIND ['rollbackOne', 'rollbackTwo'] AS name \
                 CALL db.createProperty(name) RETURN name",
                Params::new(),
            )
            .unwrap();
        transaction.rollback().unwrap();

        let property_keys = graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap()
            .rows
            .into_iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>();
        assert!(!property_keys.contains(&Value::String("rollbackOne".to_owned())));
        assert!(!property_keys.contains(&Value::String("rollbackTwo".to_owned())));
    }

    #[test]
    fn write_procedure_uses_csv_rows_for_arguments_and_projection() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let query = format!("CYPHER 25 LOAD CSV WITH HEADERS FROM 'http://{address}/keys.csv' AS row WITH row.name AS k CALL db.createProperty(k) RETURN k");
        let worker = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            drop(listener);
            let mut request = [0_u8; 1024];
            let _ = stream.read(&mut request).unwrap();
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/csv\r\nConnection: close\r\n\r\nname\nCsvFirst\nCsvSecond\n").unwrap();
        });
        let result = graph.query(&query, Params::new()).unwrap();
        worker.join().unwrap();
        assert_eq!(result.rows.len(), 2);
        let keys = graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap();
        assert_eq!(keys.rows, result.rows);
    }

    #[test]
    fn next_write_procedure_finish_respects_filtered_and_empty_inputs() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CYPHER 25 UNWIND [] AS k RETURN k NEXT CALL db.createProperty('NoInput') FINISH",
            "CYPHER 25 UNWIND ['KeepKey','DropKey'] AS k RETURN k NEXT WITH k WHERE k = 'KeepKey' CALL db.createProperty(k) FINISH",
        ] {
            let result = graph.query(query, Params::new()).unwrap();
            assert!(result.rows.is_empty());
            assert!(result.columns.is_empty());
        }
        let keys = graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap();
        assert_eq!(keys.rows.len(), 1);
        assert_eq!(keys.rows[0].values, [Value::String("KeepKey".to_owned())]);
    }

    #[test]
    fn next_write_procedures_receive_union_inputs_and_rollback() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let mut tx = graph.transaction().unwrap();
        let result = tx.query("CYPHER 25 RETURN 'FirstNext' AS k UNION ALL RETURN 'SecondNext' AS k NEXT CALL db.createProperty(k) RETURN k", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 2);
        let keys = tx.query("CALL db.propertyKeys()", Params::new()).unwrap();
        assert_eq!(keys.rows.len(), 2);
        tx.rollback().unwrap();
        assert!(graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn read_only_transactions_check_nested_write_procedures() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CYPHER 25 RETURN 'NestedToken' AS k NEXT CALL db.createProperty(k) RETURN k",
            "CYPHER 25 WHEN false THEN { CALL db.createProperty('NestedToken') FINISH }",
        ] {
            let mut tx = graph
                .transaction_with_options(TransactionOptions {
                    read_only: true,
                    ..TransactionOptions::default()
                })
                .unwrap();
            assert!(
                matches!(tx.query(query, Params::new()), Err(Error::AccessMode)),
                "{query}"
            );
            tx.rollback().unwrap();
        }
    }

    #[test]
    fn read_only_transaction_options_reject_writes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        {
            let mut transaction = graph
                .transaction_with_options(TransactionOptions {
                    read_only: true,
                    ..TransactionOptions::default()
                })
                .unwrap();
            assert_eq!(
                transaction.query("RETURN 1", Params::new()).unwrap().rows[0].values,
                [Value::Integer(1)]
            );
            assert!(matches!(
                transaction.query("CREATE (:ReadOnlyDenied)", Params::new()),
                Err(Error::AccessMode)
            ));
        }

        let result = graph
            .query("MATCH (n:ReadOnlyDenied) RETURN n", Params::new())
            .unwrap();
        assert!(result.rows.is_empty());
    }

    #[test]
    fn write_procedures_span_three_stages_with_filtered_inputs() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 UNWIND ['One','Two'] AS k CALL db.createProperty(k) WITH k WHERE k = 'Two' CALL db.createProperty(k + 'B') WITH k AS name CALL db.createProperty(name + 'C') RETURN name", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::String("Two".into())]);
        let keys = graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap();
        assert_eq!(keys.rows.len(), 4);
    }

    #[test]
    fn write_procedure_tokens_visible_to_following_read() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 CALL db.createProperty('visibleKey') CALL db.propertyKeys() YIELD propertyKey RETURN propertyKey", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::String("visibleKey".into())]);
    }

    #[test]
    fn conditional_foreach_detaches_only_selected_nodes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:LoopDelete {flag:true})", Params::new())
            .unwrap();
        graph.query("CREATE (:Survivor)", Params::new()).unwrap();
        graph
            .query(
                "MATCH (a:LoopDelete),(b:Survivor) CREATE (a)-[:EDGE]->(b)",
                Params::new(),
            )
            .unwrap();
        graph.query("CYPHER 25 MATCH (n) RETURN n NEXT WHEN true THEN FOREACH (x IN CASE WHEN n.flag = true THEN [1] ELSE [] END | DETACH DELETE n) FINISH",Params::new()).unwrap();
        let result = graph
            .query("MATCH (n) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn conditional_foreach_merges_by_iteration_key() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        graph.query("CYPHER 25 WHEN true THEN FOREACH (k IN [1,2,1] | MERGE (n:LoopKey {id:k}) ON CREATE SET n.v = 0 ON MATCH SET n.v = k) FINISH", Params::new()).unwrap();
        let result = graph
            .query("MATCH (n:LoopKey) RETURN count(n),sum(n.v)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(1)]
        );
    }

    #[test]
    fn conditional_foreach_nested_iterations_use_both_values() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        graph.query("CYPHER 25 WHEN true THEN FOREACH (x IN [1,2] | FOREACH (y IN [3,4] | CREATE (:LoopPair {v:x + y}))) FINISH", Params::new()).unwrap();
        let result = graph
            .query("MATCH (n:LoopPair) RETURN count(n),sum(n.v)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(4), Value::Integer(20)]
        );
    }

    #[test]
    fn conditional_merge_null_property_rolls_back_loop() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let err = graph
            .query(
                "CYPHER 25 WHEN true THEN FOREACH (x IN [1,null] | MERGE (:NullKey {id:x})) FINISH",
                Params::new(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("cannot be null"), "{err}");
        let result = graph
            .query("MATCH (n:NullKey) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn conditional_foreach_iterates_node_entities() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        graph.query("CYPHER 25 MATCH (n:RowTarget) RETURN n NEXT WHEN true THEN FOREACH (x IN [n] | SET x.v = 9) FINISH", Params::new()).unwrap();
        let result = graph
            .query("MATCH (n:RowTarget) RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(9)]);
    }

    #[test]
    fn conditional_foreach_shadow_preserves_outer_binding() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in ["CREATE (:RowTarget {v: 1})", "CREATE (:RowSource {id: 3})"] {
            graph.query(query, Params::new()).unwrap();
        }
        graph.query("CYPHER 25 MATCH (n:RowTarget) RETURN n,8 AS k NEXT WHEN true THEN FOREACH (k IN [2,4] | SET n.v = k) RETURN k AS original", Params::new()).unwrap();
        let result = graph
            .query("MATCH (n:RowTarget) RETURN n.v", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(4)]);
    }

    #[test]
    fn conditional_delete_path_and_explicit_edge() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:RowTarget)",
            "CREATE (:RowSource)",
            "MATCH (n:RowTarget),(m:RowSource) CREATE (n)-[:ERASE]->(m)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        graph.query("CYPHER 25 MATCH p = (a:RowTarget)-[r:ERASE]->(b) RETURN p,r NEXT WHEN true THEN DELETE p,r FINISH", Params::new()).unwrap();
        let result = graph
            .query("MATCH (n) RETURN count(n)", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn conditional_merge_rejects_out_of_scope_action_target() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let error = graph
            .query(
                "CYPHER 25 WHEN false THEN MERGE (:NoActionTarget) ON MATCH SET x.v = 1 FINISH",
                Params::new(),
            )
            .unwrap_err();
        assert!(error.to_string().contains("x"), "{error}");
    }

    #[test]
    fn conditional_sequence_binds_nodes_and_edges() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN { CREATE (a:SeqLeft {id:1}) CREATE (b:SeqRight) CREATE (a)-[r:SEQ_EDGE]->(b) SET r.v = a.id + 2 RETURN r.v AS value }", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(3)]);
    }

    #[test]
    fn conditional_create_multiple_patterns_bind_in_order() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN CREATE (a:FirstPattern {id:3}), (b:SecondPattern), (a)-[r:ACROSS_PATTERNS]->(b) RETURN a.id AS id, type(r) AS kind", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(3), Value::String("ACROSS_PATTERNS".into())]
        );
    }

    #[test]
    fn conditional_create_binds_fresh_endpoints() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN CREATE (a:FreshStart {v:3})-[r:FRESH]->(b:FreshEnd {v:4}) RETURN a.v AS x,b.v AS y", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(3), Value::Integer(4)]
        );
    }

    #[test]
    fn conditional_insert_anonymous_middle_node() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN INSERT (:AnLeft)-[r:STEP_ONE]->(:AnMiddle)<-[s:STEP_TWO]-(:AnRight) RETURN type(r) AS first,type(s) AS second", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [
                Value::String("STEP_ONE".into()),
                Value::String("STEP_TWO".into())
            ]
        );
    }

    #[test]
    fn conditional_create_exports_named_path() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN CREATE p = (:NamedLeft)<-[:NAMED_LEFT]-(:NamedMiddle)-[:NAMED_RIGHT]->(:NamedRight) RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn conditional_zero_hop_created_path() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN CREATE p = (a:ZeroHop {id:7}) RETURN length(p) AS hops,a.id AS id", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(0), Value::Integer(7)]
        );
    }

    #[test]
    fn conditional_merge_updates_imported_node_for_both_outcomes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:MergeCounter {v:0})", Params::new())
            .unwrap();
        let query = "CYPHER 25 MATCH (a:MergeCounter) RETURN a NEXT WHEN true THEN MERGE (:OuterMergeKey) ON CREATE SET a.v = 3 ON MATCH SET a.v = a.v + 1 RETURN a.v AS v";
        for expected in [3, 4] {
            let result = graph.query(query, Params::new()).unwrap();
            assert_eq!(result.rows[0].values, [Value::Integer(expected)]);
        }
    }

    #[test]
    fn conditional_create_omits_null_keys() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let result = graph.query("CYPHER 25 WHEN true THEN CREATE (a:DropNull {v:1, stale:null})-[r:DROP_NULL {v:2, stale:null}]->(:AfterNull) RETURN a,r",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        let [Value::Node(node), Value::Relationship(edge)] = result.rows[0].values.as_slice()
        else {
            panic!("expected node and relationship")
        };
        assert_eq!(node.properties.len(), 1);
        assert_eq!(edge.properties.len(), 1);
        assert_eq!(node.properties.get("v"), Some(&Value::Integer(1)));
        assert_eq!(edge.properties.get("v"), Some(&Value::Integer(2)));
    }

    #[test]
    fn conditional_sequence_rolls_back_all_writes_on_late_error() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        graph
            .query("CREATE (:SequenceAnchor {value:1})", Params::new())
            .unwrap();
        let err = graph.query("CYPHER 25 MATCH (a:SequenceAnchor) RETURN a NEXT WHEN true THEN { SET a.value = 8 CREATE (:SequenceNew) FOREACH (k IN [1,null] | MERGE (:SequenceKey {id:k})) FINISH }",Params::new()).unwrap_err();
        assert!(err.to_string().contains("cannot be null"), "{err}");
        let result = graph
            .query("MATCH (a) RETURN a.value", Params::new())
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn path25_postfix_bounds() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[rs:STEP]->{1,2}(:PathRight) RETURN length(p) AS n, size(rs) AS edges",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(2)]
        );
    }

    #[test]
    fn path25_incoming_postfix() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let paths = graph
            .query(
                "CYPHER 25 MATCH (:PathRight)-[:STEP]-+(:PathLeft) RETURN count(*)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(paths.rows[0].values, [Value::Integer(1)]);
        let result = graph
            .query(
                "CYPHER 25 MATCH (:PathRight)<-[rs:STEP]-{2}(:PathLeft) RETURN size(rs) AS n",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_anonymous_postfix() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph
            .query(
                "CYPHER 25 MATCH p = (:PathLeft)-->{,2}(:PathRight) RETURN length(p) AS n",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_postfix_property() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        graph
            .query("MATCH ()-[r:STEP]->() SET r.flag = 1", Params::new())
            .unwrap();
        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP {flag:1}]->{2}(:PathRight) RETURN length(p) AS n",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_chained_postfix() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[rs:STEP]->{1}()-[ss:STEP]->{1}(:PathRight) RETURN length(p) AS n,size(rs) AS leftHops,size(ss) AS rightHops",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(1), Value::Integer(1)]
        );
    }

    #[test]
    fn path25_group_filter() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        graph
            .query("MATCH ()-[r:STEP]->() SET r.flag = 1", Params::new())
            .unwrap();
        let result = graph
            .query(
                "CYPHER 25 MATCH ((:PathLeft)-[:STEP {flag:1}]->(:PathRight)){2} RETURN count(*)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn path25_left_boundary() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft) (()-[:STEP]->(:PathRight)){2} RETURN length(p) AS n",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_both_boundaries() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (a:PathLeft) (()-[rs:STEP]->()){1,2} (b:PathRight) RETURN length(p) AS n,size(rs) AS edges",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(2)]
        );
    }

    #[test]
    fn path25_zero_lower() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        for range in ["{0}", "{,}", "{,0}", "{2,1}"] {
            let query = format!("CYPHER 25 MATCH ()-[:STEP]->{range}() RETURN count(*)");
            assert!(graph.query(&query, Params::new()).is_err(), "{query}");
        }
        let result = graph
            .query(
                "CYPHER 25 MATCH (:PathLeft)-[rs:STEP]->{0,1}(:PathLeft) RETURN size(rs) AS hops",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn path25_unwind_relationship_list() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH (:PathLeft)-[rs:STEP*2..2]->(:PathRight) UNWIND rs AS rel WITH type(rel) AS kind RETURN count(kind) AS n",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_nested_type() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH (:PathLeft)-[rs:STEP*2..2]->(:PathRight) RETURN type(head(rs)) AS t, count(type(last(rs))) AS n",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::String("STEP".to_owned()), Value::Integer(1)]
        );
    }

    #[test]
    fn path25_nested_endpoints() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH (:PathLeft)-[rs:STEP*2..2]->(:PathRight) WITH startNode(head(rs)) AS a,endNode(last(rs)) AS b RETURN a.id AS src,b.id AS dst",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(1), Value::Integer(3)]
        );
    }

    #[test]
    fn path25_path_expression_composition() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->(:PathRight) RETURN size(nodes(p)) AS n,type(last(relationships(p))) AS t, length(p) + 1 AS vertices",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [
                Value::Integer(3),
                Value::String("STEP".to_owned()),
                Value::Integer(3)
            ]
        );
    }

    #[test]
    fn path25_computed_labels() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->(:PathRight) RETURN head(labels(last(nodes(p)))) AS label",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::String("PathRight".to_owned())]
        );
    }

    #[test]
    fn path25_computed_keys() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->(:PathRight) RETURN head(keys(properties(head(nodes(p))))) AS key,size(keys({x:1,y:2})) AS n",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::String("id".into()), Value::Integer(2)]
        );
    }

    #[test]
    fn path25_computed_ids() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->(:PathRight) RETURN id(head(nodes(p))) AS firstId, size(elementId(last(relationships(p)))) > 0 AS named",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(0), Value::Boolean(true)]
        );
    }

    #[test]
    fn path25_list_graph_scope() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->(:PathRight) RETURN [x IN nodes(p) WHERE x.id > 1 | x.id] AS ids",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::List(vec![Value::Integer(2), Value::Integer(3)])]
        );
    }

    #[test]
    fn path25_computed_property() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->(:PathRight) RETURN head(nodes(p)).id AS first, endNode(last(relationships(p))).id AS finalId, properties(last(nodes(p))).id AS v",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(1), Value::Integer(3), Value::Integer(3)]
        );
    }

    #[test]
    fn path25_optional_path_functions() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }

        let result = graph.query("CYPHER 25 MATCH (a:PathRight) OPTIONAL MATCH p = (a)-[:STEP]->() RETURN length(p) AS n, nodes(p) AS ns, relationships(p) AS rs",Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Null, Value::Null, Value::Null]
        );
    }

    #[test]
    fn path25_named_fixed_anonymous_edges() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP]->()-[:STEP]->(:PathRight) RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_anonymous_nodes_keep_user_alias() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (__littlegraph_match_node_0:PathLeft) MATCH (:PathRight) RETURN __littlegraph_match_node_0.id AS original", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn path25_existing_path_must_match() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*1..1]->() MATCH p = (:PathLeft)-[:STEP*1..2]->() RETURN count(p)", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn path25_edge_list() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph
            .query(
                "CYPHER 25 MATCH (:PathLeft)-[rs:STEP*2..2]->(:PathRight) RETURN size(rs) AS hops",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_optional_path_null() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:PathRight) OPTIONAL MATCH p = (a)-[rs:STEP*1..2]->(b) RETURN p,rs", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Null, Value::Null]);
    }

    #[test]
    fn path25_shortest_exports_edge_list() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:PathLeft),(b:PathRight) MATCH p = shortestPath((a)-[rs:STEP*1..3]->(b)) RETURN length(p) AS hops, size(rs) AS edges", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(2), Value::Integer(2)]
        );
    }

    #[test]
    fn path25_existing_longer_path() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->() MATCH p = (:PathLeft)-[:STEP*1..2]->() RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_fixed_shortest_imports() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:PathLeft),(b:PathMiddle) RETURN a,b,2 AS wanted NEXT MATCH p = shortestPath((a)-[:STEP]->(b {id:wanted})) RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn path25_zero_shortest() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (a:PathLeft) MATCH p = shortestPath((a)-[rs:STEP*0..2]->(a)) RETURN length(p) AS hops,size(rs) AS edges", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(
            result.rows[0].values,
            [Value::Integer(0), Value::Integer(0)]
        );
    }

    #[test]
    fn path25_fixed_binding_conflict() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP]->() MATCH p = (:PathMiddle)-[:STEP]->() RETURN count(p)", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn path25_default_trail_and_repeatable_walk() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph
            .query(
                "CYPHER 25 MATCH (:PathLeft)-[:STEP]->(b)<-[:STEP]-(c) RETURN count(c)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        let walks = graph.query("CYPHER 25 MATCH REPEATABLE ELEMENTS (:PathLeft)-[:STEP]->(b)<-[:STEP]-(c) RETURN count(c)", Params::new()).unwrap();
        assert_eq!(walks.rows[0].values, [Value::Integer(1)]);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn path25_repeatable_walk() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH REPEATABLE ELEMENTS (a:PathLeft)-[rs:STEP*2..2]-(a) RETURN size(rs) AS n", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_named_repeatable_walk() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH REPEATABLE ELEMENTS p = (:PathLeft)-[:STEP*2..2]-(:PathLeft) RETURN length(p) AS n", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_global_shortest() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH p = shortestPath((a)-[:STEP*1..2]->(:PathRight)) RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(1)]);
    }

    #[test]
    fn path25_shortest_respects_prebound_paths() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH p = (:PathLeft)-[:STEP*2..2]->() MATCH p = shortestPath((:PathLeft)-[:STEP*1..2]->()) RETURN count(p)", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn path25_comma_uniqueness() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph
            .query(
                "CYPHER 25 MATCH (a:PathLeft)-[:STEP]->(b), (a)-[:STEP]->(b) RETURN count(b)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn path25_alias_safe_shortest() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH (__littlegraph_shortest_path_node_0:PathRight) MATCH p = shortestPath((:PathLeft)-[:STEP]->()-[:STEP]->(:PathRight)) RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn path25_shortest_self_endpoint() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph
            .query(
                "CYPHER 25 MATCH p = shortestPath((a:PathLeft)-[:STEP*1..3]-(a)) RETURN count(p)",
                Params::new(),
            )
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(0)]);
    }

    #[test]
    fn path25_bounded_variable_reuse() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        for query in [
            "CREATE (:PathLeft {id:1})",
            "CREATE (:PathMiddle {id:2})",
            "CREATE (:PathRight {id:3})",
            "MATCH (a:PathLeft),(b:PathMiddle) CREATE (a)-[:STEP]->(b)",
            "MATCH (a:PathMiddle),(b:PathRight) CREATE (a)-[:STEP]->(b)",
        ] {
            graph.query(query, Params::new()).unwrap();
        }
        let result = graph.query("CYPHER 25 MATCH REPEATABLE ELEMENTS p = (a:PathLeft)-[:STEP*1..1]->()<-[:STEP*1..1]-(a) RETURN length(p) AS hops", Params::new()).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0].values, [Value::Integer(2)]);
    }

    #[test]
    fn write_procedures_execute_after_supported_with_scopes() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let first_scope = graph
            .query(
                "UNWIND ['afterWithOne', 'afterWithTwo'] AS name WITH name \
                 CALL db.createProperty(name) RETURN name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(first_scope.rows.len(), 2);

        let second_scope = graph
            .query(
                "UNWIND ['afterSecondWith'] AS name WITH name WITH name \
                 CALL db.createProperty(name) RETURN name",
                Params::new(),
            )
            .unwrap();
        assert_eq!(second_scope.rows.len(), 1);

        let mut transaction = graph.transaction().unwrap();
        transaction
            .query(
                "UNWIND ['lateRollbackOne', 'lateRollbackTwo'] AS name WITH name \
                 CALL db.createProperty(name) RETURN name",
                Params::new(),
            )
            .unwrap();
        transaction.rollback().unwrap();

        let mixed = graph.query("CALL db.ping() YIELD success WITH success CALL db.createProperty('mixedMode') RETURN success", Params::new()).unwrap();
        assert_eq!(mixed.rows.len(), 1);
        let property_keys = graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap()
            .rows
            .into_iter()
            .map(|row| row.values[0].clone())
            .collect::<Vec<_>>();
        for expected in [
            "afterWithOne",
            "afterWithTwo",
            "afterSecondWith",
            "mixedMode",
        ] {
            assert!(property_keys.contains(&Value::String(expected.to_owned())));
        }
        for absent in ["lateRollbackOne", "lateRollbackTwo"] {
            assert!(!property_keys.contains(&Value::String(absent.to_owned())));
        }
    }

    #[test]
    fn token_creation_procedures_validate_arguments_without_committing_artifacts() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        for query in [
            "CALL db.createProperty()",
            "CALL db.createProperty(null)",
            "CALL db.createProperty(1)",
            "CALL db.createProperty('')",
        ] {
            assert!(graph.query(query, Params::new()).is_err(), "{query}");
        }
        assert!(graph
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn concurrent_token_procedures_use_existing_mvcc_conflict_rules() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut first_graph = Graph::open_neo4j_writable(&database).unwrap();
        let mut second_graph = Graph::open_neo4j_writable(&database).unwrap();

        let mut first = first_graph.transaction().unwrap();
        let mut second = second_graph.transaction().unwrap();
        first
            .query("CALL db.createProperty('firstKey')", Params::new())
            .unwrap();
        second
            .query("CALL db.createProperty('secondKey')", Params::new())
            .unwrap();
        first.commit().unwrap();
        assert!(matches!(
            second.commit(),
            Err(Error::Transaction(TransactionErrorKind::Conflict))
        ));

        let mut third = first_graph.transaction().unwrap();
        let mut fourth = second_graph.transaction().unwrap();
        third
            .query("CALL db.createLabel('ConcurrentLabel')", Params::new())
            .unwrap();
        fourth
            .query("CALL db.createProperty('disjointKey')", Params::new())
            .unwrap();
        third.commit().unwrap();
        fourth.commit().unwrap();

        drop(first_graph);
        drop(second_graph);
        let mut reopened = Graph::open_neo4j(&database).unwrap();
        let keys = reopened
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap();
        assert_eq!(
            keys.rows
                .into_iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            [
                Value::String("firstKey".to_owned()),
                Value::String("disjointKey".to_owned())
            ]
        );
    }

    #[test]
    fn token_procedure_commit_failure_leaves_no_artifacts() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        crate::neo4j_storage::fail_next_commit_after_patch(0);
        assert!(graph
            .query("CALL db.createProperty('notCommitted')", Params::new())
            .is_err());
        drop(graph);

        assert!(!database.join(".littlegraph-write-journal").exists());
        let mut reopened = Graph::open_neo4j(&database).unwrap();
        assert!(reopened
            .query("CALL db.propertyKeys()", Params::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn api_comparison_scans_propagate_cancellation() {
        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: 2,
        };
        let values = (0..QUERY_CONTROL_COMPARISON_BATCH * 3).collect::<Vec<_>>();
        assert!(matches!(
            controlled_position(&storage, &values, |value| *value == usize::MAX),
            Err(Error::Transaction(TransactionErrorKind::Cancelled))
        ));
        assert_eq!(storage.checks.get(), storage.cancel_at);

        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: 2,
        };
        let list = Value::List(
            (0..QUERY_CONTROL_COMPARISON_BATCH * 3)
                .map(|value| Value::Integer(value as i64))
                .collect(),
        );
        assert!(matches!(
            evaluate_write_in_predicate(list, Value::Integer(-1), Some(&storage)),
            Err(Error::Transaction(TransactionErrorKind::Cancelled))
        ));
        assert_eq!(storage.checks.get(), storage.cancel_at);

        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: 1,
        };
        let mut rows = vec![Record {
            values: vec![Value::Integer(1)],
        }];
        assert!(matches!(
            deduplicate_rows(&storage, &mut rows),
            Err(Error::Transaction(TransactionErrorKind::Cancelled))
        ));
        assert_eq!(storage.checks.get(), storage.cancel_at);

        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: 2,
        };
        assert!(matches!(
            evaluate_write_range_value(
                Value::Integer(1),
                Value::Integer(1_000_000),
                None,
                Some(&storage),
            ),
            Err(Error::Transaction(TransactionErrorKind::Cancelled))
        ));
        assert_eq!(storage.checks.get(), storage.cancel_at);

        let storage = CancellingStorage {
            checks: Cell::new(0),
            cancel_at: 1,
        };
        let item = ReturnItem {
            expression: ReturnExpression::Scalar(Expression::Literal(Value::Integer(1))),
            alias: None,
        };
        assert!(matches!(
            project_created_item(&storage, 0, None, &item, &Params::new()),
            Err(Error::Transaction(TransactionErrorKind::Cancelled))
        ));
        assert_eq!(storage.checks.get(), storage.cancel_at);
    }

    #[test]
    fn retry_helper_does_not_retry_cancellation_or_execution_errors() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();
        let token = CancellationToken::new();
        token.cancel();
        let attempts = Cell::new(0);
        let error = graph
            .run_transaction_with_options(
                TransactionOptions {
                    cancellation_token: Some(token),
                    ..TransactionOptions::default()
                },
                3,
                |transaction| {
                    attempts.set(attempts.get() + 1);
                    transaction.query("MATCH (n) RETURN n", Params::new())?;
                    Ok(())
                },
            )
            .unwrap_err();
        assert!(matches!(
            error,
            Error::Transaction(TransactionErrorKind::Cancelled)
        ));
        assert_eq!(attempts.get(), 1);

        let attempts = Cell::new(0);
        let error = graph
            .run_transaction(3, |transaction| {
                attempts.set(attempts.get() + 1);
                transaction.query("THIS IS NOT CYPHER", Params::new())?;
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(error, Error::Parse(_)));
        assert_eq!(attempts.get(), 1);
    }

    #[test]
    fn workspace_limits_accept_exact_boundaries_and_charge_savepoints() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let (base_usage, usage, savepoint_usage) = {
            let mut transaction = graph.transaction().unwrap();
            let base_usage = transaction.graph.backend.workspace_usage().unwrap();
            transaction
                .query("CREATE (:BudgetBoundary {value: 1})", Params::new())
                .unwrap();
            let usage = transaction.graph.backend.workspace_usage().unwrap();
            let savepoint_usage = transaction.savepoint_usage().unwrap();
            transaction.rollback().unwrap();
            (base_usage, usage, savepoint_usage)
        };
        assert!(base_usage.bytes > 0);
        assert_eq!(base_usage.records, 0);
        assert!(usage.bytes > 0);
        assert!(usage.records > 0);

        graph
            .transaction_with_options(TransactionOptions {
                max_workspace_bytes: Some(base_usage.bytes),
                ..TransactionOptions::default()
            })
            .unwrap()
            .commit()
            .unwrap();
        assert!(matches!(
            graph.transaction_with_options(TransactionOptions {
                max_workspace_bytes: Some(base_usage.bytes - 1),
                ..TransactionOptions::default()
            }),
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        ));

        {
            let mut transaction = graph
                .transaction_with_options(TransactionOptions {
                    max_workspace_bytes: Some(usage.bytes),
                    max_records: Some(usage.records),
                    ..TransactionOptions::default()
                })
                .unwrap();
            transaction
                .query("CREATE (:BudgetBoundary {value: 1})", Params::new())
                .unwrap();
            transaction.rollback().unwrap();
        }

        for options in [
            TransactionOptions {
                max_workspace_bytes: Some(usage.bytes - 1),
                ..TransactionOptions::default()
            },
            TransactionOptions {
                max_records: Some(usage.records - 1),
                ..TransactionOptions::default()
            },
        ] {
            let mut transaction = graph.transaction_with_options(options).unwrap();
            assert!(matches!(
                transaction.query("CREATE (:BudgetBoundary {value: 1})", Params::new()),
                Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
            ));
            transaction.rollback().unwrap();
        }

        let savepoint_limit = usage.checked_add(savepoint_usage).unwrap();
        let mut transaction = graph
            .transaction_with_options(TransactionOptions {
                max_workspace_bytes: Some(savepoint_limit.bytes),
                max_records: Some(savepoint_limit.records),
                ..TransactionOptions::default()
            })
            .unwrap();
        transaction
            .query("CREATE (:BudgetBoundary {value: 1})", Params::new())
            .unwrap();
        let _ = transaction.savepoint().unwrap();
        assert!(matches!(
            transaction.savepoint(),
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        ));
        transaction.rollback().unwrap();
    }

    #[test]
    fn retained_savepoints_reduce_per_mutation_workspace_limit() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        let (one_node_usage, savepoint_usage) = {
            let transaction = graph.transaction().unwrap();
            let savepoint_usage = transaction.savepoint_usage().unwrap();
            transaction
                .graph
                .write_storage()
                .unwrap()
                .create_node(Vec::new(), Properties::new())
                .unwrap();
            let one_node_usage = transaction.graph.backend.workspace_usage().unwrap();
            transaction.rollback().unwrap();
            (one_node_usage, savepoint_usage)
        };
        let limit = one_node_usage.checked_add(savepoint_usage).unwrap();

        let mut transaction = graph
            .transaction_with_options(TransactionOptions {
                max_workspace_bytes: Some(limit.bytes),
                ..TransactionOptions::default()
            })
            .unwrap();
        let _ = transaction.savepoint().unwrap();
        transaction
            .graph
            .write_storage()
            .unwrap()
            .create_node(Vec::new(), Properties::new())
            .unwrap();
        assert!(matches!(
            transaction
                .graph
                .write_storage()
                .unwrap()
                .create_node(Vec::new(), Properties::new()),
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        ));
        transaction.rollback().unwrap();
    }

    #[test]
    fn savepoint_rollback_does_not_clear_deadline_or_cancellation() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j_writable(&database).unwrap();

        {
            let mut transaction = graph.transaction().unwrap();
            let savepoint = transaction.savepoint().unwrap();
            transaction.deadline = Some(Instant::now());
            assert!(matches!(
                transaction.query("MATCH (n) RETURN n", Params::new()),
                Err(Error::Transaction(TransactionErrorKind::TimedOut))
            ));
            transaction.rollback_to(savepoint).unwrap();
            assert!(matches!(
                transaction.query("MATCH (n) RETURN n", Params::new()),
                Err(Error::Transaction(TransactionErrorKind::TimedOut))
            ));
            transaction.rollback().unwrap();
        }

        {
            let token = CancellationToken::new();
            let mut transaction = graph
                .transaction_with_options(TransactionOptions {
                    cancellation_token: Some(token.clone()),
                    ..TransactionOptions::default()
                })
                .unwrap();
            let savepoint = transaction.savepoint().unwrap();
            token.cancel();
            assert!(matches!(
                transaction.query("MATCH (n) RETURN n", Params::new()),
                Err(Error::Transaction(TransactionErrorKind::Cancelled))
            ));
            transaction.rollback_to(savepoint).unwrap();
            assert!(matches!(
                transaction.query("MATCH (n) RETURN n", Params::new()),
                Err(Error::Transaction(TransactionErrorKind::Cancelled))
            ));
            transaction.rollback().unwrap();
        }
    }

    #[test]
    fn read_only_savepoints_charge_their_handle_state() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j(&database).unwrap();
        let savepoint_bytes = std::mem::size_of::<TransactionSavepoint>();

        {
            let mut transaction = graph
                .transaction_with_options(TransactionOptions {
                    max_workspace_bytes: Some(savepoint_bytes),
                    ..TransactionOptions::default()
                })
                .unwrap();
            let _ = transaction.savepoint().unwrap();
            assert!(matches!(
                transaction.savepoint(),
                Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
            ));
            transaction.rollback().unwrap();
        }

        let mut transaction = graph
            .transaction_with_options(TransactionOptions {
                max_workspace_bytes: Some(savepoint_bytes - 1),
                ..TransactionOptions::default()
            })
            .unwrap();
        assert!(matches!(
            transaction.savepoint(),
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        ));
        transaction.rollback().unwrap();
    }

    #[test]
    fn procedure_materialization_obeys_the_query_memory_limit() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j(&database).unwrap();

        assert_eq!(
            graph
                .query("CALL db.schema.visualization()", Params::new())
                .unwrap()
                .rows
                .len(),
            1
        );

        let mut transaction = graph
            .transaction_with_options(TransactionOptions {
                max_query_memory_bytes: Some(0),
                ..TransactionOptions::default()
            })
            .unwrap();
        assert!(matches!(
            transaction.query("CALL db.schema.visualization()", Params::new()),
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        ));
        assert!(matches!(
            transaction.query("CALL db.ping()", Params::new()),
            Err(Error::Transaction(TransactionErrorKind::ResourceLimit))
        ));
        transaction.rollback().unwrap();
    }

    #[test]
    fn controlled_executor_propagates_deadlines_and_clears_control_state() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let mut graph = Graph::open_neo4j(&database).unwrap();
        let (statement, options) = parse_statement_with_options("MATCH (n) RETURN n").unwrap();

        assert!(matches!(
            graph.execute_controlled_statement(
                statement,
                &options,
                &Params::new(),
                QueryControl {
                    deadline: Some(Instant::now()),
                    cancellation_token: None,
                    max_query_memory_bytes: None,
                    query_memory_bytes: Cell::new(0),
                },
            ),
            Err(Error::Transaction(TransactionErrorKind::TimedOut))
        ));
        assert!(graph.query_control.is_none());
        assert!(graph
            .query("MATCH (n) RETURN n", Params::new())
            .unwrap()
            .rows
            .is_empty());
    }

    #[test]
    fn controlled_write_range_observes_deadline() {
        let home = tempfile::tempdir().unwrap();
        let database = home.path().join("data/databases/neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let graph = Graph::open_neo4j(&database).unwrap();
        let control = QueryControl {
            deadline: Some(Instant::now()),
            cancellation_token: None,
            max_query_memory_bytes: None,
            query_memory_bytes: Cell::new(0),
        };
        let storage = ControlledStorage {
            storage: graph.backend.read(),
            control: Some(&control),
        };

        assert!(matches!(
            evaluate_write_range_value(
                Value::Integer(1),
                Value::Integer(1_000_000),
                None,
                Some(&storage),
            ),
            Err(Error::Transaction(TransactionErrorKind::TimedOut))
        ));
    }
}

fn find_merge_node(
    storage: &dyn StorageInterface,
    pattern: &NodePattern,
    properties: &Properties,
) -> Result<Option<NodeId>> {
    for node_id in storage.node_ids() {
        storage.check_query_control()?;
        let node = storage
            .node(node_id)
            .ok_or_else(|| Error::Execution(format!("missing node id {node_id}")))?;
        let mut labels_match = true;
        for label in &pattern.labels {
            if controlled_position(storage, &node.labels, |node_label| node_label == label)?
                .is_none()
            {
                labels_match = false;
                break;
            }
        }
        if labels_match
            && properties
                .iter()
                .all(|(key, value)| node.properties.get(key) == Some(value))
        {
            return Ok(Some(node_id));
        }
    }

    Ok(None)
}

fn validate_merge_properties(properties: &Properties) -> Result<()> {
    if let Some((key, _)) = properties
        .iter()
        .find(|(_, value)| matches!(value, Value::Null))
    {
        return Err(Error::Validation(format!(
            "MERGE property `{key}` cannot be null"
        )));
    }
    Ok(())
}

fn find_merge_relationship(
    storage: &dyn StorageInterface,
    start: NodeId,
    end: NodeId,
    direction: Direction,
    relationship_types: &[String],
    properties: &Properties,
) -> Result<Option<RelationshipId>> {
    validate_merge_properties(properties)?;
    for relationship_id in storage.outgoing_relationships(start) {
        storage.check_query_control()?;
        let relationship = storage.relationship(*relationship_id).ok_or_else(|| {
            Error::Execution(format!("missing relationship id {relationship_id}"))
        })?;
        if relationship.end == end
            && relationship_matches_merge_properties(
                storage,
                relationship,
                relationship_types,
                properties,
            )?
        {
            return Ok(Some(*relationship_id));
        }
    }

    if direction == Direction::Undirected {
        for relationship_id in storage.incoming_relationships(start) {
            storage.check_query_control()?;
            let relationship = storage.relationship(*relationship_id).ok_or_else(|| {
                Error::Execution(format!("missing relationship id {relationship_id}"))
            })?;
            if relationship.start == end
                && relationship_matches_merge_properties(
                    storage,
                    relationship,
                    relationship_types,
                    properties,
                )?
            {
                return Ok(Some(*relationship_id));
            }
        }
    }

    Ok(None)
}

fn set_item_variable(item: &SetItem) -> String {
    match item {
        SetItem::Property { variable, .. }
        | SetItem::NestedProperty { variable, .. }
        | SetItem::PropertiesMerge { variable, .. }
        | SetItem::PropertiesReplace { variable, .. }
        | SetItem::Label { variable, .. } => variable.clone(),
    }
}

fn collect_expression_variables(expression: &Expression) -> BTreeSet<String> {
    let mut variables = BTreeSet::new();
    collect_expression_variables_inner(expression, &mut variables);
    variables
}

fn collect_set_item_variables(item: &SetItem) -> BTreeSet<String> {
    match item {
        SetItem::Property { expression, .. }
        | SetItem::NestedProperty { expression, .. }
        | SetItem::PropertiesMerge { expression, .. }
        | SetItem::PropertiesReplace { expression, .. } => collect_expression_variables(expression),
        SetItem::Label { .. } => BTreeSet::new(),
    }
}

fn collect_expression_variables_inner(expression: &Expression, variables: &mut BTreeSet<String>) {
    match expression {
        Expression::Literal(_) | Expression::Parameter(_) | Expression::Pi | Expression::E => {}
        Expression::Operand(operand) => collect_operand_variables(operand, variables),
        Expression::Add(left, right)
        | Expression::Subtract(left, right)
        | Expression::Multiply(left, right)
        | Expression::Divide(left, right)
        | Expression::Modulo(left, right)
        | Expression::Power(left, right) => {
            collect_expression_variables_inner(left, variables);
            collect_expression_variables_inner(right, variables);
        }
        Expression::List(items) | Expression::Coalesce(items) => {
            for item in items {
                collect_expression_variables_inner(item, variables);
            }
        }
        Expression::Map(entries) => {
            for value in entries.values() {
                collect_expression_variables_inner(value, variables);
            }
        }
        Expression::MapProjection {
            variable: projection_variable,
            items,
        } => {
            variables.insert(projection_variable.clone());
            for item in items {
                if let crate::cypher::ast::MapProjectionItem::Expression { expression, .. } = item {
                    collect_expression_variables_inner(expression, variables);
                }
            }
        }
        Expression::MapProjectionExpression { base, items } => {
            collect_expression_variables_inner(base, variables);
            for item in items {
                if let crate::cypher::ast::MapProjectionItem::Expression { expression, .. } = item {
                    collect_expression_variables_inner(expression, variables);
                }
            }
        }
        Expression::ToLower(expression)
        | Expression::ToUpper(expression)
        | Expression::ToString(expression)
        | Expression::ToInteger(expression)
        | Expression::ToFloat(expression)
        | Expression::ToBoolean(expression)
        | Expression::ToStringOrNull(expression)
        | Expression::ToIntegerOrNull(expression)
        | Expression::ToFloatOrNull(expression)
        | Expression::ToBooleanOrNull(expression)
        | Expression::IsEmpty(expression)
        | Expression::Head(expression)
        | Expression::Last(expression)
        | Expression::Tail(expression)
        | Expression::Size(expression)
        | Expression::Reverse(expression)
        | Expression::PropertyAccess(expression, _)
        | Expression::GraphFunction(_, expression)
        | Expression::Abs(expression)
        | Expression::Sign(expression)
        | Expression::Sqrt(expression)
        | Expression::Round(expression)
        | Expression::Log(expression)
        | Expression::Log10(expression)
        | Expression::Exp(expression)
        | Expression::Haversin(expression) => {
            collect_expression_variables_inner(expression, variables)
        }
        Expression::Range { start, end, step } => {
            collect_expression_variables_inner(start, variables);
            collect_expression_variables_inner(end, variables);
            if let Some(step) = step {
                collect_expression_variables_inner(step, variables);
            }
        }
        Expression::ListIndex { value, index } => {
            collect_expression_variables_inner(value, variables);
            collect_expression_variables_inner(index, variables);
        }
        Expression::ListSlice { value, start, end } => {
            collect_expression_variables_inner(value, variables);
            if let Some(start) = start {
                collect_expression_variables_inner(start, variables);
            }
            if let Some(end) = end {
                collect_expression_variables_inner(end, variables);
            }
        }
        Expression::Substring {
            value,
            start,
            length,
        } => {
            collect_expression_variables_inner(value, variables);
            collect_expression_variables_inner(start, variables);
            if let Some(length) = length {
                collect_expression_variables_inner(length, variables);
            }
        }
        Expression::Replace {
            value,
            search,
            replacement,
        } => {
            collect_expression_variables_inner(value, variables);
            collect_expression_variables_inner(search, variables);
            collect_expression_variables_inner(replacement, variables);
        }
        Expression::Trim { expression, .. }
        | Expression::StringSlice {
            value: expression, ..
        }
        | Expression::Rounding { expression, .. }
        | Expression::AngleConversion { expression, .. }
        | Expression::Trigonometric { expression, .. }
        | Expression::InverseTrigonometric { expression, .. } => {
            collect_expression_variables_inner(expression, variables)
        }
        Expression::Split { value, delimiter } => {
            collect_expression_variables_inner(value, variables);
            collect_expression_variables_inner(delimiter, variables);
        }
        Expression::Atan2 { y, x } => {
            collect_expression_variables_inner(y, variables);
            collect_expression_variables_inner(x, variables);
        }
        Expression::ListPredicate {
            variable,
            list,
            predicate,
            ..
        } => {
            collect_expression_variables_inner(list, variables);
            let mut nested = BTreeSet::new();
            collect_predicate_variables(predicate, &mut nested);
            nested.remove(variable);
            variables.extend(nested);
        }
        Expression::ListComprehension {
            variable,
            list,
            predicate,
            projection,
        } => {
            collect_expression_variables_inner(list, variables);
            let mut nested = BTreeSet::new();
            if let Some(predicate) = predicate {
                collect_predicate_variables(predicate, &mut nested);
            }
            collect_expression_variables_inner(projection, &mut nested);
            nested.remove(variable);
            variables.extend(nested);
        }
        Expression::PatternComprehension {
            pattern,
            predicate,
            projection,
        } => {
            let mut pattern_variables = Vec::new();
            collect_pattern_entity_variables(pattern, &mut pattern_variables);
            variables.extend(pattern_variables);
            if let Some(predicate) = predicate {
                collect_predicate_variables(predicate, variables);
            }
            collect_expression_variables_inner(projection, variables);
        }
        Expression::Reduce {
            accumulator,
            initial,
            variable,
            list,
            expression,
        } => {
            collect_expression_variables_inner(initial, variables);
            collect_expression_variables_inner(list, variables);
            let mut nested = BTreeSet::new();
            collect_expression_variables_inner(expression, &mut nested);
            nested.remove(accumulator);
            nested.remove(variable);
            variables.extend(nested);
        }
        Expression::Case {
            alternatives,
            else_expression,
        } => {
            for alternative in alternatives {
                collect_predicate_variables(&alternative.predicate, variables);
                collect_expression_variables_inner(&alternative.expression, variables);
            }
            collect_expression_variables_inner(else_expression, variables);
        }
        Expression::SimpleCase {
            operand,
            alternatives,
            else_expression,
        } => {
            collect_expression_variables_inner(operand, variables);
            for alternative in alternatives {
                collect_expression_variables_inner(&alternative.value, variables);
                collect_expression_variables_inner(&alternative.expression, variables);
            }
            collect_expression_variables_inner(else_expression, variables);
        }
        Expression::Predicate(predicate) => collect_predicate_variables(predicate, variables),
        Expression::CountSubquery(_) | Expression::PatternExpression(_) => {}
    }
}

fn collect_predicate_variables(predicate: &Predicate, variables: &mut BTreeSet<String>) {
    match predicate {
        Predicate::Comparison { left, right, .. } => {
            collect_expression_variables_inner(left, variables);
            collect_expression_variables_inner(right, variables);
        }
        Predicate::StringMatch { left, right, .. } => {
            collect_expression_variables_inner(left, variables);
            collect_expression_variables_inner(right, variables);
        }
        Predicate::In { item, list } => {
            collect_expression_variables_inner(item, variables);
            collect_expression_variables_inner(list, variables);
        }
        Predicate::And(left, right) | Predicate::Or(left, right) | Predicate::Xor(left, right) => {
            collect_predicate_variables(left, variables);
            collect_predicate_variables(right, variables);
        }
        Predicate::Not(inner) => collect_predicate_variables(inner, variables),
        Predicate::Pattern(pattern) => {
            if let Some(variable) = &pattern.start.variable {
                variables.insert(variable.clone());
            }
            for chain in &pattern.chains {
                if let Some(variable) = &chain.node.variable {
                    variables.insert(variable.clone());
                }
            }
        }
        Predicate::IsNull(expression) | Predicate::IsNotNull(expression) => {
            collect_expression_variables_inner(expression, variables)
        }
        Predicate::LabelPredicate { expression, .. } => {
            collect_expression_variables_inner(expression, variables)
        }
        Predicate::Boolean(expression) => collect_expression_variables_inner(expression, variables),
        Predicate::Exists(operand) => collect_operand_variables(operand, variables),
        Predicate::ExistsSubquery(_) => {}
    }
}

fn collect_operand_variables(operand: &Operand, variables: &mut BTreeSet<String>) {
    match operand {
        Operand::Variable(variable) => {
            variables.insert(variable.clone());
        }
        Operand::Property { variable, .. } => {
            variables.insert(variable.clone());
        }
        Operand::DynamicProperty { variable, key } => {
            variables.insert(variable.clone());
            collect_expression_variables_inner(key, variables);
        }
        Operand::Literal(_) | Operand::Parameter(_) => {}
    }
}

fn substitute_set_item_value(item: &SetItem, variable: &str, value: &Value) -> SetItem {
    match item {
        SetItem::Property {
            variable: item_variable,
            key,
            expression,
        } => SetItem::Property {
            variable: item_variable.clone(),
            key: key.clone(),
            expression: substitute_expression_value(expression, variable, value),
        },
        SetItem::NestedProperty {
            variable: item_variable,
            path,
            expression,
        } => SetItem::NestedProperty {
            variable: item_variable.clone(),
            path: path.clone(),
            expression: substitute_expression_value(expression, variable, value),
        },
        SetItem::PropertiesMerge {
            variable: item_variable,
            expression,
        } => SetItem::PropertiesMerge {
            variable: item_variable.clone(),
            expression: substitute_expression_value(expression, variable, value),
        },
        SetItem::PropertiesReplace {
            variable: item_variable,
            expression,
        } => SetItem::PropertiesReplace {
            variable: item_variable.clone(),
            expression: substitute_expression_value(expression, variable, value),
        },
        SetItem::Label {
            variable: item_variable,
            labels,
        } => SetItem::Label {
            variable: item_variable.clone(),
            labels: labels.clone(),
        },
    }
}

fn substitute_expression_value(
    expression: &Expression,
    variable: &str,
    value: &Value,
) -> Expression {
    match expression {
        Expression::Literal(_) | Expression::Parameter(_) | Expression::Pi | Expression::E => {
            expression.clone()
        }
        Expression::Operand(operand) => {
            Expression::Operand(substitute_operand_value(operand, variable, value))
        }
        Expression::Add(left, right) => Expression::Add(
            Box::new(substitute_expression_value(left, variable, value)),
            Box::new(substitute_expression_value(right, variable, value)),
        ),
        Expression::Subtract(left, right) => Expression::Subtract(
            Box::new(substitute_expression_value(left, variable, value)),
            Box::new(substitute_expression_value(right, variable, value)),
        ),
        Expression::Multiply(left, right) => Expression::Multiply(
            Box::new(substitute_expression_value(left, variable, value)),
            Box::new(substitute_expression_value(right, variable, value)),
        ),
        Expression::Divide(left, right) => Expression::Divide(
            Box::new(substitute_expression_value(left, variable, value)),
            Box::new(substitute_expression_value(right, variable, value)),
        ),
        Expression::Modulo(left, right) => Expression::Modulo(
            Box::new(substitute_expression_value(left, variable, value)),
            Box::new(substitute_expression_value(right, variable, value)),
        ),
        Expression::Power(left, right) => Expression::Power(
            Box::new(substitute_expression_value(left, variable, value)),
            Box::new(substitute_expression_value(right, variable, value)),
        ),
        Expression::List(items) => Expression::List(
            items
                .iter()
                .map(|item| substitute_expression_value(item, variable, value))
                .collect(),
        ),
        Expression::Map(entries) => Expression::Map(
            entries
                .iter()
                .map(|(key, expression)| {
                    (
                        key.clone(),
                        substitute_expression_value(expression, variable, value),
                    )
                })
                .collect(),
        ),
        Expression::MapProjection {
            variable: projection_variable,
            items,
        } => Expression::MapProjection {
            variable: projection_variable.clone(),
            items: items
                .iter()
                .map(|item| match item {
                    crate::cypher::ast::MapProjectionItem::AllProperties => {
                        crate::cypher::ast::MapProjectionItem::AllProperties
                    }
                    crate::cypher::ast::MapProjectionItem::Property(key) => {
                        crate::cypher::ast::MapProjectionItem::Property(key.clone())
                    }
                    crate::cypher::ast::MapProjectionItem::Variable(variable) => {
                        crate::cypher::ast::MapProjectionItem::Variable(variable.clone())
                    }
                    crate::cypher::ast::MapProjectionItem::Expression { key, expression } => {
                        crate::cypher::ast::MapProjectionItem::Expression {
                            key: key.clone(),
                            expression: substitute_expression_value(expression, variable, value),
                        }
                    }
                })
                .collect(),
        },
        Expression::MapProjectionExpression { base, items } => {
            Expression::MapProjectionExpression {
                base: Box::new(substitute_expression_value(base, variable, value)),
                items: items
                    .iter()
                    .map(|item| match item {
                        crate::cypher::ast::MapProjectionItem::AllProperties => {
                            crate::cypher::ast::MapProjectionItem::AllProperties
                        }
                        crate::cypher::ast::MapProjectionItem::Property(key) => {
                            crate::cypher::ast::MapProjectionItem::Property(key.clone())
                        }
                        crate::cypher::ast::MapProjectionItem::Variable(variable) => {
                            crate::cypher::ast::MapProjectionItem::Variable(variable.clone())
                        }
                        crate::cypher::ast::MapProjectionItem::Expression { key, expression } => {
                            crate::cypher::ast::MapProjectionItem::Expression {
                                key: key.clone(),
                                expression: substitute_expression_value(
                                    expression, variable, value,
                                ),
                            }
                        }
                    })
                    .collect(),
            }
        }
        Expression::Coalesce(items) => Expression::Coalesce(
            items
                .iter()
                .map(|item| substitute_expression_value(item, variable, value))
                .collect(),
        ),
        Expression::ToLower(expression) => Expression::ToLower(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToUpper(expression) => Expression::ToUpper(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToString(expression) => Expression::ToString(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToInteger(expression) => Expression::ToInteger(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToFloat(expression) => Expression::ToFloat(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToBoolean(expression) => Expression::ToBoolean(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToStringOrNull(expression) => Expression::ToStringOrNull(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToIntegerOrNull(expression) => Expression::ToIntegerOrNull(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToFloatOrNull(expression) => Expression::ToFloatOrNull(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ToBooleanOrNull(expression) => Expression::ToBooleanOrNull(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::IsEmpty(expression) => Expression::IsEmpty(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::Head(expression) => Expression::Head(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Last(expression) => Expression::Last(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Tail(expression) => Expression::Tail(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Range { start, end, step } => Expression::Range {
            start: Box::new(substitute_expression_value(start, variable, value)),
            end: Box::new(substitute_expression_value(end, variable, value)),
            step: step
                .as_ref()
                .map(|step| Box::new(substitute_expression_value(step, variable, value))),
        },
        Expression::ListIndex {
            value: list_value,
            index,
        } => Expression::ListIndex {
            value: Box::new(substitute_expression_value(list_value, variable, value)),
            index: Box::new(substitute_expression_value(index, variable, value)),
        },
        Expression::ListSlice {
            value: list_value,
            start,
            end,
        } => Expression::ListSlice {
            value: Box::new(substitute_expression_value(list_value, variable, value)),
            start: start
                .as_ref()
                .map(|start| Box::new(substitute_expression_value(start, variable, value))),
            end: end
                .as_ref()
                .map(|end| Box::new(substitute_expression_value(end, variable, value))),
        },
        Expression::Size(expression) => Expression::Size(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Substring {
            value: inner,
            start,
            length,
        } => Expression::Substring {
            value: Box::new(substitute_expression_value(inner, variable, value)),
            start: Box::new(substitute_expression_value(start, variable, value)),
            length: length
                .as_ref()
                .map(|length| Box::new(substitute_expression_value(length, variable, value))),
        },
        Expression::Replace {
            value: inner,
            search,
            replacement,
        } => Expression::Replace {
            value: Box::new(substitute_expression_value(inner, variable, value)),
            search: Box::new(substitute_expression_value(search, variable, value)),
            replacement: Box::new(substitute_expression_value(replacement, variable, value)),
        },
        Expression::Trim { mode, expression } => Expression::Trim {
            mode: mode.clone(),
            expression: Box::new(substitute_expression_value(expression, variable, value)),
        },
        Expression::Split {
            value: inner,
            delimiter,
        } => Expression::Split {
            value: Box::new(substitute_expression_value(inner, variable, value)),
            delimiter: Box::new(substitute_expression_value(delimiter, variable, value)),
        },
        Expression::StringSlice {
            mode,
            value: inner,
            length,
        } => Expression::StringSlice {
            mode: mode.clone(),
            value: Box::new(substitute_expression_value(inner, variable, value)),
            length: Box::new(substitute_expression_value(length, variable, value)),
        },
        Expression::Reverse(expression) => Expression::Reverse(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::PropertyAccess(expression, key) => Expression::PropertyAccess(
            Box::new(substitute_expression_value(expression, variable, value)),
            key.clone(),
        ),
        Expression::GraphFunction(function, expression) => Expression::GraphFunction(
            *function,
            Box::new(substitute_expression_value(expression, variable, value)),
        ),
        Expression::Abs(expression) => Expression::Abs(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Rounding { mode, expression } => Expression::Rounding {
            mode: mode.clone(),
            expression: Box::new(substitute_expression_value(expression, variable, value)),
        },
        Expression::Sign(expression) => Expression::Sign(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Sqrt(expression) => Expression::Sqrt(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Round(expression) => Expression::Round(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Log(expression) => Expression::Log(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Log10(expression) => Expression::Log10(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::Exp(expression) => Expression::Exp(Box::new(substitute_expression_value(
            expression, variable, value,
        ))),
        Expression::AngleConversion { mode, expression } => Expression::AngleConversion {
            mode: mode.clone(),
            expression: Box::new(substitute_expression_value(expression, variable, value)),
        },
        Expression::Trigonometric { mode, expression } => Expression::Trigonometric {
            mode: mode.clone(),
            expression: Box::new(substitute_expression_value(expression, variable, value)),
        },
        Expression::InverseTrigonometric { mode, expression } => Expression::InverseTrigonometric {
            mode: mode.clone(),
            expression: Box::new(substitute_expression_value(expression, variable, value)),
        },
        Expression::Atan2 { y, x } => Expression::Atan2 {
            y: Box::new(substitute_expression_value(y, variable, value)),
            x: Box::new(substitute_expression_value(x, variable, value)),
        },
        Expression::Haversin(expression) => Expression::Haversin(Box::new(
            substitute_expression_value(expression, variable, value),
        )),
        Expression::ListPredicate {
            mode,
            variable: inner,
            list,
            predicate,
        } => {
            if inner == variable {
                expression.clone()
            } else {
                Expression::ListPredicate {
                    mode: *mode,
                    variable: inner.clone(),
                    list: Box::new(substitute_expression_value(list, variable, value)),
                    predicate: Box::new(substitute_predicate_value(predicate, variable, value)),
                }
            }
        }
        Expression::ListComprehension {
            variable: inner,
            list,
            predicate,
            projection,
        } => {
            if inner == variable {
                expression.clone()
            } else {
                Expression::ListComprehension {
                    variable: inner.clone(),
                    list: Box::new(substitute_expression_value(list, variable, value)),
                    predicate: predicate.as_ref().map(|predicate| {
                        Box::new(substitute_predicate_value(predicate, variable, value))
                    }),
                    projection: Box::new(substitute_expression_value(projection, variable, value)),
                }
            }
        }
        Expression::PatternComprehension {
            pattern,
            predicate,
            projection,
        } => Expression::PatternComprehension {
            pattern: pattern.clone(),
            predicate: predicate
                .as_ref()
                .map(|predicate| Box::new(substitute_predicate_value(predicate, variable, value))),
            projection: Box::new(substitute_expression_value(projection, variable, value)),
        },
        Expression::Reduce {
            accumulator,
            initial,
            variable: inner,
            list,
            expression: reduce_expression,
        } => {
            let initial = Box::new(substitute_expression_value(initial, variable, value));
            let list = Box::new(substitute_expression_value(list, variable, value));
            if accumulator == variable || inner == variable {
                Expression::Reduce {
                    accumulator: accumulator.clone(),
                    initial,
                    variable: inner.clone(),
                    list,
                    expression: reduce_expression.clone(),
                }
            } else {
                Expression::Reduce {
                    accumulator: accumulator.clone(),
                    initial,
                    variable: inner.clone(),
                    list,
                    expression: Box::new(substitute_expression_value(
                        reduce_expression,
                        variable,
                        value,
                    )),
                }
            }
        }
        Expression::Case {
            alternatives,
            else_expression,
        } => Expression::Case {
            alternatives: alternatives
                .iter()
                .map(|alternative| crate::cypher::ast::CaseAlternative {
                    predicate: substitute_predicate_value(&alternative.predicate, variable, value),
                    expression: substitute_expression_value(
                        &alternative.expression,
                        variable,
                        value,
                    ),
                })
                .collect(),
            else_expression: Box::new(substitute_expression_value(
                else_expression,
                variable,
                value,
            )),
        },
        Expression::SimpleCase {
            operand,
            alternatives,
            else_expression,
        } => Expression::SimpleCase {
            operand: Box::new(substitute_expression_value(operand, variable, value)),
            alternatives: alternatives
                .iter()
                .map(|alternative| crate::cypher::ast::SimpleCaseAlternative {
                    value: substitute_expression_value(&alternative.value, variable, value),
                    expression: substitute_expression_value(
                        &alternative.expression,
                        variable,
                        value,
                    ),
                })
                .collect(),
            else_expression: Box::new(substitute_expression_value(
                else_expression,
                variable,
                value,
            )),
        },
        Expression::CountSubquery(_) | Expression::PatternExpression(_) => expression.clone(),
        Expression::Predicate(predicate) => Expression::Predicate(Box::new(
            substitute_predicate_value(predicate, variable, value),
        )),
    }
}

fn substitute_predicate_value(predicate: &Predicate, variable: &str, value: &Value) -> Predicate {
    match predicate {
        Predicate::Comparison {
            left,
            operator,
            right,
        } => Predicate::Comparison {
            left: substitute_expression_value(left, variable, value),
            operator: *operator,
            right: substitute_expression_value(right, variable, value),
        },
        Predicate::In { item, list } => Predicate::In {
            item: substitute_expression_value(item, variable, value),
            list: substitute_expression_value(list, variable, value),
        },
        Predicate::StringMatch {
            left,
            operator,
            right,
        } => Predicate::StringMatch {
            left: substitute_expression_value(left, variable, value),
            operator: *operator,
            right: substitute_expression_value(right, variable, value),
        },
        Predicate::And(left, right) => Predicate::And(
            Box::new(substitute_predicate_value(left, variable, value)),
            Box::new(substitute_predicate_value(right, variable, value)),
        ),
        Predicate::Or(left, right) => Predicate::Or(
            Box::new(substitute_predicate_value(left, variable, value)),
            Box::new(substitute_predicate_value(right, variable, value)),
        ),
        Predicate::Xor(left, right) => Predicate::Xor(
            Box::new(substitute_predicate_value(left, variable, value)),
            Box::new(substitute_predicate_value(right, variable, value)),
        ),
        Predicate::Not(inner) => {
            Predicate::Not(Box::new(substitute_predicate_value(inner, variable, value)))
        }
        Predicate::Pattern(pattern) => Predicate::Pattern(pattern.clone()),
        Predicate::IsNull(expression) => {
            Predicate::IsNull(substitute_expression_value(expression, variable, value))
        }
        Predicate::IsNotNull(expression) => {
            Predicate::IsNotNull(substitute_expression_value(expression, variable, value))
        }
        Predicate::LabelPredicate { expression, labels } => Predicate::LabelPredicate {
            expression: substitute_expression_value(expression, variable, value),
            labels: labels.clone(),
        },
        Predicate::Exists(operand) => {
            Predicate::Exists(substitute_operand_value(operand, variable, value))
        }
        Predicate::ExistsSubquery(matches) => Predicate::ExistsSubquery(matches.clone()),
        Predicate::Boolean(expression) => {
            Predicate::Boolean(substitute_expression_value(expression, variable, value))
        }
    }
}

fn substitute_operand_value(operand: &Operand, variable: &str, value: &Value) -> Operand {
    match operand {
        Operand::Variable(name) if name == variable => Operand::Literal(value.clone()),
        Operand::Literal(_) | Operand::Parameter(_) | Operand::Variable(_) => operand.clone(),
        Operand::Property {
            variable: item_variable,
            key,
        } => Operand::Property {
            variable: item_variable.clone(),
            key: key.clone(),
        },
        Operand::DynamicProperty {
            variable: item_variable,
            key,
        } => Operand::DynamicProperty {
            variable: item_variable.clone(),
            key: Box::new(substitute_expression_value(key, variable, value)),
        },
    }
}

fn remove_item_variable(item: &RemoveItem) -> String {
    match item {
        RemoveItem::Property { variable, .. }
        | RemoveItem::NestedProperty { variable, .. }
        | RemoveItem::Label { variable, .. } => variable.clone(),
    }
}

fn matched_relationship_variables(matches: &[MatchClause]) -> BTreeSet<String> {
    matches
        .iter()
        .flat_map(|clause| &clause.patterns)
        .flat_map(|pattern| &pattern.chains)
        .filter_map(|chain| chain.relationship.variable.clone())
        .collect()
}

fn apply_set_item(
    storage: &mut dyn WritableStorage,
    ids: &BTreeMap<String, EntityId>,
    entity_id: EntityId,
    item: &SetItem,
    params: &Params,
) -> Result<()> {
    match item {
        SetItem::Property {
            key, expression, ..
        } => {
            let value = evaluate_write_expression_with_entities(storage, ids, expression, params)?;
            match (entity_id, value) {
                (EntityId::Node(node_id), Value::Null) => {
                    storage.remove_node_property(node_id, key)?;
                }
                (EntityId::Node(node_id), value) => {
                    storage.set_node_property(node_id, key.clone(), value)?;
                }
                (EntityId::Relationship(relationship_id), Value::Null) => {
                    storage.remove_relationship_property(relationship_id, key)?;
                }
                (EntityId::Relationship(relationship_id), value) => {
                    storage.set_relationship_property(relationship_id, key.clone(), value)?;
                }
            }
            Ok(())
        }
        SetItem::NestedProperty {
            path, expression, ..
        } => {
            let value = evaluate_write_expression_with_entities(storage, ids, expression, params)?;
            let value = if matches!(value, Value::Null) {
                None
            } else {
                Some(value)
            };
            apply_nested_property(storage, entity_id, path, value)
        }
        SetItem::PropertiesReplace { expression, .. } => {
            let properties = evaluate_write_map_expression_with_entities(
                storage, ids, expression, params, "SET =", true,
            )?;
            match entity_id {
                EntityId::Node(node_id) => storage.replace_node_properties(node_id, properties),
                EntityId::Relationship(relationship_id) => {
                    storage.replace_relationship_properties(relationship_id, properties)
                }
            }
        }
        SetItem::PropertiesMerge { expression, .. } => {
            let properties = evaluate_write_map_expression_with_entities(
                storage, ids, expression, params, "SET +=", false,
            )?;
            for (key, value) in properties {
                match (entity_id, value) {
                    (EntityId::Node(node_id), Value::Null) => {
                        storage.remove_node_property(node_id, &key)?;
                    }
                    (EntityId::Node(node_id), value) => {
                        storage.set_node_property(node_id, key, value)?;
                    }
                    (EntityId::Relationship(relationship_id), Value::Null) => {
                        storage.remove_relationship_property(relationship_id, &key)?;
                    }
                    (EntityId::Relationship(relationship_id), value) => {
                        storage.set_relationship_property(relationship_id, key, value)?;
                    }
                }
            }
            Ok(())
        }
        SetItem::Label { labels, .. } => {
            let EntityId::Node(node_id) = entity_id else {
                return Err(Error::Validation(
                    "SET label item requires a node binding".to_string(),
                ));
            };
            for label in labels {
                storage.set_node_label(node_id, label.clone())?;
            }
            Ok(())
        }
    }
}

fn entity_property_value_by_id(
    storage: &dyn StorageInterface,
    entity_id: EntityId,
    key: &str,
) -> Result<Value> {
    match entity_id {
        EntityId::Node(node_id) => Ok(storage
            .node(node_id)
            .ok_or_else(|| Error::Execution(format!("node id {node_id} does not exist")))?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
        EntityId::Relationship(relationship_id) => Ok(storage
            .relationship(relationship_id)
            .ok_or_else(|| {
                Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
    }
}

fn set_entity_property_by_id(
    storage: &mut dyn WritableStorage,
    entity_id: EntityId,
    key: &str,
    value: Option<Value>,
) -> Result<()> {
    match (entity_id, value) {
        (EntityId::Node(node_id), None) => storage.remove_node_property(node_id, key),
        (EntityId::Node(node_id), Some(value)) => {
            storage.set_node_property(node_id, key.to_owned(), value)
        }
        (EntityId::Relationship(relationship_id), None) => {
            storage.remove_relationship_property(relationship_id, key)
        }
        (EntityId::Relationship(relationship_id), Some(value)) => {
            storage.set_relationship_property(relationship_id, key.to_owned(), value)
        }
    }
}

fn set_nested_map_value(map: &mut BTreeMap<String, Value>, path: &[String], value: Option<Value>) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        match value {
            Some(value) => {
                map.insert(first.clone(), value);
            }
            None => {
                map.remove(first);
            }
        }
        return;
    }
    let nested = map
        .entry(first.clone())
        .or_insert_with(|| Value::Map(BTreeMap::new()));
    if !matches!(nested, Value::Map(_)) {
        *nested = Value::Map(BTreeMap::new());
    }
    if let Value::Map(nested_map) = nested {
        set_nested_map_value(nested_map, rest, value);
    }
}

fn apply_nested_property(
    storage: &mut dyn WritableStorage,
    entity_id: EntityId,
    path: &[String],
    value: Option<Value>,
) -> Result<()> {
    let Some((first, rest)) = path.split_first() else {
        return Err(Error::Validation(
            "nested property target must not be empty".to_owned(),
        ));
    };
    let current = entity_property_value_by_id(storage, entity_id, first)?;
    let mut map = match current {
        Value::Map(map) => map,
        Value::Null => BTreeMap::new(),
        _ => {
            return Err(Error::Validation(format!(
                "nested property target `{first}` is not a map"
            )))
        }
    };
    set_nested_map_value(&mut map, rest, value);
    set_entity_property_by_id(storage, entity_id, first, Some(Value::Map(map)))
}

fn evaluate_write_map_expression_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    expression: &Expression,
    params: &Params,
    operator: &str,
    drop_null_values: bool,
) -> Result<Properties> {
    let value = evaluate_write_expression_with_entities(storage, ids, expression, params)?;
    let Value::Map(properties) = value else {
        return Err(Error::Validation(format!(
            "{operator} requires a map expression"
        )));
    };
    if drop_null_values {
        Ok(properties
            .into_iter()
            .filter(|(_, value)| !matches!(value, Value::Null))
            .collect())
    } else {
        Ok(properties)
    }
}

fn apply_remove_item(
    storage: &mut dyn WritableStorage,
    entity_id: EntityId,
    item: &RemoveItem,
) -> Result<()> {
    match item {
        RemoveItem::Property { key, .. } => match entity_id {
            EntityId::Node(node_id) => storage.remove_node_property(node_id, key),
            EntityId::Relationship(relationship_id) => {
                storage.remove_relationship_property(relationship_id, key)
            }
        },
        RemoveItem::NestedProperty { path, .. } => {
            apply_nested_property(storage, entity_id, path, None)
        }
        RemoveItem::Label { labels, .. } => {
            let EntityId::Node(node_id) = entity_id else {
                return Err(Error::Validation(
                    "REMOVE label item requires a node binding".to_string(),
                ));
            };
            for label in labels {
                storage.remove_node_label(node_id, label)?;
            }
            Ok(())
        }
    }
}

fn relationship_write_endpoints(
    start: NodeId,
    end: NodeId,
    direction: Direction,
) -> (NodeId, NodeId) {
    match direction {
        Direction::Outgoing | Direction::Undirected => (start, end),
        Direction::Incoming => (end, start),
    }
}

fn relationship_matches_merge_properties(
    storage: &dyn StorageInterface,
    relationship: &crate::graph_model::Relationship,
    relationship_types: &[String],
    properties: &Properties,
) -> Result<bool> {
    Ok(
        controlled_position(storage, relationship_types, |relationship_type| {
            relationship_type == &relationship.r#type
        })?
        .is_some()
            && properties
                .iter()
                .all(|(key, value)| relationship.properties.get(key) == Some(value)),
    )
}

fn apply_merge_actions(
    storage: &mut dyn WritableStorage,
    entity_id: EntityId,
    variable: &str,
    created: bool,
    actions: &[MergeAction],
    params: &Params,
) -> Result<()> {
    let selected_branch = if created {
        MergeBranch::OnCreate
    } else {
        MergeBranch::OnMatch
    };

    for action in actions
        .iter()
        .filter(|action| action.branch == selected_branch)
    {
        for item in &action.items {
            let item_variable = set_item_variable(item);
            if item_variable != variable {
                return Err(Error::Validation(format!(
                    "MERGE action SET target `{}` must match MERGE variable `{variable}`",
                    item_variable
                )));
            }
            let ids = BTreeMap::from([(variable.to_string(), entity_id)]);
            apply_set_item(storage, &ids, entity_id, item, params)?;
        }
    }

    Ok(())
}

struct RelationshipCreatePattern {
    start_variable: String,
    end_variable: String,
    relationship: RelationshipPattern,
}

fn relationship_create_pattern(pattern: &Pattern) -> Result<RelationshipCreatePattern> {
    if pattern.variable.is_some() || pattern.shortest_path.is_some() || pattern.chains.len() != 1 {
        return Err(Error::UnsupportedQueryFeature(
            "CREATE relationship currently supports a single relationship pattern".to_string(),
        ));
    }

    let start_variable = pattern.start.variable.clone().ok_or_else(|| {
        Error::Validation("CREATE relationship start node must use a variable".to_string())
    })?;
    let chain = pattern
        .chains
        .first()
        .ok_or_else(|| Error::Parse("CREATE relationship is missing relationship".to_string()))?;
    let end_variable = chain.node.variable.clone().ok_or_else(|| {
        Error::Validation("CREATE relationship end node must use a variable".to_string())
    })?;

    if chain.relationship.variable_length {
        return Err(Error::UnsupportedQueryFeature(
            "CREATE variable-length relationships are not supported".to_string(),
        ));
    }

    Ok(RelationshipCreatePattern {
        start_variable,
        end_variable,
        relationship: chain.relationship.clone(),
    })
}

fn relationship_create_patterns(pattern: &Pattern) -> Result<Vec<RelationshipCreatePattern>> {
    if pattern.shortest_path.is_some() || pattern.chains.is_empty() {
        return Err(Error::UnsupportedQueryFeature(
            "CREATE relationship currently supports relationship patterns".to_string(),
        ));
    }

    pattern
        .chains
        .iter()
        .map(|chain| {
            let start_variable = chain.left_variable.clone().ok_or_else(|| {
                Error::Validation("CREATE relationship start node must use a variable".to_string())
            })?;
            let end_variable = chain.node.variable.clone().ok_or_else(|| {
                Error::Validation("CREATE relationship end node must use a variable".to_string())
            })?;

            if chain.relationship.variable_length {
                return Err(Error::UnsupportedQueryFeature(
                    "CREATE variable-length relationships are not supported".to_string(),
                ));
            }

            Ok(RelationshipCreatePattern {
                start_variable,
                end_variable,
                relationship: chain.relationship.clone(),
            })
        })
        .collect()
}

fn relationship_create_type(relationship: &RelationshipPattern) -> Result<String> {
    match relationship.types.as_slice() {
        [] => Err(Error::Validation(
            "CREATE relationship requires a relationship type".to_string(),
        )),
        [r#type, ..] => Ok(r#type.clone()),
    }
}

fn relationship_properties_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    relationship: &RelationshipPattern,
    params: &Params,
) -> Result<Properties> {
    let mut properties = relationship
        .properties
        .iter()
        .map(|property| {
            evaluate_write_expression_with_entities(storage, ids, &property.expression, params)
                .map(|value| (property.key.clone(), value))
        })
        .collect::<Result<Properties>>()?;
    if let Some(property_map) = &relationship.property_map {
        let value = evaluate_write_expression_with_entities(storage, ids, property_map, params)?;
        let Value::Map(map) = value else {
            return Err(Error::Validation(
                "relationship property map must evaluate to a map".to_string(),
            ));
        };
        properties.extend(map);
    }
    Ok(properties)
}

fn entity_id_from_external_id(
    storage: &dyn StorageInterface,
    external_id: &str,
    relationship: bool,
) -> Result<EntityId> {
    if relationship {
        if let Some(relationship_id) = storage.relationship_by_external_id(external_id) {
            return Ok(EntityId::Relationship(relationship_id));
        }
    } else if let Some(node_id) = storage.node_by_external_id(external_id) {
        return Ok(EntityId::Node(node_id));
    }
    Err(Error::Validation(
        "SET target variable must bind a node or relationship".to_string(),
    ))
}

fn relationship_merge_endpoint_variables(
    matches: &[MatchClause],
    start_variable: &str,
    end_variable: &str,
) -> Vec<String> {
    let mut variables = Vec::new();
    for clause in matches {
        for pattern in &clause.patterns {
            collect_pattern_entity_variables(pattern, &mut variables);
        }
    }
    push_unique_string(&mut variables, start_variable);
    push_unique_string(&mut variables, end_variable);
    variables
}

fn relationship_create_endpoint_variables(patterns: &[RelationshipCreatePattern]) -> Vec<String> {
    let mut variables = Vec::new();
    for pattern in patterns {
        push_unique_string(&mut variables, &pattern.start_variable);
        push_unique_string(&mut variables, &pattern.end_variable);
    }
    variables
}

fn relationship_create_variables(patterns: &[RelationshipCreatePattern]) -> Vec<String> {
    let mut variables = Vec::new();
    for pattern in patterns {
        if let Some(variable) = &pattern.relationship.variable {
            push_unique_string(&mut variables, variable);
        }
    }
    variables
}

fn collect_pattern_entity_variables(pattern: &Pattern, variables: &mut Vec<String>) {
    if let Some(variable) = &pattern.start.variable {
        push_unique_string(variables, variable);
    }
    for chain in &pattern.chains {
        if let Some(variable) = &chain.relationship.variable {
            push_unique_string(variables, variable);
        }
        if let Some(variable) = &chain.node.variable {
            push_unique_string(variables, variable);
        }
    }
}

fn push_unique_string(values: &mut Vec<String>, value: &str) {
    if !values.iter().any(|existing| existing == value) {
        values.push(value.to_string());
    }
}

fn element_id_return_items(variables: &[String]) -> Vec<ReturnItem> {
    variables
        .iter()
        .map(|variable| ReturnItem {
            expression: ReturnExpression::ElementId(variable.clone()),
            alias: Some(variable.clone()),
        })
        .collect()
}

fn entity_ids_from_row(
    storage: &dyn StorageInterface,
    columns: &[String],
    row: &Record,
    relationship_variables: &BTreeSet<String>,
) -> Result<BTreeMap<String, EntityId>> {
    let mut ids = BTreeMap::new();
    for (index, variable) in columns.iter().enumerate() {
        match row.values.get(index) {
            Some(Value::String(external_id)) => {
                ids.insert(
                    variable.clone(),
                    entity_id_from_external_id(
                        storage,
                        external_id,
                        relationship_variables.contains(variable),
                    )?,
                );
            }
            Some(Value::Null) => {}
            _ => {
                return Err(Error::Validation(
                    "relationship endpoints must be matched by node variables".to_string(),
                ))
            }
        }
    }
    Ok(ids)
}

fn node_id_from_entities(
    ids: &BTreeMap<String, EntityId>,
    variable: &str,
    role: &str,
) -> Result<NodeId> {
    match ids.get(variable) {
        Some(EntityId::Node(node_id)) => Ok(*node_id),
        Some(EntityId::Relationship(_)) => Err(Error::Validation(format!(
            "CREATE relationship {role} variable `{variable}` must bind a node"
        ))),
        None => Err(Error::Validation(format!(
            "CREATE relationship {role} node must be matched by variable"
        ))),
    }
}

fn evaluate_write_expression(expression: &Expression, params: &Params) -> Result<Value> {
    match expression {
        Expression::Literal(value) => Ok(value.clone()),
        Expression::Operand(Operand::Literal(value)) => Ok(value.clone()),
        Expression::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
        Expression::Operand(Operand::Parameter(name)) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
        Expression::Add(left, right) => {
            evaluate_write_arithmetic_expression(left, right, WriteArithmeticOperator::Add, params)
        }
        Expression::Subtract(left, right) => evaluate_write_arithmetic_expression(
            left,
            right,
            WriteArithmeticOperator::Subtract,
            params,
        ),
        Expression::Multiply(left, right) => evaluate_write_arithmetic_expression(
            left,
            right,
            WriteArithmeticOperator::Multiply,
            params,
        ),
        Expression::Divide(left, right) => evaluate_write_arithmetic_expression(
            left,
            right,
            WriteArithmeticOperator::Divide,
            params,
        ),
        Expression::Modulo(left, right) => evaluate_write_arithmetic_expression(
            left,
            right,
            WriteArithmeticOperator::Modulo,
            params,
        ),
        Expression::Power(left, right) => evaluate_write_arithmetic_expression(
            left,
            right,
            WriteArithmeticOperator::Power,
            params,
        ),
        Expression::ToLower(expression) => evaluate_write_string_case_value(
            evaluate_write_expression(expression, params)?,
            WriteStringCaseFunction::Lower,
        ),
        Expression::ToUpper(expression) => evaluate_write_string_case_value(
            evaluate_write_expression(expression, params)?,
            WriteStringCaseFunction::Upper,
        ),
        Expression::ToString(expression) => {
            evaluate_write_to_string_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToInteger(expression) => {
            evaluate_write_to_integer_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToFloat(expression) => {
            evaluate_write_to_float_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToBoolean(expression) => {
            evaluate_write_to_boolean_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToStringOrNull(expression) => {
            evaluate_write_to_string_or_null_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToIntegerOrNull(expression) => {
            evaluate_write_to_integer_or_null_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToFloatOrNull(expression) => {
            evaluate_write_to_float_or_null_value(evaluate_write_expression(expression, params)?)
        }
        Expression::ToBooleanOrNull(expression) => {
            evaluate_write_to_boolean_or_null_value(evaluate_write_expression(expression, params)?)
        }
        Expression::IsEmpty(expression) => {
            evaluate_write_is_empty_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Head(expression) => {
            evaluate_write_head_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Last(expression) => {
            evaluate_write_last_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Tail(expression) => {
            evaluate_write_tail_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Range { start, end, step } => evaluate_write_range_value(
            evaluate_write_expression(start, params)?,
            evaluate_write_expression(end, params)?,
            step.as_ref()
                .map(|step| evaluate_write_expression(step, params))
                .transpose()?,
            None,
        ),
        Expression::ListIndex { value, index } => evaluate_write_list_index_value(
            evaluate_write_expression(value, params)?,
            evaluate_write_expression(index, params)?,
        ),
        Expression::ListSlice { value, start, end } => evaluate_write_list_slice_value(
            evaluate_write_expression(value, params)?,
            start
                .as_ref()
                .map(|start| evaluate_write_expression(start, params))
                .transpose()?,
            end.as_ref()
                .map(|end| evaluate_write_expression(end, params))
                .transpose()?,
        ),
        Expression::Size(expression) => {
            evaluate_write_size_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Substring {
            value,
            start,
            length,
        } => evaluate_write_substring_value(
            evaluate_write_expression(value, params)?,
            evaluate_write_expression(start, params)?,
            length
                .as_ref()
                .map(|length| evaluate_write_expression(length, params))
                .transpose()?,
        ),
        Expression::Replace {
            value,
            search,
            replacement,
        } => evaluate_write_replace_value(
            evaluate_write_expression(value, params)?,
            evaluate_write_expression(search, params)?,
            evaluate_write_expression(replacement, params)?,
        ),
        Expression::Trim { mode, expression } => {
            evaluate_write_trim_value(evaluate_write_expression(expression, params)?, mode)
        }
        Expression::Split { value, delimiter } => evaluate_write_split_value(
            evaluate_write_expression(value, params)?,
            evaluate_write_expression(delimiter, params)?,
        ),
        Expression::StringSlice {
            mode,
            value,
            length,
        } => evaluate_write_string_slice_value(
            evaluate_write_expression(value, params)?,
            evaluate_write_expression(length, params)?,
            mode,
        ),
        Expression::Reverse(expression) => {
            evaluate_write_reverse_value(evaluate_write_expression(expression, params)?)
        }
        Expression::PropertyAccess(expression, key) => {
            crate::cypher::executor::expression_property(
                evaluate_write_expression(expression, params)?,
                key,
            )
        }
        Expression::GraphFunction(_, _) => Err(Error::Validation(
            "graph function requires a graph binding".to_owned(),
        )),
        Expression::Abs(expression) => {
            evaluate_write_abs_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Rounding { mode, expression } => {
            evaluate_write_rounding_value(evaluate_write_expression(expression, params)?, mode)
        }
        Expression::Sign(expression) => {
            evaluate_write_sign_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Sqrt(expression) => {
            evaluate_write_sqrt_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Round(expression) => {
            evaluate_write_round_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Log(expression) => {
            evaluate_write_log_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Log10(expression) => {
            evaluate_write_log10_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Exp(expression) => {
            evaluate_write_exp_value(evaluate_write_expression(expression, params)?)
        }
        Expression::AngleConversion { mode, expression } => evaluate_write_angle_conversion_value(
            evaluate_write_expression(expression, params)?,
            mode,
        ),
        Expression::Trigonometric { mode, expression } => {
            evaluate_write_trigonometric_value(evaluate_write_expression(expression, params)?, mode)
        }
        Expression::InverseTrigonometric { mode, expression } => {
            evaluate_write_inverse_trigonometric_value(
                evaluate_write_expression(expression, params)?,
                mode,
            )
        }
        Expression::Atan2 { y, x } => evaluate_write_atan2_value(
            evaluate_write_expression(y, params)?,
            evaluate_write_expression(x, params)?,
        ),
        Expression::Haversin(expression) => {
            evaluate_write_haversin_value(evaluate_write_expression(expression, params)?)
        }
        Expression::Pi => Ok(Value::Float(std::f64::consts::PI)),
        Expression::E => Ok(Value::Float(std::f64::consts::E)),
        Expression::List(items) => items
            .iter()
            .map(|item| evaluate_write_expression(item, params))
            .collect::<Result<Vec<_>>>()
            .map(Value::List),
        Expression::ListComprehension {
            variable,
            list,
            predicate,
            projection,
        } => evaluate_contextless_write_list_comprehension(
            variable,
            evaluate_write_expression(list, params)?,
            predicate.as_deref(),
            projection,
            params,
        ),
        Expression::ListPredicate {
            mode,
            variable,
            list,
            predicate,
        } => evaluate_contextless_write_list_predicate(
            *mode,
            variable,
            evaluate_write_expression(list, params)?,
            predicate,
            params,
        ),
        Expression::Reduce {
            accumulator,
            initial,
            variable,
            list,
            expression,
        } => evaluate_contextless_write_reduce(
            accumulator,
            evaluate_write_expression(initial, params)?,
            variable,
            evaluate_write_expression(list, params)?,
            expression,
            params,
        ),
        Expression::Map(entries) => entries
            .iter()
            .map(|(key, expression)| {
                evaluate_write_expression(expression, params).map(|value| (key.clone(), value))
            })
            .collect::<Result<BTreeMap<_, _>>>()
            .map(Value::Map),
        Expression::Coalesce(items) => {
            for item in items {
                let value = evaluate_write_expression(item, params)?;
                if value != Value::Null {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }
        Expression::Case {
            alternatives,
            else_expression,
        } => {
            for alternative in alternatives {
                if evaluate_contextless_write_predicate(&alternative.predicate, params)? {
                    return evaluate_write_expression(&alternative.expression, params);
                }
            }

            evaluate_write_expression(else_expression, params)
        }
        Expression::SimpleCase {
            operand,
            alternatives,
            else_expression,
        } => {
            let operand = evaluate_write_expression(operand, params)?;
            for alternative in alternatives {
                let value = evaluate_write_expression(&alternative.value, params)?;
                if compare_write_values(&operand, ComparisonOperator::Equal, &value) {
                    return evaluate_write_expression(&alternative.expression, params);
                }
            }

            evaluate_write_expression(else_expression, params)
        }
        Expression::CountSubquery(_) => Err(Error::UnsupportedQueryFeature(
            "COUNT subquery requires row execution context".to_string(),
        )),
        Expression::Predicate(predicate) => {
            evaluate_contextless_write_predicate(predicate, params).map(Value::Boolean)
        }
        _ => Err(Error::UnsupportedQueryFeature(
            "write property values currently support literal and parameter values".to_string(),
        )),
    }
}

fn evaluate_contextless_write_predicate(predicate: &Predicate, params: &Params) -> Result<bool> {
    match predicate {
        Predicate::Comparison {
            left,
            operator,
            right,
        } => {
            let left = evaluate_write_expression(left, params)?;
            let right = evaluate_write_expression(right, params)?;
            Ok(compare_write_values(&left, *operator, &right))
        }
        Predicate::In { item, list } => {
            let item = evaluate_write_expression(item, params)?;
            let list = evaluate_write_expression(list, params)?;
            evaluate_write_in_predicate(list, item, None)
        }
        Predicate::StringMatch {
            left,
            operator,
            right,
        } => {
            let left = evaluate_write_expression(left, params)?;
            let right = evaluate_write_expression(right, params)?;
            evaluate_write_string_predicate(&left, *operator, &right)
        }
        Predicate::And(left, right) => Ok(evaluate_contextless_write_predicate(left, params)?
            && evaluate_contextless_write_predicate(right, params)?),
        Predicate::Or(left, right) => Ok(evaluate_contextless_write_predicate(left, params)?
            || evaluate_contextless_write_predicate(right, params)?),
        Predicate::Xor(left, right) => Ok(evaluate_contextless_write_predicate(left, params)?
            ^ evaluate_contextless_write_predicate(right, params)?),
        Predicate::Not(inner) => Ok(!evaluate_contextless_write_predicate(inner, params)?),
        Predicate::Pattern(_) => Err(Error::UnsupportedQueryFeature(
            "pattern predicates require a matched row context".to_string(),
        )),
        Predicate::IsNull(expression) => {
            Ok(evaluate_write_expression(expression, params)? == Value::Null)
        }
        Predicate::IsNotNull(expression) => {
            Ok(evaluate_write_expression(expression, params)? != Value::Null)
        }
        Predicate::LabelPredicate { expression, labels } => {
            let value = evaluate_write_expression(expression, params)?;
            match value {
                Value::Node(node) => Ok(labels.iter().all(|label| node.labels.contains(label))),
                Value::Null => Ok(false),
                _ => Err(Error::Validation(
                    "label predicate requires a node value".to_string(),
                )),
            }
        }
        Predicate::Exists(operand) => {
            Ok(evaluate_contextless_write_operand(operand, params)? != Value::Null)
        }
        Predicate::ExistsSubquery(_) => Err(Error::UnsupportedQueryFeature(
            "write expressions do not support EXISTS subqueries without a matched row context"
                .to_string(),
        )),
        Predicate::Boolean(expression) => match evaluate_write_expression(expression, params)? {
            Value::Boolean(value) => Ok(value),
            Value::Null => Ok(false),
            _ => Err(Error::Validation(
                "bare operands must evaluate to boolean".to_string(),
            )),
        },
    }
}

fn evaluate_contextless_write_operand(operand: &Operand, params: &Params) -> Result<Value> {
    match operand {
        Operand::Literal(value) => Ok(value.clone()),
        Operand::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
        Operand::Property { .. } | Operand::DynamicProperty { .. } | Operand::Variable(_) => Err(
            Error::Validation("write property expression variable is not bound".to_string()),
        ),
    }
}

fn evaluate_write_expression_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    expression: &Expression,
    params: &Params,
) -> Result<Value> {
    match expression {
        Expression::Operand(Operand::Property { variable, key }) => {
            entity_property_value(storage, ids, variable, key)
        }
        Expression::Operand(Operand::DynamicProperty { variable, key }) => {
            let key = evaluate_write_expression_with_entities(storage, ids, key, params)?;
            let Value::String(key) = key else {
                return Err(Error::Validation(
                    "dynamic property keys must evaluate to strings".to_string(),
                ));
            };
            entity_property_value(storage, ids, variable, &key)
        }
        Expression::Add(left, right) => evaluate_write_arithmetic_expression_with_entities(
            storage,
            ids,
            left,
            right,
            WriteArithmeticOperator::Add,
            params,
        ),
        Expression::Subtract(left, right) => evaluate_write_arithmetic_expression_with_entities(
            storage,
            ids,
            left,
            right,
            WriteArithmeticOperator::Subtract,
            params,
        ),
        Expression::Multiply(left, right) => evaluate_write_arithmetic_expression_with_entities(
            storage,
            ids,
            left,
            right,
            WriteArithmeticOperator::Multiply,
            params,
        ),
        Expression::Divide(left, right) => evaluate_write_arithmetic_expression_with_entities(
            storage,
            ids,
            left,
            right,
            WriteArithmeticOperator::Divide,
            params,
        ),
        Expression::Modulo(left, right) => evaluate_write_arithmetic_expression_with_entities(
            storage,
            ids,
            left,
            right,
            WriteArithmeticOperator::Modulo,
            params,
        ),
        Expression::Power(left, right) => evaluate_write_arithmetic_expression_with_entities(
            storage,
            ids,
            left,
            right,
            WriteArithmeticOperator::Power,
            params,
        ),
        Expression::ToLower(expression) => evaluate_write_string_case_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            WriteStringCaseFunction::Lower,
        ),
        Expression::ToUpper(expression) => evaluate_write_string_case_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            WriteStringCaseFunction::Upper,
        ),
        Expression::ToString(expression) => evaluate_write_to_string_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToInteger(expression) => evaluate_write_to_integer_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToFloat(expression) => evaluate_write_to_float_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToBoolean(expression) => evaluate_write_to_boolean_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToStringOrNull(expression) => evaluate_write_to_string_or_null_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToIntegerOrNull(expression) => evaluate_write_to_integer_or_null_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToFloatOrNull(expression) => evaluate_write_to_float_or_null_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::ToBooleanOrNull(expression) => evaluate_write_to_boolean_or_null_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::IsEmpty(expression) => evaluate_write_is_empty_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Head(expression) => evaluate_write_head_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Last(expression) => evaluate_write_last_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Tail(expression) => evaluate_write_tail_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Range { start, end, step } => evaluate_write_range_value(
            evaluate_write_expression_with_entities(storage, ids, start, params)?,
            evaluate_write_expression_with_entities(storage, ids, end, params)?,
            step.as_ref()
                .map(|step| evaluate_write_expression_with_entities(storage, ids, step, params))
                .transpose()?,
            Some(storage),
        ),
        Expression::ListIndex { value, index } => evaluate_write_list_index_value(
            evaluate_write_expression_with_entities(storage, ids, value, params)?,
            evaluate_write_expression_with_entities(storage, ids, index, params)?,
        ),
        Expression::ListSlice { value, start, end } => evaluate_write_list_slice_value(
            evaluate_write_expression_with_entities(storage, ids, value, params)?,
            start
                .as_ref()
                .map(|start| evaluate_write_expression_with_entities(storage, ids, start, params))
                .transpose()?,
            end.as_ref()
                .map(|end| evaluate_write_expression_with_entities(storage, ids, end, params))
                .transpose()?,
        ),
        Expression::Size(expression) => evaluate_write_size_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Substring {
            value,
            start,
            length,
        } => evaluate_write_substring_value(
            evaluate_write_expression_with_entities(storage, ids, value, params)?,
            evaluate_write_expression_with_entities(storage, ids, start, params)?,
            length
                .as_ref()
                .map(|length| evaluate_write_expression_with_entities(storage, ids, length, params))
                .transpose()?,
        ),
        Expression::Replace {
            value,
            search,
            replacement,
        } => evaluate_write_replace_value(
            evaluate_write_expression_with_entities(storage, ids, value, params)?,
            evaluate_write_expression_with_entities(storage, ids, search, params)?,
            evaluate_write_expression_with_entities(storage, ids, replacement, params)?,
        ),
        Expression::Trim { mode, expression } => evaluate_write_trim_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            mode,
        ),
        Expression::Split { value, delimiter } => evaluate_write_split_value(
            evaluate_write_expression_with_entities(storage, ids, value, params)?,
            evaluate_write_expression_with_entities(storage, ids, delimiter, params)?,
        ),
        Expression::StringSlice {
            mode,
            value,
            length,
        } => evaluate_write_string_slice_value(
            evaluate_write_expression_with_entities(storage, ids, value, params)?,
            evaluate_write_expression_with_entities(storage, ids, length, params)?,
            mode,
        ),
        Expression::Reverse(expression) => evaluate_write_reverse_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::PropertyAccess(expression, key) => {
            crate::cypher::executor::expression_property(
                evaluate_write_expression_with_entities(storage, ids, expression, params)?,
                key,
            )
        }
        Expression::GraphFunction(function, expression) => {
            crate::cypher::executor::graph_function_value(
                storage,
                *function,
                evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            )
        }
        Expression::Abs(expression) => evaluate_write_abs_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Rounding { mode, expression } => evaluate_write_rounding_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            mode,
        ),
        Expression::Sign(expression) => evaluate_write_sign_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Sqrt(expression) => evaluate_write_sqrt_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Round(expression) => evaluate_write_round_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Log(expression) => evaluate_write_log_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Log10(expression) => evaluate_write_log10_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Exp(expression) => evaluate_write_exp_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::AngleConversion { mode, expression } => evaluate_write_angle_conversion_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            mode,
        ),
        Expression::Trigonometric { mode, expression } => evaluate_write_trigonometric_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
            mode,
        ),
        Expression::InverseTrigonometric { mode, expression } => {
            evaluate_write_inverse_trigonometric_value(
                evaluate_write_expression_with_entities(storage, ids, expression, params)?,
                mode,
            )
        }
        Expression::Atan2 { y, x } => evaluate_write_atan2_value(
            evaluate_write_expression_with_entities(storage, ids, y, params)?,
            evaluate_write_expression_with_entities(storage, ids, x, params)?,
        ),
        Expression::Haversin(expression) => evaluate_write_haversin_value(
            evaluate_write_expression_with_entities(storage, ids, expression, params)?,
        ),
        Expression::Pi => Ok(Value::Float(std::f64::consts::PI)),
        Expression::E => Ok(Value::Float(std::f64::consts::E)),
        Expression::List(items) => items
            .iter()
            .map(|item| evaluate_write_expression_with_entities(storage, ids, item, params))
            .collect::<Result<Vec<_>>>()
            .map(Value::List),
        Expression::ListComprehension {
            variable,
            list,
            predicate,
            projection,
        } => evaluate_write_list_comprehension_with_entities(
            storage,
            ids,
            variable,
            evaluate_write_expression_with_entities(storage, ids, list, params)?,
            predicate.as_deref(),
            projection,
            params,
        ),
        Expression::ListPredicate {
            mode,
            variable,
            list,
            predicate,
        } => evaluate_write_list_predicate_with_entities(
            storage,
            ids,
            *mode,
            variable,
            evaluate_write_expression_with_entities(storage, ids, list, params)?,
            predicate,
            params,
        ),
        Expression::Reduce {
            accumulator,
            initial,
            variable,
            list,
            expression,
        } => evaluate_write_reduce_with_entities(
            storage,
            ids,
            accumulator,
            evaluate_write_expression_with_entities(storage, ids, initial, params)?,
            variable,
            evaluate_write_expression_with_entities(storage, ids, list, params)?,
            expression,
            params,
        ),
        Expression::Map(entries) => entries
            .iter()
            .map(|(key, expression)| {
                evaluate_write_expression_with_entities(storage, ids, expression, params)
                    .map(|value| (key.clone(), value))
            })
            .collect::<Result<BTreeMap<_, _>>>()
            .map(Value::Map),
        Expression::MapProjection { variable, items } => {
            evaluate_write_map_projection(storage, ids, variable, items, params)
        }
        Expression::MapProjectionExpression { base, items } => {
            let value = evaluate_write_expression_with_entities(storage, ids, base, params)?;
            let Value::Map(mut values) = value else {
                return Err(Error::Validation(
                    "map projection requires a map, node, or relationship value".to_string(),
                ));
            };
            for item in items {
                match item {
                    crate::cypher::ast::MapProjectionItem::AllProperties => {}
                    crate::cypher::ast::MapProjectionItem::Property(key) => {
                        values.insert(key.clone(), values.get(key).cloned().unwrap_or(Value::Null));
                    }
                    crate::cypher::ast::MapProjectionItem::Variable(variable) => {
                        let value = evaluate_write_operand(
                            storage,
                            ids,
                            &Operand::Variable(variable.clone()),
                            params,
                        )?;
                        values.insert(variable.clone(), value);
                    }
                    crate::cypher::ast::MapProjectionItem::Expression { key, expression } => {
                        let value = evaluate_write_expression_with_entities(
                            storage, ids, expression, params,
                        )?;
                        values.insert(key.clone(), value);
                    }
                }
            }
            Ok(Value::Map(values))
        }
        Expression::PatternComprehension {
            pattern,
            predicate,
            projection,
        } => evaluate_write_pattern_comprehension(
            storage,
            ids,
            pattern,
            predicate.as_deref(),
            projection,
            params,
        ),
        Expression::Coalesce(items) => {
            for item in items {
                let value = evaluate_write_expression_with_entities(storage, ids, item, params)?;
                if value != Value::Null {
                    return Ok(value);
                }
            }
            Ok(Value::Null)
        }
        Expression::Case {
            alternatives,
            else_expression,
        } => {
            for alternative in alternatives {
                if evaluate_write_predicate(storage, ids, &alternative.predicate, params)? {
                    return evaluate_write_expression_with_entities(
                        storage,
                        ids,
                        &alternative.expression,
                        params,
                    );
                }
            }

            evaluate_write_expression_with_entities(storage, ids, else_expression, params)
        }
        Expression::SimpleCase {
            operand,
            alternatives,
            else_expression,
        } => {
            let operand = evaluate_write_expression_with_entities(storage, ids, operand, params)?;
            for alternative in alternatives {
                let value = evaluate_write_expression_with_entities(
                    storage,
                    ids,
                    &alternative.value,
                    params,
                )?;
                if compare_write_values(&operand, ComparisonOperator::Equal, &value) {
                    return evaluate_write_expression_with_entities(
                        storage,
                        ids,
                        &alternative.expression,
                        params,
                    );
                }
            }

            evaluate_write_expression_with_entities(storage, ids, else_expression, params)
        }
        Expression::CountSubquery(query) => {
            let row = write_entity_row(ids);
            evaluate_count_query(storage, &row, query, params).map(Value::Integer)
        }
        Expression::Predicate(predicate) => {
            evaluate_write_predicate(storage, ids, predicate, params).map(Value::Boolean)
        }
        _ => evaluate_write_expression(expression, params),
    }
}

fn evaluate_contextless_write_list_comprehension(
    variable: &str,
    list: Value,
    predicate: Option<&Predicate>,
    projection: &Expression,
    params: &Params,
) -> Result<Value> {
    let Value::List(values) = list else {
        return if list == Value::Null {
            Ok(Value::Null)
        } else {
            Err(Error::Validation(
                "list comprehension requires a list argument".to_string(),
            ))
        };
    };

    let mut output = Vec::new();
    for value in values {
        if let Some(predicate) = predicate {
            let predicate = substitute_predicate_value(predicate, variable, &value);
            if !evaluate_contextless_write_predicate(&predicate, params)? {
                continue;
            }
        }

        let projection = substitute_expression_value(projection, variable, &value);
        output.push(evaluate_write_expression(&projection, params)?);
    }

    Ok(Value::List(output))
}

fn evaluate_contextless_write_list_predicate(
    mode: crate::cypher::ast::ListPredicateMode,
    variable: &str,
    list: Value,
    predicate: &Predicate,
    params: &Params,
) -> Result<Value> {
    let Value::List(values) = list else {
        return if list == Value::Null {
            Ok(Value::Null)
        } else {
            Err(Error::Validation(
                "list predicate functions require a list argument".to_string(),
            ))
        };
    };

    let mut matches = 0usize;
    for value in &values {
        let predicate = substitute_predicate_value(predicate, variable, value);
        if evaluate_contextless_write_predicate(&predicate, params)? {
            matches += 1;
        }
    }

    Ok(Value::Boolean(write_list_predicate_result(
        mode,
        matches,
        values.len(),
    )))
}

fn evaluate_contextless_write_reduce(
    accumulator: &str,
    initial: Value,
    variable: &str,
    list: Value,
    expression: &Expression,
    params: &Params,
) -> Result<Value> {
    let Value::List(values) = list else {
        return if list == Value::Null {
            Ok(Value::Null)
        } else {
            Err(Error::Validation(
                "reduce requires a list argument".to_string(),
            ))
        };
    };

    let mut accumulator_value = initial;
    for value in values {
        let expression = substitute_expression_value(expression, accumulator, &accumulator_value);
        let expression = substitute_expression_value(&expression, variable, &value);
        accumulator_value = evaluate_write_expression(&expression, params)?;
    }

    Ok(accumulator_value)
}

fn evaluate_write_map_projection(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    variable: &str,
    items: &[crate::cypher::ast::MapProjectionItem],
    params: &Params,
) -> Result<Value> {
    let mut values = BTreeMap::new();
    for item in items {
        match item {
            crate::cypher::ast::MapProjectionItem::AllProperties => {
                values.extend(entity_properties(storage, ids, variable)?);
            }
            crate::cypher::ast::MapProjectionItem::Property(key) => {
                values.insert(
                    key.clone(),
                    entity_property_value(storage, ids, variable, key)?,
                );
            }
            crate::cypher::ast::MapProjectionItem::Variable(variable) => {
                values.insert(
                    variable.clone(),
                    evaluate_write_operand(
                        storage,
                        ids,
                        &Operand::Variable(variable.clone()),
                        params,
                    )?,
                );
            }
            crate::cypher::ast::MapProjectionItem::Expression { key, expression } => {
                values.insert(
                    key.clone(),
                    evaluate_write_expression_with_entities(storage, ids, expression, params)?,
                );
            }
        }
    }

    Ok(Value::Map(values))
}

fn evaluate_write_list_comprehension_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    variable: &str,
    list: Value,
    predicate: Option<&Predicate>,
    projection: &Expression,
    params: &Params,
) -> Result<Value> {
    let Value::List(values) = list else {
        return if list == Value::Null {
            Ok(Value::Null)
        } else {
            Err(Error::Validation(
                "list comprehension requires a list argument".to_string(),
            ))
        };
    };

    let mut output = Vec::new();
    for (index, value) in values.into_iter().enumerate() {
        if index % QUERY_CONTROL_COMPARISON_BATCH == 0 {
            storage.check_query_control()?;
        }
        if let Some(predicate) = predicate {
            let predicate = substitute_predicate_value(predicate, variable, &value);
            if !evaluate_write_predicate(storage, ids, &predicate, params)? {
                continue;
            }
        }

        let projection = substitute_expression_value(projection, variable, &value);
        output.push(evaluate_write_expression_with_entities(
            storage,
            ids,
            &projection,
            params,
        )?);
    }

    Ok(Value::List(output))
}

fn evaluate_write_pattern_comprehension(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    pattern: &Pattern,
    predicate: Option<&Predicate>,
    projection: &Expression,
    params: &Params,
) -> Result<Value> {
    if pattern.variable.is_some() || pattern.shortest_path.is_some() || pattern.chains.len() != 1 {
        return Err(Error::UnsupportedQueryFeature(
            "write pattern comprehension currently supports a single relationship pattern"
                .to_string(),
        ));
    }
    let chain = &pattern.chains[0];
    if chain.relationship.variable_length {
        return Err(Error::UnsupportedQueryFeature(
            "write pattern comprehension currently supports typed single-hop relationships"
                .to_string(),
        ));
    }

    let start_id = write_optional_node_binding(ids, pattern.start.variable.as_deref())?;
    let end_id = write_optional_node_binding(ids, chain.node.variable.as_deref())?;
    let anchor_id = start_id.or(end_id).ok_or_else(|| {
        Error::Execution("pattern comprehension is missing a bound endpoint".to_string())
    })?;

    storage.check_query_control()?;
    let relationship_ids = match (start_id.is_some(), chain.relationship.direction) {
        (true, Direction::Outgoing) | (false, Direction::Incoming) => {
            storage.outgoing_relationships(anchor_id).to_vec()
        }
        (true, Direction::Incoming) | (false, Direction::Outgoing) => {
            storage.incoming_relationships(anchor_id).to_vec()
        }
        (_, Direction::Undirected) => storage
            .outgoing_relationships(anchor_id)
            .iter()
            .chain(storage.incoming_relationships(anchor_id))
            .copied()
            .collect::<Vec<_>>(),
    };

    let mut values = Vec::new();
    for (index, relationship_id) in relationship_ids.into_iter().enumerate() {
        if index % QUERY_CONTROL_COMPARISON_BATCH == 0 {
            storage.check_query_control()?;
        }
        let relationship = storage.relationship(relationship_id).ok_or_else(|| {
            Error::Execution(format!("relationship id {relationship_id} does not exist"))
        })?;
        if !write_relationship_matches(storage, ids, relationship, &chain.relationship, params)? {
            continue;
        }

        let (candidate_start, candidate_end) = match chain.relationship.direction {
            Direction::Outgoing => (relationship.start, relationship.end),
            Direction::Incoming => (relationship.end, relationship.start),
            Direction::Undirected => {
                if start_id == Some(relationship.start) || end_id == Some(relationship.end) {
                    (relationship.start, relationship.end)
                } else {
                    (relationship.end, relationship.start)
                }
            }
        };

        if start_id.is_some_and(|node_id| node_id != candidate_start)
            || end_id.is_some_and(|node_id| node_id != candidate_end)
        {
            continue;
        }

        let mut row_ids = ids.clone();
        if let Some(variable) = &pattern.start.variable {
            row_ids
                .entry(variable.clone())
                .or_insert(EntityId::Node(candidate_start));
        }
        if let Some(variable) = &chain.relationship.variable {
            match row_ids.get(variable) {
                Some(EntityId::Relationship(bound_id)) if *bound_id == relationship_id => {}
                Some(EntityId::Relationship(_)) => continue,
                Some(EntityId::Node(_)) => continue,
                None => {
                    row_ids.insert(variable.clone(), EntityId::Relationship(relationship_id));
                }
            }
        }
        if let Some(variable) = &chain.node.variable {
            row_ids
                .entry(variable.clone())
                .or_insert(EntityId::Node(candidate_end));
        }

        let start_node = storage
            .node(candidate_start)
            .ok_or_else(|| Error::Execution(format!("node id {candidate_start} does not exist")))?;
        let end_node = storage
            .node(candidate_end)
            .ok_or_else(|| Error::Execution(format!("node id {candidate_end} does not exist")))?;
        if !write_node_matches(storage, &row_ids, start_node, &pattern.start, params)?
            || !write_node_matches(storage, &row_ids, end_node, &chain.node, params)?
        {
            continue;
        }

        if let Some(predicate) = predicate {
            if !evaluate_write_predicate(storage, &row_ids, predicate, params)? {
                continue;
            }
        }

        values.push(evaluate_write_expression_with_entities(
            storage, &row_ids, projection, params,
        )?);
    }

    Ok(Value::List(values))
}

fn evaluate_write_list_predicate_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    mode: crate::cypher::ast::ListPredicateMode,
    variable: &str,
    list: Value,
    predicate: &Predicate,
    params: &Params,
) -> Result<Value> {
    let Value::List(values) = list else {
        return if list == Value::Null {
            Ok(Value::Null)
        } else {
            Err(Error::Validation(
                "list predicate functions require a list argument".to_string(),
            ))
        };
    };

    let mut matches = 0usize;
    for (index, value) in values.iter().enumerate() {
        if index % QUERY_CONTROL_COMPARISON_BATCH == 0 {
            storage.check_query_control()?;
        }
        let predicate = substitute_predicate_value(predicate, variable, value);
        if evaluate_write_predicate(storage, ids, &predicate, params)? {
            matches += 1;
        }
    }

    Ok(Value::Boolean(write_list_predicate_result(
        mode,
        matches,
        values.len(),
    )))
}

#[allow(clippy::too_many_arguments)]
fn evaluate_write_reduce_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    accumulator: &str,
    initial: Value,
    variable: &str,
    list: Value,
    expression: &Expression,
    params: &Params,
) -> Result<Value> {
    let Value::List(values) = list else {
        return if list == Value::Null {
            Ok(Value::Null)
        } else {
            Err(Error::Validation(
                "reduce requires a list argument".to_string(),
            ))
        };
    };

    let mut accumulator_value = initial;
    for (index, value) in values.into_iter().enumerate() {
        if index % QUERY_CONTROL_COMPARISON_BATCH == 0 {
            storage.check_query_control()?;
        }
        let expression = substitute_expression_value(expression, accumulator, &accumulator_value);
        let expression = substitute_expression_value(&expression, variable, &value);
        accumulator_value =
            evaluate_write_expression_with_entities(storage, ids, &expression, params)?;
    }

    Ok(accumulator_value)
}

fn write_list_predicate_result(
    mode: crate::cypher::ast::ListPredicateMode,
    matches: usize,
    len: usize,
) -> bool {
    match mode {
        crate::cypher::ast::ListPredicateMode::All => matches == len,
        crate::cypher::ast::ListPredicateMode::Any => matches > 0,
        crate::cypher::ast::ListPredicateMode::None => matches == 0,
        crate::cypher::ast::ListPredicateMode::Single => matches == 1,
    }
}

fn evaluate_write_predicate(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    predicate: &Predicate,
    params: &Params,
) -> Result<bool> {
    match predicate {
        Predicate::Comparison {
            left,
            operator,
            right,
        } => {
            let left = evaluate_write_expression_with_entities(storage, ids, left, params)?;
            let right = evaluate_write_expression_with_entities(storage, ids, right, params)?;
            Ok(compare_write_values(&left, *operator, &right))
        }
        Predicate::In { item, list } => {
            let item = evaluate_write_expression_with_entities(storage, ids, item, params)?;
            let list = evaluate_write_expression_with_entities(storage, ids, list, params)?;
            evaluate_write_in_predicate(list, item, Some(storage))
        }
        Predicate::StringMatch {
            left,
            operator,
            right,
        } => {
            let left = evaluate_write_expression_with_entities(storage, ids, left, params)?;
            let right = evaluate_write_expression_with_entities(storage, ids, right, params)?;
            evaluate_write_string_predicate(&left, *operator, &right)
        }
        Predicate::And(left, right) => Ok(evaluate_write_predicate(storage, ids, left, params)?
            && evaluate_write_predicate(storage, ids, right, params)?),
        Predicate::Or(left, right) => Ok(evaluate_write_predicate(storage, ids, left, params)?
            || evaluate_write_predicate(storage, ids, right, params)?),
        Predicate::Xor(left, right) => Ok(evaluate_write_predicate(storage, ids, left, params)?
            ^ evaluate_write_predicate(storage, ids, right, params)?),
        Predicate::Not(inner) => Ok(!evaluate_write_predicate(storage, ids, inner, params)?),
        Predicate::Pattern(pattern) => {
            evaluate_write_pattern_predicate(storage, ids, pattern, params)
        }
        Predicate::IsNull(expression) => Ok(evaluate_write_expression_with_entities(
            storage, ids, expression, params,
        )? == Value::Null),
        Predicate::IsNotNull(expression) => Ok(evaluate_write_expression_with_entities(
            storage, ids, expression, params,
        )? != Value::Null),
        Predicate::LabelPredicate { expression, labels } => {
            let value = evaluate_write_expression_with_entities(storage, ids, expression, params)?;
            match value {
                Value::Node(node) => Ok(labels.iter().all(|label| node.labels.contains(label))),
                Value::Null => Ok(false),
                _ => Err(Error::Validation(
                    "label predicate requires a node value".to_string(),
                )),
            }
        }
        Predicate::Exists(operand) => {
            Ok(evaluate_write_operand(storage, ids, operand, params)? != Value::Null)
        }
        Predicate::ExistsSubquery(matches) => {
            evaluate_write_exists_subquery(storage, ids, matches, params)
        }
        Predicate::Boolean(expression) => {
            match evaluate_write_expression_with_entities(storage, ids, expression, params)? {
                Value::Boolean(value) => Ok(value),
                Value::Null => Ok(false),
                _ => Err(Error::Validation(
                    "bare operands must evaluate to boolean".to_string(),
                )),
            }
        }
    }
}

fn write_entity_row(ids: &BTreeMap<String, EntityId>) -> Row {
    ids.iter()
        .map(|(variable, entity)| {
            let binding = match entity {
                EntityId::Node(id) => Binding::Node(*id),
                EntityId::Relationship(id) => Binding::Relationship(*id),
            };
            (variable.clone(), binding)
        })
        .collect::<Row>()
}

fn evaluate_write_pattern_predicate(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    pattern: &Pattern,
    params: &Params,
) -> Result<bool> {
    let row = write_entity_row(ids);
    pattern_matches(storage, &row, pattern, params)
}

fn evaluate_write_exists_subquery(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    query: &Query,
    params: &Params,
) -> Result<bool> {
    let row = write_entity_row(ids);
    evaluate_exists_query(storage, &row, query, params)
}

fn write_optional_node_binding(
    ids: &BTreeMap<String, EntityId>,
    variable: Option<&str>,
) -> Result<Option<NodeId>> {
    let Some(variable) = variable else {
        return Ok(None);
    };

    match ids.get(variable) {
        Some(EntityId::Node(node_id)) => Ok(Some(*node_id)),
        Some(EntityId::Relationship(_)) => Ok(None),
        None => Ok(None),
    }
}

fn write_node_matches(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    node: &crate::graph_model::Node,
    pattern: &NodePattern,
    params: &Params,
) -> Result<bool> {
    for label in &pattern.labels {
        if controlled_position(storage, &node.labels, |node_label| node_label == label)?.is_none() {
            return Ok(false);
        }
    }

    if let Some(property_map) = &pattern.property_map {
        let value = evaluate_write_expression_with_entities(storage, ids, property_map, params)?;
        match value {
            Value::Map(expected) => {
                if expected
                    .iter()
                    .any(|(key, value)| node.properties.get(key) != Some(value))
                {
                    return Ok(false);
                }
            }
            Value::Null => return Ok(false),
            _ => {
                return Err(Error::Validation(
                    "pattern property map must evaluate to a map".to_string(),
                ))
            }
        }
    }
    write_properties_match(storage, ids, &node.properties, &pattern.properties, params)
}

fn write_relationship_matches(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    relationship: &crate::graph_model::Relationship,
    pattern: &RelationshipPattern,
    params: &Params,
) -> Result<bool> {
    if !pattern.types.is_empty()
        && controlled_position(storage, &pattern.types, |relationship_type| {
            relationship_type == &relationship.r#type
        })?
        .is_none()
    {
        return Ok(false);
    }

    if let Some(property_map) = &pattern.property_map {
        let value = evaluate_write_expression_with_entities(storage, ids, property_map, params)?;
        match value {
            Value::Map(expected) => {
                if expected
                    .iter()
                    .any(|(key, value)| relationship.properties.get(key) != Some(value))
                {
                    return Ok(false);
                }
            }
            Value::Null => return Ok(false),
            _ => {
                return Err(Error::Validation(
                    "pattern property map must evaluate to a map".to_string(),
                ))
            }
        }
    }
    write_properties_match(
        storage,
        ids,
        &relationship.properties,
        &pattern.properties,
        params,
    )
}

fn write_properties_match(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    properties: &Properties,
    predicates: &[crate::cypher::ast::PropertyPredicate],
    params: &Params,
) -> Result<bool> {
    for predicate in predicates {
        let Some(actual) = properties.get(&predicate.key) else {
            return Ok(false);
        };
        let expected =
            evaluate_write_expression_with_entities(storage, ids, &predicate.expression, params)?;
        if actual != &expected {
            return Ok(false);
        }
    }

    Ok(true)
}

fn evaluate_write_operand(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    operand: &Operand,
    params: &Params,
) -> Result<Value> {
    match operand {
        Operand::Literal(value) => Ok(value.clone()),
        Operand::Parameter(name) => params
            .get(name)
            .cloned()
            .ok_or_else(|| Error::Validation(format!("missing query parameter `{name}`"))),
        Operand::Property { variable, key } => entity_property_value(storage, ids, variable, key),
        Operand::DynamicProperty { variable, key } => {
            let key = evaluate_write_expression_with_entities(storage, ids, key, params)?;
            let Value::String(key) = key else {
                return Err(Error::Validation(
                    "dynamic property keys must evaluate to strings".to_string(),
                ));
            };
            entity_property_value(storage, ids, variable, &key)
        }
        Operand::Variable(variable) => match ids.get(variable) {
            Some(EntityId::Node(node_id)) => Ok(Value::String(
                storage
                    .node(*node_id)
                    .ok_or_else(|| Error::Execution(format!("node id {node_id} does not exist")))?
                    .external_id
                    .clone(),
            )),
            Some(EntityId::Relationship(relationship_id)) => Ok(Value::String(
                storage
                    .relationship(*relationship_id)
                    .ok_or_else(|| {
                        Error::Execution(format!(
                            "relationship id {relationship_id} does not exist"
                        ))
                    })?
                    .external_id
                    .clone(),
            )),
            None => Err(Error::Validation(format!(
                "variable `{variable}` is not bound"
            ))),
        },
    }
}

fn entity_property_value(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    variable: &str,
    key: &str,
) -> Result<Value> {
    match ids.get(variable) {
        Some(EntityId::Node(node_id)) => Ok(storage
            .node(*node_id)
            .ok_or_else(|| Error::Execution(format!("node id {node_id} does not exist")))?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
        Some(EntityId::Relationship(relationship_id)) => Ok(storage
            .relationship(*relationship_id)
            .ok_or_else(|| {
                Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?
            .properties
            .get(key)
            .cloned()
            .unwrap_or(Value::Null)),
        None => Err(Error::Validation(format!(
            "variable `{variable}` is not bound"
        ))),
    }
}

fn entity_properties(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    variable: &str,
) -> Result<Properties> {
    match ids.get(variable) {
        Some(EntityId::Node(node_id)) => Ok(storage
            .node(*node_id)
            .ok_or_else(|| Error::Execution(format!("node id {node_id} does not exist")))?
            .properties
            .clone()),
        Some(EntityId::Relationship(relationship_id)) => Ok(storage
            .relationship(*relationship_id)
            .ok_or_else(|| {
                Error::Execution(format!("relationship id {relationship_id} does not exist"))
            })?
            .properties
            .clone()),
        None => Err(Error::Validation(format!(
            "variable `{variable}` is not bound"
        ))),
    }
}

#[derive(Clone, Copy)]
enum WriteArithmeticOperator {
    Add,
    Subtract,
    Multiply,
    Divide,
    Modulo,
    Power,
}

#[derive(Clone, Copy)]
enum WriteStringCaseFunction {
    Lower,
    Upper,
}

fn evaluate_write_string_case_value(
    value: Value,
    function: WriteStringCaseFunction,
) -> Result<Value> {
    match value {
        Value::String(value) => Ok(Value::String(match function {
            WriteStringCaseFunction::Lower => value.to_lowercase(),
            WriteStringCaseFunction::Upper => value.to_uppercase(),
        })),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "string case functions require string arguments".to_string(),
        )),
    }
}

fn evaluate_write_to_string_value(value: Value) -> Result<Value> {
    match value {
        Value::String(value) => Ok(Value::String(value)),
        Value::Integer(value) => Ok(Value::String(value.to_string())),
        Value::Float(value) => Ok(Value::String(value.to_string())),
        Value::Boolean(value) => Ok(Value::String(value.to_string())),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "toString function requires a scalar argument".to_string(),
        )),
    }
}

fn evaluate_write_to_integer_value(value: Value) -> Result<Value> {
    match value {
        Value::Integer(value) => Ok(Value::Integer(value)),
        Value::Float(value) => Ok(Value::Integer(value as i64)),
        Value::String(value) => Ok(value
            .parse::<i64>()
            .map(Value::Integer)
            .unwrap_or(Value::Null)),
        Value::Boolean(value) => Ok(Value::Integer(if value { 1 } else { 0 })),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "toInteger function requires a scalar argument".to_string(),
        )),
    }
}

fn evaluate_write_to_float_value(value: Value) -> Result<Value> {
    match value {
        Value::Float(value) => Ok(Value::Float(value)),
        Value::Integer(value) => Ok(Value::Float(value as f64)),
        Value::String(value) => Ok(value
            .parse::<f64>()
            .map(Value::Float)
            .unwrap_or(Value::Null)),
        Value::Boolean(value) => Ok(Value::Float(if value { 1.0 } else { 0.0 })),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "toFloat function requires a scalar argument".to_string(),
        )),
    }
}

fn evaluate_write_to_boolean_value(value: Value) -> Result<Value> {
    match value {
        Value::Boolean(value) => Ok(Value::Boolean(value)),
        Value::Integer(value) => Ok(Value::Boolean(value != 0)),
        Value::String(value) => match value.to_ascii_lowercase().as_str() {
            "true" => Ok(Value::Boolean(true)),
            "false" => Ok(Value::Boolean(false)),
            _ => Ok(Value::Null),
        },
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "toBoolean function requires a scalar argument".to_string(),
        )),
    }
}

fn evaluate_write_to_string_or_null_value(value: Value) -> Result<Value> {
    match evaluate_write_to_string_value(value) {
        Ok(value) => Ok(value),
        Err(Error::Validation(_)) => Ok(Value::Null),
        Err(error) => Err(error),
    }
}

fn evaluate_write_to_integer_or_null_value(value: Value) -> Result<Value> {
    match evaluate_write_to_integer_value(value) {
        Ok(value) => Ok(value),
        Err(Error::Validation(_)) => Ok(Value::Null),
        Err(error) => Err(error),
    }
}

fn evaluate_write_to_float_or_null_value(value: Value) -> Result<Value> {
    match evaluate_write_to_float_value(value) {
        Ok(value) => Ok(value),
        Err(Error::Validation(_)) => Ok(Value::Null),
        Err(error) => Err(error),
    }
}

fn evaluate_write_to_boolean_or_null_value(value: Value) -> Result<Value> {
    match evaluate_write_to_boolean_value(value) {
        Ok(value) => Ok(value),
        Err(Error::Validation(_)) => Ok(Value::Null),
        Err(error) => Err(error),
    }
}

fn evaluate_write_is_empty_value(value: Value) -> Result<Value> {
    match value {
        Value::String(value) => Ok(Value::Boolean(value.is_empty())),
        Value::List(values) => Ok(Value::Boolean(values.is_empty())),
        Value::Map(values) => Ok(Value::Boolean(values.is_empty())),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "isEmpty function requires string, list, or map arguments".to_string(),
        )),
    }
}

fn evaluate_write_head_value(value: Value) -> Result<Value> {
    match value {
        Value::List(values) => Ok(values.into_iter().next().unwrap_or(Value::Null)),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "head function requires a list argument".to_string(),
        )),
    }
}

fn evaluate_write_last_value(value: Value) -> Result<Value> {
    match value {
        Value::List(values) => Ok(values.into_iter().last().unwrap_or(Value::Null)),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "last function requires a list argument".to_string(),
        )),
    }
}

fn evaluate_write_tail_value(value: Value) -> Result<Value> {
    match value {
        Value::List(values) => Ok(Value::List(values.into_iter().skip(1).collect())),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "tail function requires a list argument".to_string(),
        )),
    }
}

fn evaluate_write_range_value(
    start: Value,
    end: Value,
    step: Option<Value>,
    storage: Option<&dyn StorageInterface>,
) -> Result<Value> {
    if matches!(start, Value::Null)
        || matches!(end, Value::Null)
        || step
            .as_ref()
            .is_some_and(|step| matches!(step, Value::Null))
    {
        return Ok(Value::Null);
    }

    let Value::Integer(start) = start else {
        return Err(Error::Validation(
            "range function requires integer arguments".to_string(),
        ));
    };
    let Value::Integer(end) = end else {
        return Err(Error::Validation(
            "range function requires integer arguments".to_string(),
        ));
    };
    let step = match step {
        Some(Value::Integer(step)) => step,
        Some(_) => {
            return Err(Error::Validation(
                "range function requires integer arguments".to_string(),
            ))
        }
        None => 1,
    };
    if step == 0 {
        return Err(Error::Validation(
            "range function step cannot be zero".to_string(),
        ));
    }

    let mut values = Vec::new();
    let mut current = start;
    if step > 0 {
        while current <= end {
            if values.len() % QUERY_CONTROL_COMPARISON_BATCH == 0 {
                if let Some(storage) = storage {
                    storage.check_query_control()?;
                }
            }
            values.push(Value::Integer(current));
            let Some(next) = current.checked_add(step) else {
                break;
            };
            current = next;
        }
    } else {
        while current >= end {
            if values.len() % QUERY_CONTROL_COMPARISON_BATCH == 0 {
                if let Some(storage) = storage {
                    storage.check_query_control()?;
                }
            }
            values.push(Value::Integer(current));
            let Some(next) = current.checked_add(step) else {
                break;
            };
            current = next;
        }
    }

    Ok(Value::List(values))
}

fn evaluate_write_list_index_value(value: Value, index: Value) -> Result<Value> {
    if matches!(value, Value::Null) || matches!(index, Value::Null) {
        return Ok(Value::Null);
    }

    let Value::List(values) = value else {
        return Err(Error::Validation(
            "list index expression requires a list value".to_string(),
        ));
    };
    let Value::Integer(index) = index else {
        return Err(Error::Validation(
            "list index expression requires an integer index".to_string(),
        ));
    };

    let index = if index < 0 {
        values.len() as i64 + index
    } else {
        index
    };
    if index < 0 {
        return Ok(Value::Null);
    }

    Ok(values.get(index as usize).cloned().unwrap_or(Value::Null))
}

fn evaluate_write_list_slice_value(
    value: Value,
    start: Option<Value>,
    end: Option<Value>,
) -> Result<Value> {
    if matches!(value, Value::Null)
        || start
            .as_ref()
            .is_some_and(|start| matches!(start, Value::Null))
        || end.as_ref().is_some_and(|end| matches!(end, Value::Null))
    {
        return Ok(Value::Null);
    }

    let Value::List(values) = value else {
        return Err(Error::Validation(
            "list slice expression requires a list value".to_string(),
        ));
    };
    let start = match start {
        Some(Value::Integer(start)) => normalize_write_slice_bound(start, values.len()),
        Some(_) => {
            return Err(Error::Validation(
                "list slice expression requires integer bounds".to_string(),
            ))
        }
        None => 0,
    };
    let end = match end {
        Some(Value::Integer(end)) => normalize_write_slice_bound(end, values.len()),
        Some(_) => {
            return Err(Error::Validation(
                "list slice expression requires integer bounds".to_string(),
            ))
        }
        None => values.len(),
    };

    if start >= end {
        return Ok(Value::List(Vec::new()));
    }

    Ok(Value::List(values[start..end].to_vec()))
}

fn normalize_write_slice_bound(bound: i64, len: usize) -> usize {
    let len = len as i64;
    let bound = if bound < 0 { len + bound } else { bound };
    bound.clamp(0, len) as usize
}

fn evaluate_write_size_value(value: Value) -> Result<Value> {
    match value {
        Value::String(value) => Ok(Value::Integer(value.chars().count() as i64)),
        Value::List(values) => Ok(Value::Integer(values.len() as i64)),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "size function requires string or list arguments".to_string(),
        )),
    }
}

fn evaluate_write_substring_value(
    value: Value,
    start: Value,
    length: Option<Value>,
) -> Result<Value> {
    if matches!(value, Value::Null)
        || matches!(start, Value::Null)
        || length
            .as_ref()
            .is_some_and(|length| matches!(length, Value::Null))
    {
        return Ok(Value::Null);
    }

    let Value::String(value) = value else {
        return Err(Error::Validation(
            "substring function requires a string value".to_string(),
        ));
    };
    let Value::Integer(start) = start else {
        return Err(Error::Validation(
            "substring start must be an integer".to_string(),
        ));
    };
    if start < 0 {
        return Err(Error::Validation(
            "substring start must be non-negative".to_string(),
        ));
    }
    let length = match length {
        Some(Value::Integer(length)) if length >= 0 => Some(length as usize),
        Some(Value::Integer(_)) => {
            return Err(Error::Validation(
                "substring length must be non-negative".to_string(),
            ))
        }
        Some(_) => {
            return Err(Error::Validation(
                "substring length must be an integer".to_string(),
            ))
        }
        None => None,
    };

    let chars = value.chars().skip(start as usize);
    let substring = match length {
        Some(length) => chars.take(length).collect(),
        None => chars.collect(),
    };
    Ok(Value::String(substring))
}

fn evaluate_write_replace_value(value: Value, search: Value, replacement: Value) -> Result<Value> {
    if matches!(value, Value::Null)
        || matches!(search, Value::Null)
        || matches!(replacement, Value::Null)
    {
        return Ok(Value::Null);
    }

    let Value::String(value) = value else {
        return Err(Error::Validation(
            "replace function requires a string value".to_string(),
        ));
    };
    let Value::String(search) = search else {
        return Err(Error::Validation(
            "replace search must be a string".to_string(),
        ));
    };
    let Value::String(replacement) = replacement else {
        return Err(Error::Validation(
            "replace replacement must be a string".to_string(),
        ));
    };

    Ok(Value::String(value.replace(&search, &replacement)))
}

fn evaluate_write_trim_value(value: Value, mode: &TrimMode) -> Result<Value> {
    match value {
        Value::String(value) => Ok(Value::String(match mode {
            TrimMode::Both => value.trim().to_string(),
            TrimMode::Left => value.trim_start().to_string(),
            TrimMode::Right => value.trim_end().to_string(),
        })),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "trim functions require string arguments".to_string(),
        )),
    }
}

fn evaluate_write_split_value(value: Value, delimiter: Value) -> Result<Value> {
    if matches!(value, Value::Null) || matches!(delimiter, Value::Null) {
        return Ok(Value::Null);
    }

    let Value::String(value) = value else {
        return Err(Error::Validation(
            "split function requires a string value".to_string(),
        ));
    };
    let Value::String(delimiter) = delimiter else {
        return Err(Error::Validation(
            "split delimiter must be a string".to_string(),
        ));
    };

    Ok(Value::List(
        value
            .split(&delimiter)
            .map(|part| Value::String(part.to_string()))
            .collect(),
    ))
}

fn evaluate_write_string_slice_value(
    value: Value,
    length: Value,
    mode: &StringSliceMode,
) -> Result<Value> {
    if matches!(value, Value::Null) || matches!(length, Value::Null) {
        return Ok(Value::Null);
    }

    let Value::String(value) = value else {
        return Err(Error::Validation(
            "left and right functions require a string value".to_string(),
        ));
    };
    let Value::Integer(length) = length else {
        return Err(Error::Validation(
            "left and right length must be an integer".to_string(),
        ));
    };
    if length < 0 {
        return Err(Error::Validation(
            "left and right length must be non-negative".to_string(),
        ));
    }

    let length = length as usize;
    let value = match mode {
        StringSliceMode::Left => value.chars().take(length).collect(),
        StringSliceMode::Right => {
            let chars = value.chars().collect::<Vec<_>>();
            chars
                .iter()
                .skip(chars.len().saturating_sub(length))
                .collect()
        }
    };
    Ok(Value::String(value))
}

fn evaluate_write_reverse_value(value: Value) -> Result<Value> {
    match value {
        Value::String(value) => Ok(Value::String(value.chars().rev().collect())),
        Value::List(mut values) => {
            values.reverse();
            Ok(Value::List(values))
        }
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "reverse function requires a string or list argument".to_string(),
        )),
    }
}

fn evaluate_write_abs_value(value: Value) -> Result<Value> {
    match value {
        Value::Integer(value) => value
            .checked_abs()
            .map(Value::Integer)
            .ok_or_else(|| Error::Execution("integer abs result exceeds i64 range".to_string())),
        Value::Float(value) => Ok(Value::Float(value.abs())),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "abs function requires a numeric argument".to_string(),
        )),
    }
}

fn evaluate_write_rounding_value(value: Value, mode: &RoundingMode) -> Result<Value> {
    match value {
        Value::Integer(value) => Ok(Value::Integer(value)),
        Value::Float(value) => Ok(Value::Float(match mode {
            RoundingMode::Ceil => value.ceil(),
            RoundingMode::Floor => value.floor(),
        })),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "ceil and floor functions require numeric arguments".to_string(),
        )),
    }
}

fn evaluate_write_sign_value(value: Value) -> Result<Value> {
    match value {
        Value::Integer(value) => Ok(Value::Integer(value.signum())),
        Value::Float(value) => Ok(Value::Integer(if value > 0.0 {
            1
        } else if value < 0.0 {
            -1
        } else {
            0
        })),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "sign function requires a numeric argument".to_string(),
        )),
    }
}

fn evaluate_write_sqrt_value(value: Value) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "sqrt function requires a numeric argument".to_string(),
            ))
        }
    };

    if value < 0.0 {
        return Err(Error::Validation(
            "sqrt function requires a non-negative argument".to_string(),
        ));
    }

    Ok(Value::Float(value.sqrt()))
}

fn evaluate_write_round_value(value: Value) -> Result<Value> {
    match value {
        Value::Integer(value) => Ok(Value::Float(value as f64)),
        Value::Float(value) => Ok(Value::Float(value.round())),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "round function requires a numeric argument".to_string(),
        )),
    }
}

fn evaluate_write_log_value(value: Value) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "log function requires a numeric argument".to_string(),
            ))
        }
    };

    if value <= 0.0 {
        return Err(Error::Validation(
            "log function requires a positive argument".to_string(),
        ));
    }

    Ok(Value::Float(value.ln()))
}

fn evaluate_write_log10_value(value: Value) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "log10 function requires a numeric argument".to_string(),
            ))
        }
    };

    if value <= 0.0 {
        return Err(Error::Validation(
            "log10 function requires a positive argument".to_string(),
        ));
    }

    Ok(Value::Float(value.log10()))
}

fn evaluate_write_exp_value(value: Value) -> Result<Value> {
    match value {
        Value::Integer(value) => Ok(Value::Float((value as f64).exp())),
        Value::Float(value) => Ok(Value::Float(value.exp())),
        Value::Null => Ok(Value::Null),
        _ => Err(Error::Validation(
            "exp function requires a numeric argument".to_string(),
        )),
    }
}

fn evaluate_write_angle_conversion_value(
    value: Value,
    mode: &AngleConversionMode,
) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "degrees and radians functions require numeric arguments".to_string(),
            ))
        }
    };

    Ok(Value::Float(match mode {
        AngleConversionMode::Degrees => value.to_degrees(),
        AngleConversionMode::Radians => value.to_radians(),
    }))
}

fn evaluate_write_trigonometric_value(value: Value, mode: &TrigonometricMode) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "trigonometric functions require numeric arguments".to_string(),
            ))
        }
    };

    Ok(Value::Float(match mode {
        TrigonometricMode::Sin => value.sin(),
        TrigonometricMode::Cos => value.cos(),
        TrigonometricMode::Tan => value.tan(),
        TrigonometricMode::Cot => 1.0 / value.tan(),
    }))
}

fn evaluate_write_inverse_trigonometric_value(
    value: Value,
    mode: &InverseTrigonometricMode,
) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "inverse trigonometric functions require numeric arguments".to_string(),
            ))
        }
    };

    Ok(Value::Float(match mode {
        InverseTrigonometricMode::Acos => value.acos(),
        InverseTrigonometricMode::Asin => value.asin(),
        InverseTrigonometricMode::Atan => value.atan(),
    }))
}

fn evaluate_write_atan2_value(y: Value, x: Value) -> Result<Value> {
    if y == Value::Null || x == Value::Null {
        return Ok(Value::Null);
    }

    let y = write_numeric_argument_value(y, "atan2")?;
    let x = write_numeric_argument_value(x, "atan2")?;
    Ok(Value::Float(y.atan2(x)))
}

fn evaluate_write_haversin_value(value: Value) -> Result<Value> {
    let value = match value {
        Value::Integer(value) => value as f64,
        Value::Float(value) => value,
        Value::Null => return Ok(Value::Null),
        _ => {
            return Err(Error::Validation(
                "haversin function requires a numeric argument".to_string(),
            ))
        }
    };

    let sine = (value / 2.0).sin();
    Ok(Value::Float(sine * sine))
}

fn write_numeric_argument_value(value: Value, function: &str) -> Result<f64> {
    match value {
        Value::Integer(value) => Ok(value as f64),
        Value::Float(value) => Ok(value),
        _ => Err(Error::Validation(format!(
            "{function} function requires numeric arguments"
        ))),
    }
}

fn evaluate_write_arithmetic_expression(
    left: &Expression,
    right: &Expression,
    operator: WriteArithmeticOperator,
    params: &Params,
) -> Result<Value> {
    let left = evaluate_write_expression(left, params)?;
    let right = evaluate_write_expression(right, params)?;
    evaluate_write_arithmetic_values(&left, &right, operator)
}

fn evaluate_write_arithmetic_expression_with_entities(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    left: &Expression,
    right: &Expression,
    operator: WriteArithmeticOperator,
    params: &Params,
) -> Result<Value> {
    let left = evaluate_write_expression_with_entities(storage, ids, left, params)?;
    let right = evaluate_write_expression_with_entities(storage, ids, right, params)?;
    evaluate_write_arithmetic_values(&left, &right, operator)
}

fn compare_write_values(left: &Value, operator: ComparisonOperator, right: &Value) -> bool {
    match operator {
        ComparisonOperator::Equal => {
            left == right || numeric_write_ordering(left, right) == Some(Ordering::Equal)
        }
        ComparisonOperator::NotEqual => {
            left != right && numeric_write_ordering(left, right) != Some(Ordering::Equal)
        }
        ComparisonOperator::LessThan => {
            numeric_or_scalar_write_ordering(left, right) == Some(Ordering::Less)
        }
        ComparisonOperator::LessThanOrEqual => matches!(
            numeric_or_scalar_write_ordering(left, right),
            Some(Ordering::Less | Ordering::Equal)
        ),
        ComparisonOperator::GreaterThan => {
            numeric_or_scalar_write_ordering(left, right) == Some(Ordering::Greater)
        }
        ComparisonOperator::GreaterThanOrEqual => matches!(
            numeric_or_scalar_write_ordering(left, right),
            Some(Ordering::Greater | Ordering::Equal)
        ),
    }
}

fn evaluate_write_in_predicate(
    list: Value,
    item: Value,
    storage: Option<&dyn StorageInterface>,
) -> Result<bool> {
    let Value::List(values) = list else {
        return Err(Error::Validation(
            "IN right-hand side must be a list".to_string(),
        ));
    };

    for chunk in values.chunks(QUERY_CONTROL_COMPARISON_BATCH) {
        if let Some(storage) = storage {
            storage.check_query_control()?;
        }
        if chunk.iter().any(|value| {
            item == *value || numeric_write_ordering(&item, value) == Some(Ordering::Equal)
        }) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn evaluate_write_string_predicate(
    left: &Value,
    operator: StringOperator,
    right: &Value,
) -> Result<bool> {
    let (Value::String(left), Value::String(right)) = (left, right) else {
        return Ok(false);
    };

    Ok(match operator {
        StringOperator::StartsWith => left.starts_with(right),
        StringOperator::EndsWith => left.ends_with(right),
        StringOperator::Contains => left.contains(right),
        StringOperator::Regex => Regex::new(right)
            .map_err(|error| Error::Validation(format!("invalid regex pattern: {error}")))?
            .is_match(left),
    })
}

fn numeric_or_scalar_write_ordering(left: &Value, right: &Value) -> Option<Ordering> {
    numeric_write_ordering(left, right).or_else(|| match (left, right) {
        (Value::String(left), Value::String(right)) => Some(left.cmp(right)),
        (Value::Boolean(left), Value::Boolean(right)) => Some(left.cmp(right)),
        _ => None,
    })
}

fn numeric_write_ordering(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::Integer(left), Value::Integer(right)) => Some(left.cmp(right)),
        (Value::Integer(left), Value::Float(right)) => (*left as f64).partial_cmp(right),
        (Value::Float(left), Value::Integer(right)) => left.partial_cmp(&(*right as f64)),
        (Value::Float(left), Value::Float(right)) => left.partial_cmp(right),
        _ => None,
    }
}

fn evaluate_write_arithmetic_values(
    left: &Value,
    right: &Value,
    operator: WriteArithmeticOperator,
) -> Result<Value> {
    match (left, right, operator) {
        (Value::Integer(left), Value::Integer(right), WriteArithmeticOperator::Add) => {
            left.checked_add(*right).map(Value::Integer).ok_or_else(|| {
                Error::Execution("integer addition result exceeds i64 range".to_string())
            })
        }
        (Value::String(left), Value::String(right), WriteArithmeticOperator::Add) => {
            Ok(Value::String(format!("{left}{right}")))
        }
        (Value::List(left), Value::List(right), WriteArithmeticOperator::Add) => {
            let mut values = left.clone();
            values.extend(right.clone());
            Ok(Value::List(values))
        }
        (Value::Integer(left), Value::Integer(right), WriteArithmeticOperator::Subtract) => {
            left.checked_sub(*right).map(Value::Integer).ok_or_else(|| {
                Error::Execution("integer subtraction result exceeds i64 range".to_string())
            })
        }
        (Value::Integer(left), Value::Integer(right), WriteArithmeticOperator::Multiply) => {
            left.checked_mul(*right).map(Value::Integer).ok_or_else(|| {
                Error::Execution("integer multiplication result exceeds i64 range".to_string())
            })
        }
        (Value::Integer(_), Value::Integer(0), WriteArithmeticOperator::Divide) => {
            Err(Error::Validation("division by zero".to_string()))
        }
        (Value::Integer(left), Value::Integer(right), WriteArithmeticOperator::Divide) => {
            Ok(Value::Float(*left as f64 / *right as f64))
        }
        (Value::Integer(_), Value::Integer(0), WriteArithmeticOperator::Modulo) => {
            Err(Error::Validation("modulo by zero".to_string()))
        }
        (Value::Integer(left), Value::Integer(right), WriteArithmeticOperator::Modulo) => {
            Ok(Value::Integer(left % right))
        }
        (Value::Integer(left), Value::Integer(right), WriteArithmeticOperator::Power)
            if *right >= 0 && u32::try_from(*right).is_ok() =>
        {
            left.checked_pow(*right as u32)
                .map(Value::Integer)
                .ok_or_else(|| {
                    Error::Execution("integer exponentiation result exceeds i64 range".to_string())
                })
        }
        (Value::Integer(left), Value::Float(right), operator) => {
            evaluate_write_float_arithmetic(*left as f64, *right, operator)
        }
        (Value::Float(left), Value::Integer(right), operator) => {
            evaluate_write_float_arithmetic(*left, *right as f64, operator)
        }
        (Value::Float(left), Value::Float(right), operator) => {
            evaluate_write_float_arithmetic(*left, *right, operator)
        }
        _ => Err(Error::Validation(
            "arithmetic operators require numeric operands".to_string(),
        )),
    }
}

fn evaluate_write_float_arithmetic(
    left: f64,
    right: f64,
    operator: WriteArithmeticOperator,
) -> Result<Value> {
    match operator {
        WriteArithmeticOperator::Add => Ok(Value::Float(left + right)),
        WriteArithmeticOperator::Subtract => Ok(Value::Float(left - right)),
        WriteArithmeticOperator::Multiply => Ok(Value::Float(left * right)),
        WriteArithmeticOperator::Divide if right == 0.0 => {
            Err(Error::Validation("division by zero".to_string()))
        }
        WriteArithmeticOperator::Divide => Ok(Value::Float(left / right)),
        WriteArithmeticOperator::Modulo if right == 0.0 => {
            Err(Error::Validation("modulo by zero".to_string()))
        }
        WriteArithmeticOperator::Modulo => Ok(Value::Float(left % right)),
        WriteArithmeticOperator::Power => Ok(Value::Float(left.powf(right))),
    }
}

fn create_returns(
    returns: &ReturnProjection,
    created_variable: Option<&str>,
) -> Result<Vec<ReturnItem>> {
    match returns {
        ReturnProjection::Items(items) => {
            if items
                .iter()
                .any(|item| matches!(item.expression, ReturnExpression::Star))
            {
                let variable = created_variable.ok_or_else(|| {
                    Error::Validation("CREATE RETURN * requires a node variable".to_string())
                })?;
                Ok(vec![ReturnItem {
                    expression: ReturnExpression::Variable(variable.to_string()),
                    alias: None,
                }])
            } else {
                Ok(items.clone())
            }
        }
        ReturnProjection::Star => {
            let variable = created_variable.ok_or_else(|| {
                Error::Validation("CREATE RETURN * requires a node variable".to_string())
            })?;
            Ok(vec![ReturnItem {
                expression: ReturnExpression::Variable(variable.to_string()),
                alias: None,
            }])
        }
    }
}

fn create_relationship_returns(
    returns: &ReturnProjection,
    path_variable: Option<&str>,
    relationship_variables: &[String],
) -> Result<Vec<ReturnItem>> {
    match returns {
        ReturnProjection::Items(items) => {
            if items
                .iter()
                .any(|item| matches!(item.expression, ReturnExpression::Star))
            {
                create_relationship_returns(
                    &ReturnProjection::Star,
                    path_variable,
                    relationship_variables,
                )
            } else {
                Ok(items.clone())
            }
        }
        ReturnProjection::Star => {
            if path_variable.is_none() && relationship_variables.is_empty() {
                return Err(Error::Validation(
                    "CREATE relationship RETURN * requires a relationship variable".to_string(),
                ));
            }

            let mut items = Vec::new();
            if let Some(variable) = path_variable {
                items.push(ReturnItem {
                    expression: ReturnExpression::Variable(variable.to_string()),
                    alias: None,
                });
            }
            items.extend(relationship_variables.iter().map(|variable| ReturnItem {
                expression: ReturnExpression::Variable(variable.clone()),
                alias: None,
            }));
            Ok(items)
        }
    }
}

fn project_created_relationships_item(
    storage: &dyn StorageInterface,
    created: &CreatedRelationshipRow,
    item: &ReturnItem,
    params: &Params,
) -> Result<Value> {
    storage.check_query_control()?;
    match &item.expression {
        ReturnExpression::Variable(variable)
            if created
                .path
                .as_ref()
                .is_some_and(|path| path.variable == *variable) =>
        {
            created_path_value(
                storage,
                created.path.as_ref().expect("checked path variable"),
            )
        }
        ReturnExpression::Variable(variable)
        | ReturnExpression::Property { variable, .. }
        | ReturnExpression::Type(variable)
        | ReturnExpression::Properties(variable)
        | ReturnExpression::Keys(variable)
        | ReturnExpression::ElementId(variable) => {
            let relationship_id =
                created
                    .relationships
                    .get(variable)
                    .copied()
                    .ok_or_else(|| {
                        Error::Validation(
                            "CREATE relationship RETURN can only reference created relationships"
                                .to_string(),
                        )
                    })?;
            project_created_relationship_item(
                storage,
                relationship_id,
                Some(variable),
                item,
                params,
            )
        }
        ReturnExpression::Length(variable)
            if created
                .path
                .as_ref()
                .is_some_and(|path| path.variable == *variable) =>
        {
            Ok(Value::Integer(
                created
                    .path
                    .as_ref()
                    .expect("checked path variable")
                    .relationships
                    .len() as i64,
            ))
        }
        ReturnExpression::Nodes(variable)
            if created
                .path
                .as_ref()
                .is_some_and(|path| path.variable == *variable) =>
        {
            created_path_nodes_value(
                storage,
                created.path.as_ref().expect("checked path variable"),
            )
        }
        ReturnExpression::Relationships(variable)
            if created
                .path
                .as_ref()
                .is_some_and(|path| path.variable == *variable) =>
        {
            created_path_relationships_value(
                storage,
                created.path.as_ref().expect("checked path variable"),
            )
        }
        ReturnExpression::Scalar(expression) => {
            evaluate_create_return_expression(storage, expression, params)
        }
        ReturnExpression::Star => Err(Error::Execution(
            "CREATE relationship RETURN * should be expanded before projection".to_string(),
        )),
        _ => Err(Error::Validation(
            "CREATE relationship RETURN can only reference created relationships".to_string(),
        )),
    }
}

fn created_path_value(storage: &dyn StorageInterface, path: &CreatedPath) -> Result<Value> {
    let Value::List(nodes) = created_path_nodes_value(storage, path)? else {
        unreachable!("created_path_nodes_value always returns Value::List")
    };
    let nodes = nodes
        .into_iter()
        .map(|value| {
            let Value::Node(node) = value else {
                unreachable!("created_path_nodes_value only returns node values")
            };
            node
        })
        .collect::<Vec<_>>();
    let Value::List(relationships) = created_path_relationships_value(storage, path)? else {
        unreachable!("created_path_relationships_value always returns Value::List")
    };
    let relationships = relationships
        .into_iter()
        .map(|value| {
            let Value::Relationship(relationship) = value else {
                unreachable!("created_path_relationships_value only returns relationship values")
            };
            relationship
        })
        .collect::<Vec<_>>();

    Ok(Value::Path(crate::PathValue {
        nodes,
        relationships,
    }))
}

fn created_path_nodes_value(storage: &dyn StorageInterface, path: &CreatedPath) -> Result<Value> {
    let mut nodes = Vec::with_capacity(path.nodes.len());
    for (index, node_id) in path.nodes.iter().enumerate() {
        if index % QUERY_CONTROL_COMPARISON_BATCH == 0 {
            storage.check_query_control()?;
        }
        let node = storage
            .node(*node_id)
            .ok_or_else(|| Error::Execution("created path node is missing".to_string()))?;
        nodes.push(Value::Node(crate::NodeValue::stored(
            *node_id as u64,
            node.external_id.clone(),
            node.labels.clone(),
            node.properties.clone(),
        )));
    }
    Ok(Value::List(nodes))
}

fn created_path_relationships_value(
    storage: &dyn StorageInterface,
    path: &CreatedPath,
) -> Result<Value> {
    let mut relationships = Vec::with_capacity(path.relationships.len());
    for (index, relationship_id) in path.relationships.iter().enumerate() {
        if index % QUERY_CONTROL_COMPARISON_BATCH == 0 {
            storage.check_query_control()?;
        }
        relationships.push(Value::Relationship(relationship_value(
            storage,
            *relationship_id,
        )?));
    }
    Ok(Value::List(relationships))
}

fn project_created_item(
    storage: &dyn StorageInterface,
    node_id: NodeId,
    created_variable: Option<&str>,
    item: &ReturnItem,
    params: &Params,
) -> Result<Value> {
    storage.check_query_control()?;
    match &item.expression {
        ReturnExpression::Variable(variable) if Some(variable.as_str()) == created_variable => {
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("created node is missing".to_string()))?;
            Ok(Value::Node(crate::NodeValue::stored(
                node_id as u64,
                node.external_id.clone(),
                node.labels.clone(),
                node.properties.clone(),
            )))
        }
        ReturnExpression::Property { variable, key }
            if Some(variable.as_str()) == created_variable =>
        {
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("created node is missing".to_string()))?;
            Ok(node.properties.get(key).cloned().unwrap_or(Value::Null))
        }
        ReturnExpression::Labels(variable) if Some(variable.as_str()) == created_variable => {
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("created node is missing".to_string()))?;
            Ok(Value::List(
                node.labels.iter().cloned().map(Value::String).collect(),
            ))
        }
        ReturnExpression::Properties(variable) if Some(variable.as_str()) == created_variable => {
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("created node is missing".to_string()))?;
            Ok(Value::Map(node.properties.clone()))
        }
        ReturnExpression::Keys(variable) if Some(variable.as_str()) == created_variable => {
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("created node is missing".to_string()))?;
            Ok(Value::List(
                node.properties.keys().cloned().map(Value::String).collect(),
            ))
        }
        ReturnExpression::ElementId(variable) if Some(variable.as_str()) == created_variable => {
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("created node is missing".to_string()))?;
            Ok(Value::String(node.external_id.clone()))
        }
        ReturnExpression::Scalar(expression) => {
            if let Some(variable) = created_variable {
                let ids = BTreeMap::from([(variable.to_string(), EntityId::Node(node_id))]);
                evaluate_write_expression_with_entities(storage, &ids, expression, params)
            } else {
                evaluate_create_return_expression(storage, expression, params)
            }
        }
        ReturnExpression::Star => Err(Error::Execution(
            "CREATE RETURN * should be expanded before projection".to_string(),
        )),
        _ => Err(Error::Validation(
            "CREATE RETURN can only reference the created node".to_string(),
        )),
    }
}

fn project_created_relationship_item(
    storage: &dyn StorageInterface,
    relationship_id: RelationshipId,
    created_variable: Option<&str>,
    item: &ReturnItem,
    params: &Params,
) -> Result<Value> {
    storage.check_query_control()?;
    let relationship = storage
        .relationship(relationship_id)
        .ok_or_else(|| Error::Execution("created relationship is missing".to_string()))?;

    match &item.expression {
        ReturnExpression::Variable(variable) if Some(variable.as_str()) == created_variable => {
            let start = storage.node(relationship.start).ok_or_else(|| {
                Error::Execution("relationship start node is missing".to_string())
            })?;
            let end = storage
                .node(relationship.end)
                .ok_or_else(|| Error::Execution("relationship end node is missing".to_string()))?;
            Ok(Value::Relationship(crate::RelationshipValue::stored(
                relationship_id as u64,
                relationship.start as u64,
                relationship.end as u64,
                relationship.external_id.clone(),
                start.external_id.clone(),
                end.external_id.clone(),
                relationship.r#type.clone(),
                relationship.properties.clone(),
            )))
        }
        ReturnExpression::Property { variable, key }
            if Some(variable.as_str()) == created_variable =>
        {
            Ok(relationship
                .properties
                .get(key)
                .cloned()
                .unwrap_or(Value::Null))
        }
        ReturnExpression::Type(variable) if Some(variable.as_str()) == created_variable => {
            Ok(Value::String(relationship.r#type.clone()))
        }
        ReturnExpression::Properties(variable) if Some(variable.as_str()) == created_variable => {
            Ok(Value::Map(relationship.properties.clone()))
        }
        ReturnExpression::Keys(variable) if Some(variable.as_str()) == created_variable => {
            Ok(Value::List(
                relationship
                    .properties
                    .keys()
                    .cloned()
                    .map(Value::String)
                    .collect(),
            ))
        }
        ReturnExpression::ElementId(variable) if Some(variable.as_str()) == created_variable => {
            Ok(Value::String(relationship.external_id.clone()))
        }
        ReturnExpression::Scalar(expression) => {
            evaluate_create_return_expression(storage, expression, params)
        }
        ReturnExpression::Star => Err(Error::Execution(
            "CREATE relationship RETURN * should be expanded before projection".to_string(),
        )),
        _ => Err(Error::Validation(
            "CREATE relationship RETURN can only reference the created relationship".to_string(),
        )),
    }
}

fn set_returns(
    returns: &ReturnProjection,
    target_variables: &BTreeSet<String>,
) -> Result<Vec<ReturnItem>> {
    match returns {
        ReturnProjection::Items(items) => Ok(items.clone()),
        ReturnProjection::Star => Ok(target_variables
            .iter()
            .map(|variable| ReturnItem {
                expression: ReturnExpression::Variable(variable.clone()),
                alias: None,
            })
            .collect()),
    }
}

fn project_set_item(
    storage: &dyn StorageInterface,
    ids: &BTreeMap<String, EntityId>,
    item: &ReturnItem,
    params: &Params,
) -> Result<Value> {
    storage.check_query_control()?;
    match &item.expression {
        ReturnExpression::Variable(variable) => match set_entity_id(ids, variable)? {
            EntityId::Node(node_id) => {
                let node = storage
                    .node(node_id)
                    .ok_or_else(|| Error::Execution("updated node is missing".to_string()))?;
                Ok(Value::Node(crate::NodeValue::stored(
                    node_id as u64,
                    node.external_id.clone(),
                    node.labels.clone(),
                    node.properties.clone(),
                )))
            }
            EntityId::Relationship(relationship_id) => {
                relationship_value(storage, relationship_id).map(Value::Relationship)
            }
        },
        ReturnExpression::Property { variable, key } => match set_entity_id(ids, variable)? {
            EntityId::Node(node_id) => {
                let node = storage
                    .node(node_id)
                    .ok_or_else(|| Error::Execution("updated node is missing".to_string()))?;
                Ok(node.properties.get(key).cloned().unwrap_or(Value::Null))
            }
            EntityId::Relationship(relationship_id) => {
                let relationship = storage.relationship(relationship_id).ok_or_else(|| {
                    Error::Execution("updated relationship is missing".to_string())
                })?;
                Ok(relationship
                    .properties
                    .get(key)
                    .cloned()
                    .unwrap_or(Value::Null))
            }
        },
        ReturnExpression::Labels(variable) => {
            let EntityId::Node(node_id) = set_entity_id(ids, variable)? else {
                return Err(Error::Validation(
                    "labels() requires a node binding".to_string(),
                ));
            };
            let node = storage
                .node(node_id)
                .ok_or_else(|| Error::Execution("updated node is missing".to_string()))?;
            Ok(Value::List(
                node.labels.iter().cloned().map(Value::String).collect(),
            ))
        }
        ReturnExpression::Keys(variable) => {
            let properties = match set_entity_id(ids, variable)? {
                EntityId::Node(node_id) => {
                    let node = storage
                        .node(node_id)
                        .ok_or_else(|| Error::Execution("updated node is missing".to_string()))?;
                    &node.properties
                }
                EntityId::Relationship(relationship_id) => {
                    let relationship = storage.relationship(relationship_id).ok_or_else(|| {
                        Error::Execution("updated relationship is missing".to_string())
                    })?;
                    &relationship.properties
                }
            };
            Ok(Value::List(
                properties.keys().cloned().map(Value::String).collect(),
            ))
        }
        ReturnExpression::Properties(variable) => {
            let properties = match set_entity_id(ids, variable)? {
                EntityId::Node(node_id) => {
                    let node = storage
                        .node(node_id)
                        .ok_or_else(|| Error::Execution("updated node is missing".to_string()))?;
                    node.properties.clone()
                }
                EntityId::Relationship(relationship_id) => {
                    let relationship = storage.relationship(relationship_id).ok_or_else(|| {
                        Error::Execution("updated relationship is missing".to_string())
                    })?;
                    relationship.properties.clone()
                }
            };
            Ok(Value::Map(properties))
        }
        ReturnExpression::ElementId(variable) => {
            let external_id = match set_entity_id(ids, variable)? {
                EntityId::Node(node_id) => {
                    let node = storage
                        .node(node_id)
                        .ok_or_else(|| Error::Execution("updated node is missing".to_string()))?;
                    node.external_id.clone()
                }
                EntityId::Relationship(relationship_id) => {
                    let relationship = storage.relationship(relationship_id).ok_or_else(|| {
                        Error::Execution("updated relationship is missing".to_string())
                    })?;
                    relationship.external_id.clone()
                }
            };
            Ok(Value::String(external_id))
        }
        ReturnExpression::Type(variable) => {
            let EntityId::Relationship(relationship_id) = set_entity_id(ids, variable)? else {
                return Err(Error::Validation(
                    "type() requires a relationship binding".to_string(),
                ));
            };
            let relationship = storage
                .relationship(relationship_id)
                .ok_or_else(|| Error::Execution("updated relationship is missing".to_string()))?;
            Ok(Value::String(relationship.r#type.clone()))
        }
        ReturnExpression::Scalar(expression) => {
            evaluate_write_expression_with_entities(storage, ids, expression, params)
        }
        ReturnExpression::Star => Err(Error::Execution(
            "SET RETURN * should be expanded before projection".to_string(),
        )),
        _ => Err(Error::Validation(
            "SET RETURN currently supports updated node variables and properties".to_string(),
        )),
    }
}

fn show_schema_rows(
    metadata: &crate::storage_interface::SchemaMetadata,
    show: &ShowCommand,
) -> QueryResult {
    use crate::storage_interface::{SchemaDescriptor, SchemaEntityType};

    fn schema_values(schema: &SchemaDescriptor) -> [Value; 3] {
        let entity = match schema.entity_type {
            SchemaEntityType::Node => "NODE",
            SchemaEntityType::Relationship => "RELATIONSHIP",
        };
        let list = |names: &[String]| {
            if names.is_empty() {
                Value::Null
            } else {
                Value::List(names.iter().cloned().map(Value::String).collect())
            }
        };
        [
            Value::String(entity.to_owned()),
            list(&schema.entity_tokens),
            list(&schema.property_keys),
        ]
    }

    let mut columns = vec![
        "id".to_owned(),
        "name".to_owned(),
        "state".to_owned(),
        "populationPercent".to_owned(),
        "type".to_owned(),
        "entityType".to_owned(),
        "labelsOrTypes".to_owned(),
        "properties".to_owned(),
    ];
    let mut rows = Vec::new();
    let filter = show.filter.as_ref();
    if matches!(show.source, AdminCommand::ShowIndexes) {
        columns.extend(
            [
                "indexProvider",
                "owningConstraint",
                "lastRead",
                "readCount",
                "trackedSince",
                "options",
                "failureMessage",
                "createStatement",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        let mut indexes = metadata.indexes.iter().collect::<Vec<_>>();
        indexes.sort_by(|left, right| left.name.cmp(&right.name));
        for index in indexes {
            if matches!(filter, Some(ShowFilter::IndexType(kind)) if index.index_type != *kind) {
                continue;
            }
            let constraint = index.owning_constraint.and_then(|id| {
                metadata
                    .constraints
                    .iter()
                    .find(|constraint| constraint.id == id)
            });
            let mut values = vec![
                Value::Integer(index.id as i64),
                Value::String(index.name.clone()),
                Value::String("ONLINE".to_owned()),
                Value::Float(100.0),
                Value::String(index.index_type.clone()),
            ];
            values.extend(schema_values(&index.schema));
            values.push(Value::String(index.provider.clone()));
            values.push(constraint.map_or(Value::Null, |rule| Value::String(rule.name.clone())));
            values.push(Value::Null);
            values.push(Value::Integer(0));
            values.push(Value::Null);
            values.push(Value::Map(BTreeMap::new()));
            values.push(Value::Null);
            values.push(Value::String(format!(
                "CREATE {}INDEX `{}` FOR ({})",
                if index.index_type == "RANGE" {
                    "RANGE "
                } else {
                    ""
                },
                index.name,
                index
                    .schema
                    .entity_tokens
                    .first()
                    .cloned()
                    .unwrap_or_default()
            )));
            rows.push(Record { values });
        }
    } else {
        columns.extend(
            [
                "enforcedLabel",
                "classification",
                "ownedIndex",
                "propertyType",
                "options",
                "createStatement",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        let legacy = show
            .projection
            .options
            .cypher_version
            .as_deref()
            .is_some_and(|version| version.split('.').next() != Some("25"));
        let mut constraints = metadata.constraints.iter().collect::<Vec<_>>();
        constraints.sort_by(|left, right| left.name.cmp(&right.name));
        for constraint in constraints {
            if let Some(ShowFilter::ConstraintType { kind, entity }) = filter {
                if constraint.constraint_type != *kind
                    || entity.is_some_and(|entity| entity != constraint.schema.entity_type)
                {
                    continue;
                }
            }
            let owned_index = constraint
                .owned_index
                .and_then(|id| metadata.indexes.iter().find(|index| index.id == id));
            let label = constraint
                .required_label
                .as_ref()
                .or(constraint.endpoint_label.as_ref());
            let mut values = vec![
                Value::Integer(constraint.id as i64),
                Value::String(constraint.name.clone()),
                Value::String("ONLINE".to_owned()),
                Value::Float(100.0),
                Value::String(show_constraint_type(constraint, legacy)),
            ];
            values.extend(schema_values(&constraint.schema));
            values.push(label.map_or(Value::Null, |label| Value::String(label.clone())));
            values.push(Value::String(
                constraint.graph_type_dependence.to_ascii_lowercase(),
            ));
            values.push(owned_index.map_or(Value::Null, |index| Value::String(index.name.clone())));
            values.push(if constraint.property_types.is_empty() {
                Value::Null
            } else {
                Value::String(constraint.property_types.join(" | "))
            });
            values.push(Value::Map(BTreeMap::new()));
            values.push(Value::String(format!(
                "CREATE CONSTRAINT `{}`",
                constraint.name
            )));
            rows.push(Record { values });
        }
    }
    QueryResult { columns, rows }
}

fn show_constraint_type(
    constraint: &crate::storage_interface::SchemaConstraintDescriptor,
    legacy: bool,
) -> String {
    use crate::storage_interface::SchemaEntityType;

    let entity = match constraint.schema.entity_type {
        SchemaEntityType::Node => "NODE",
        SchemaEntityType::Relationship => "RELATIONSHIP",
    };
    match constraint.constraint_type.as_str() {
        "UNIQUE" if legacy && constraint.schema.entity_type == SchemaEntityType::Node => {
            "UNIQUENESS".to_owned()
        }
        "UNIQUE" if legacy => "RELATIONSHIP_UNIQUENESS".to_owned(),
        "UNIQUE" => format!("{entity}_PROPERTY_UNIQUENESS"),
        "UNIQUE_EXISTS" => format!("{entity}_KEY"),
        "EXISTS" => format!("{entity}_PROPERTY_EXISTENCE"),
        "PROPERTY_TYPE" => format!("{entity}_PROPERTY_TYPE"),
        "RELATIONSHIP_ENDPOINT_LABEL" if constraint.endpoint_type.as_deref() == Some("START") => {
            "RELATIONSHIP_SOURCE_LABEL".to_owned()
        }
        "RELATIONSHIP_ENDPOINT_LABEL" => "RELATIONSHIP_TARGET_LABEL".to_owned(),
        other => other.to_owned(),
    }
}

fn next_transaction_id() -> Result<u64> {
    NEXT_TRANSACTION_ID
        .try_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, |id| {
            id.checked_add(1)
        })
        .map_err(|_| Error::Execution("transaction identifier space exhausted".to_owned()))
}

fn plan_has_row_update(plan: &crate::cypher::planner::Plan) -> bool {
    plan.update.is_some()
        || plan.next_segments.iter().any(plan_has_row_update)
        || plan
            .when_branches
            .iter()
            .any(|branch| plan_has_row_update(&branch.plan))
}

fn transaction_positive_option(
    name: &str,
    literal: Option<u64>,
    parameter: Option<&str>,
    default: u64,
    params: &Params,
) -> Result<usize> {
    let value = if let Some(parameter) = parameter {
        match params.get(parameter) {
            Some(Value::Integer(value)) if *value > 0 => *value as u64,
            _ => {
                return Err(Error::Validation(format!(
                    "transaction {name} parameter `{parameter}` must be a positive integer"
                )));
            }
        }
    } else {
        literal.unwrap_or(default)
    };
    usize::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| Error::Validation(format!("transaction {name} exceeds the supported range")))
}

#[derive(Clone, Copy)]
struct TransactionFailurePolicy {
    fallback: TransactionErrorFallback,
    retry: Duration,
}

impl TransactionFailurePolicy {
    fn resolve(
        mode: Option<&TransactionErrorMode>,
        storage: &dyn StorageInterface,
        params: &Params,
    ) -> Result<Self> {
        let (fallback, retry) = match mode {
            None | Some(TransactionErrorMode::Fail) => {
                (TransactionErrorFallback::Fail, Duration::ZERO)
            }
            Some(TransactionErrorMode::Continue) => {
                (TransactionErrorFallback::Continue, Duration::ZERO)
            }
            Some(TransactionErrorMode::Break) => (TransactionErrorFallback::Break, Duration::ZERO),
            Some(TransactionErrorMode::Retry { seconds, fallback }) => {
                let duration = if let Some(seconds) = seconds {
                    let value = evaluate_row_expression(storage, &Row::new(), seconds, params)?;
                    let seconds = match value {
                        Value::Integer(value) => value as f64,
                        Value::Float(value) => value,
                        _ => f64::NAN,
                    };
                    Duration::try_from_secs_f64(seconds).map_err(|_| {
                        Error::Validation(
                            "transaction retry duration must be a non-negative number".to_owned(),
                        )
                    })?
                } else {
                    Duration::from_secs(30)
                };
                (*fallback, duration)
            }
        };
        Ok(Self { fallback, retry })
    }

    fn run<T>(self, mut operation: impl FnMut() -> Result<T>) -> Result<T> {
        let start = Instant::now();
        let mut backoff = Duration::from_millis(2);
        loop {
            let result = operation();
            if !matches!(
                result,
                Err(Error::Transaction(TransactionErrorKind::Conflict))
            ) {
                return result;
            }
            let remaining = self.retry.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                return result;
            }
            std::thread::sleep(backoff.min(remaining));
            if start.elapsed() >= self.retry {
                return result;
            }
            backoff = (backoff * 2).min(Duration::from_millis(100));
        }
    }
}

struct TransactionBatchResult {
    rows: Vec<Vec<Row>>,
    id: Option<u64>,
}

fn invoke_transaction_body(
    batch: &[Row],
    imports: &[String],
    mut execute: impl FnMut(Row) -> Result<Vec<Row>>,
) -> Result<Vec<Vec<Row>>> {
    batch
        .iter()
        .map(|row| {
            let imported = imports
                .iter()
                .map(|name| {
                    (
                        name.clone(),
                        row.get(name).cloned().unwrap_or(Binding::Null),
                    )
                })
                .collect::<Row>();
            execute(imported)
        })
        .collect()
}

fn append_transaction_batch(
    output: &mut Vec<Row>,
    batch: Vec<Row>,
    result: Option<Result<TransactionBatchResult>>,
    columns: &[String],
    status_column: Option<&str>,
    fallback: TransactionErrorFallback,
    stopped: &mut bool,
) -> Result<()> {
    match result {
        Some(Ok(result)) => {
            let status = status_column.map(|name| {
                (
                    name.to_owned(),
                    transaction_status_value(true, true, result.id, None),
                )
            });
            for (mut outer, inner) in batch.into_iter().zip(result.rows) {
                if let Some((name, value)) = &status {
                    outer.insert(name.clone(), Binding::Value(value.clone()));
                }
                if columns.is_empty() {
                    output.push(outer);
                } else {
                    for inner_row in inner {
                        let mut merged = outer.clone();
                        merged.extend(inner_row);
                        output.push(merged);
                    }
                }
            }
        }
        failed => {
            let started = failed.is_some();
            let error_message = match failed {
                Some(Err(error)) => {
                    if fallback == TransactionErrorFallback::Fail
                        || matches!(
                            error,
                            Error::Transaction(
                                TransactionErrorKind::Cancelled
                                    | TransactionErrorKind::TimedOut
                                    | TransactionErrorKind::ResourceLimit
                                    | TransactionErrorKind::StoragePoisoned
                            )
                        )
                    {
                        return Err(error);
                    }
                    if fallback == TransactionErrorFallback::Break {
                        *stopped = true;
                    }
                    Some(error.to_string())
                }
                None => None,
                Some(Ok(_)) => unreachable!("successful batch matched above"),
            };
            let status = status_column.map(|name| {
                (
                    name.to_owned(),
                    transaction_status_value(started, false, None, error_message),
                )
            });
            for mut outer in batch {
                outer.extend(columns.iter().map(|name| (name.clone(), Binding::Null)));
                if let Some((name, value)) = &status {
                    outer.insert(name.clone(), Binding::Value(value.clone()));
                }
                output.push(outer);
            }
        }
    }
    Ok(())
}

fn transaction_batch_waves(
    batches: &[Vec<Row>],
    concurrency: usize,
    disjoint: Option<&TransactionDisjoint>,
    imports: &Option<Vec<String>>,
    storage: &dyn StorageInterface,
    params: &Params,
) -> Result<Vec<Vec<Vec<Row>>>> {
    let expressions = match disjoint {
        Some(TransactionDisjoint::Expressions(expressions)) => expressions.clone(),
        Some(TransactionDisjoint::Auto) => imports
            .as_ref()
            .map(|names| {
                names
                    .iter()
                    .map(|name| Expression::Operand(Operand::Variable(name.clone())))
                    .collect()
            })
            .unwrap_or_default(),
        _ => Vec::new(),
    };
    if expressions.is_empty() {
        return Ok(batches
            .chunks(concurrency)
            .map(|wave| wave.to_vec())
            .collect());
    }

    let mut pending = Vec::with_capacity(batches.len());
    for batch in batches {
        let mut keys = BTreeSet::new();
        for row in batch {
            storage.check_query_control()?;
            for expression in &expressions {
                let value = evaluate_row_expression(storage, row, expression, params)?;
                keys.insert(TransactionResourceKey::from(value));
            }
        }
        pending.push((batch, keys));
    }
    let mut waves = Vec::new();
    while !pending.is_empty() {
        let mut wave = Vec::new();
        let mut earlier_keys = BTreeSet::new();
        pending.retain(|(batch, keys)| {
            if wave.len() == concurrency {
                return true;
            }
            let ready = earlier_keys.is_disjoint(keys);
            // An earlier deferred batch has precedence over later batches
            // with the same resource key.
            earlier_keys.extend(keys.iter().cloned());
            if ready {
                wave.push((*batch).clone());
            }
            !ready
        });
        waves.push(wave);
    }
    Ok(waves)
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
enum TransactionResourceKey {
    Null,
    Boolean(bool),
    Integer(i64),
    Float(u64),
    String(String),
    List(Vec<Self>),
    Map(BTreeMap<String, Self>),
    Node(String),
    Relationship(String),
    Path(Vec<String>, Vec<String>),
}

impl From<Value> for TransactionResourceKey {
    fn from(value: Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Boolean(value) => Self::Boolean(value),
            Value::Integer(value) => Self::Integer(value),
            Value::Float(value) => {
                let integer = value as i64;
                if value.is_nan() {
                    Self::Float(f64::NAN.to_bits())
                } else if value < -(i64::MIN as f64) && integer as f64 == value {
                    Self::Integer(integer)
                } else {
                    Self::Float(value.to_bits())
                }
            }
            Value::String(value) => Self::String(value),
            Value::List(values) => Self::List(values.into_iter().map(Self::from).collect()),
            Value::Map(values) => Self::Map(
                values
                    .into_iter()
                    .map(|(key, value)| (key, Self::from(value)))
                    .collect(),
            ),
            Value::Node(node) => Self::Node(node.id),
            Value::Relationship(relationship) => Self::Relationship(relationship.id),
            Value::Path(path) => Self::Path(
                path.nodes.into_iter().map(|node| node.id).collect(),
                path.relationships
                    .into_iter()
                    .map(|relationship| relationship.id)
                    .collect(),
            ),
        }
    }
}

fn transaction_status_value(
    started: bool,
    committed: bool,
    transaction_id: Option<u64>,
    error_message: Option<String>,
) -> Value {
    Value::Map(BTreeMap::from([
        ("started".to_owned(), Value::Boolean(started)),
        ("committed".to_owned(), Value::Boolean(committed)),
        (
            "transactionId".to_owned(),
            transaction_id.map_or(Value::Null, |id| {
                Value::String(format!("neo4j-transaction-{id}"))
            }),
        ),
        (
            "errorMessage".to_owned(),
            error_message.map_or(Value::Null, Value::String),
        ),
    ]))
}

fn explain_statement(statement: Statement, options: &QueryOptions) -> Result<QueryResult> {
    let mut summary = match statement {
        Statement::Single(query) => plan_summary(&plan(query)?),
        Statement::Sequence(statements) => {
            let mut result = QueryResult {
                columns: Vec::new(),
                rows: Vec::new(),
            };
            for (statement, options) in statements {
                result = explain_statement(statement, &options)?;
            }
            return Ok(result);
        }
        Statement::WriteSequence(statements) => {
            return Ok(QueryResult {
                columns: vec!["plan".to_owned()],
                rows: vec![Record {
                    values: vec![Value::Map(BTreeMap::from([
                        (
                            "operator".to_owned(),
                            Value::String("WRITE_SEQUENCE".to_owned()),
                        ),
                        (
                            "statementCount".to_owned(),
                            Value::Integer(statements.len() as i64),
                        ),
                    ]))],
                }],
            });
        }
        write => {
            let (operator, projection) = match &write {
                Statement::Create(write) => ("CREATE", Some(&write.returns)),
                Statement::CreateRelationship(write) => ("CREATE", Some(&write.returns)),
                Statement::Insert(write) => ("INSERT", Some(&write.returns)),
                Statement::InsertRelationship(write) => ("INSERT", Some(&write.returns)),
                Statement::Replace(write) => ("REPLACE", Some(&write.returns)),
                Statement::ReplaceMatchedNode(write) => ("REPLACE", Some(&write.returns)),
                Statement::ReplaceMatchedRelationship(write) => ("REPLACE", Some(&write.returns)),
                Statement::ReplaceRelationship(write) => ("REPLACE", Some(&write.returns)),
                Statement::Set(write) => ("SET", Some(&write.returns)),
                Statement::Foreach(write) => ("FOREACH", Some(&write.returns)),
                Statement::Delete(write) => (
                    if write.detach {
                        "DETACH DELETE"
                    } else {
                        "DELETE"
                    },
                    None,
                ),
                Statement::Remove(write) => ("REMOVE", Some(&write.returns)),
                Statement::Merge(
                    MergeStatement::Node { returns, .. }
                    | MergeStatement::Relationship { returns, .. },
                ) => ("MERGE", Some(returns)),
                Statement::Single(_) | Statement::Sequence(_) => {
                    unreachable!("query matched above")
                }
                Statement::WriteSequence(_) => {
                    unreachable!("write sequence matched above")
                }
            };
            let columns = match projection {
                Some(ReturnProjection::Star) => vec![Value::String("*".to_owned())],
                Some(ReturnProjection::Items(items)) => items
                    .iter()
                    .map(|item| Value::String(crate::cypher::planner::return_column(item)))
                    .collect(),
                None => Vec::new(),
            };
            BTreeMap::from([
                ("operator".to_owned(), Value::String(operator.to_owned())),
                ("returnColumns".to_owned(), Value::List(columns)),
            ])
        }
    };
    summary.insert(
        "cypherVersion".to_owned(),
        options
            .cypher_version
            .as_ref()
            .map_or(Value::Null, |version| Value::String(version.clone())),
    );
    summary.insert(
        "settings".to_owned(),
        Value::Map(
            options
                .settings
                .iter()
                .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                .collect(),
        ),
    );
    Ok(QueryResult {
        columns: vec!["plan".to_owned()],
        rows: vec![Record {
            values: vec![Value::Map(summary)],
        }],
    })
}

fn plan_summary(plan: &crate::cypher::planner::Plan) -> BTreeMap<String, Value> {
    let mut summary = BTreeMap::from([
        (
            "boundVariables".to_owned(),
            Value::List(
                plan.bound_variables
                    .iter()
                    .cloned()
                    .map(Value::String)
                    .collect(),
            ),
        ),
        (
            "returnColumns".to_owned(),
            Value::List(
                plan_output_columns(plan)
                    .into_iter()
                    .map(Value::String)
                    .collect(),
            ),
        ),
        (
            "matchCount".to_owned(),
            Value::Integer(plan.extra_matches.len() as i64),
        ),
        (
            "unwindCount".to_owned(),
            Value::Integer(plan.unwinds.len() as i64),
        ),
        (
            "procedureCallCount".to_owned(),
            Value::Integer(plan.procedure_calls.len() as i64),
        ),
        (
            "nextSegmentCount".to_owned(),
            Value::Integer(plan.next_segments.len() as i64),
        ),
        (
            "transactionSubqueryCount".to_owned(),
            Value::Integer(plan.transaction_subqueries.len() as i64),
        ),
    ]);
    if !plan.union_parts.is_empty() {
        let mut branches = vec![Value::Map(summary.clone())];
        branches.extend(plan.union_parts.iter().map(|part| {
            let mut arm = plan_summary(&part.plan);
            arm.insert("unionAll".to_owned(), Value::Boolean(part.all));
            Value::Map(arm)
        }));
        summary.insert("operator".to_owned(), Value::String("UNION".to_owned()));
        summary.insert("branches".to_owned(), Value::List(branches));
    }
    summary
}

fn set_entity_id(ids: &BTreeMap<String, EntityId>, variable: &str) -> Result<EntityId> {
    ids.get(variable)
        .copied()
        .ok_or_else(|| Error::Validation(format!("SET RETURN variable `{variable}` is not bound")))
}

fn relationship_value(
    storage: &dyn StorageInterface,
    relationship_id: RelationshipId,
) -> Result<crate::RelationshipValue> {
    let relationship = storage
        .relationship(relationship_id)
        .ok_or_else(|| Error::Execution("relationship is missing".to_string()))?;
    let start = storage
        .node(relationship.start)
        .ok_or_else(|| Error::Execution("relationship start node is missing".to_string()))?;
    let end = storage
        .node(relationship.end)
        .ok_or_else(|| Error::Execution("relationship end node is missing".to_string()))?;
    Ok(crate::RelationshipValue::stored(
        relationship_id as u64,
        relationship.start as u64,
        relationship.end as u64,
        relationship.external_id.clone(),
        start.external_id.clone(),
        end.external_id.clone(),
        relationship.r#type.clone(),
        relationship.properties.clone(),
    ))
}

fn evaluate_create_return_expression(
    storage: &dyn StorageInterface,
    expression: &Expression,
    params: &Params,
) -> Result<Value> {
    evaluate_write_expression_with_entities(storage, &BTreeMap::new(), expression, params)
}

fn create_return_column(item: &ReturnItem) -> String {
    item.alias
        .clone()
        .unwrap_or_else(|| match &item.expression {
            ReturnExpression::Variable(variable) => variable.clone(),
            ReturnExpression::Property { variable, key } => format!("{variable}.{key}"),
            ReturnExpression::Scalar(Expression::Literal(value))
            | ReturnExpression::Scalar(Expression::Operand(Operand::Literal(value))) => {
                format!("{value:?}")
            }
            _ => "expr".to_string(),
        })
}

#[allow(dead_code)]
fn deduplicate_rows(storage: &dyn StorageInterface, rows: &mut Vec<Record>) -> Result<()> {
    let mut seen = Vec::<Record>::new();
    let mut distinct = Vec::with_capacity(rows.len());
    for row in rows.drain(..) {
        storage.check_query_control()?;
        if controlled_position(storage, &seen, |seen_row| seen_row == &row)?.is_none() {
            seen.push(row.clone());
            distinct.push(row);
        }
    }
    *rows = distinct;
    Ok(())
}

fn query_from_matches(matches: Vec<MatchClause>, returns: ReturnProjection) -> Result<Query> {
    let first_match = matches
        .first()
        .cloned()
        .ok_or_else(|| Error::Parse("write statement is missing MATCH".to_string()))?;
    Ok(Query {
        options: crate::cypher::ast::QueryOptions::default(),
        graph_selection: None,
        finish: false,
        next: false,
        next_segments: Vec::new(),
        union_parts: Vec::new(),
        when: false,
        when_branches: Vec::new(),
        update: None,
        transaction_subqueries: Vec::new(),
        schema_commands: Vec::new(),
        admin_commands: Vec::new(),
        has_initial_match: true,
        optional_match: first_match.optional_match,
        pattern: first_match.pattern.clone(),
        patterns: first_match.patterns,
        predicate: first_match.predicate,
        extra_matches: matches.into_iter().skip(1).collect(),
        unwinds: Vec::new(),
        load_csv: Vec::new(),
        start: Vec::new(),
        post_unwind_matches: Vec::new(),
        procedure_calls: Vec::new(),
        post_procedure_unwinds: Vec::new(),
        post_procedure_matches: Vec::new(),
        with: None,
        with_predicate: None,
        with_order_by: Vec::new(),
        with_skip: None,
        with_limit: None,
        post_with_unwinds: Vec::new(),
        post_with_matches: Vec::new(),
        post_with_procedure_calls: Vec::new(),
        post_with_procedure_unwinds: Vec::new(),
        post_with_procedure_matches: Vec::new(),
        post_with_with: None,
        post_with_with_predicate: None,
        post_with_with_order_by: Vec::new(),
        post_with_with_skip: None,
        post_with_with_limit: None,
        post_with_with_unwinds: Vec::new(),
        post_with_with_matches: Vec::new(),
        post_with_with_procedure_calls: Vec::new(),
        post_with_with_procedure_unwinds: Vec::new(),
        post_with_with_procedure_matches: Vec::new(),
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
        distinct: false,
        returns,
        implicit_return: false,
        order_by: Vec::new(),
        skip: None,
        limit: None,
    })
}
