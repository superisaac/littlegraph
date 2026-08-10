use std::path::PathBuf;
use std::time::Duration;

use littlegraph_core::{
    CancellationToken as CoreCancellationToken, Error as CoreError, Graph, Params,
    QueryResult as CoreQueryResult, Transaction, TransactionErrorKind, TransactionOptions,
};
use tokio::sync::{mpsc, oneshot};

use crate::message::Metadata;
use crate::packstream::PackValue;
use crate::state::{EngineFailure, QueryEngine, QueryResult};
use crate::value::{core_to_pack, parameters_to_core};
use crate::BoltLimits;

const DATABASE_UNAVAILABLE: &str = "Neo.TransientError.General.DatabaseUnavailable";
const INTERNAL_ERROR: &str = "Neo.DatabaseError.General.UnknownError";
const INVALID_ARGUMENT: &str = "Neo.ClientError.Statement.ArgumentError";
const RESOURCE_LIMIT: &str = "Neo.TransientError.General.MemoryPoolOutOfMemoryError";
const SECURITY_FORBIDDEN: &str = "Neo.ClientError.Security.Forbidden";

type UnitReply = oneshot::Sender<Result<(), EngineFailure>>;
type QueryReply = oneshot::Sender<Result<QueryResult, EngineFailure>>;

enum DatabaseCommand {
    Begin {
        options: TransactionOptions,
        reply: UnitReply,
    },
    Run {
        query: String,
        parameters: Params,
        options: TransactionOptions,
        reply: QueryReply,
    },
    FinishAutoCommit(UnitReply),
    Commit(UnitReply),
    Rollback(UnitReply),
    Reset(UnitReply),
}

pub(crate) struct DatabaseEngine {
    commands: mpsc::Sender<DatabaseCommand>,
    default_transaction_timeout: Duration,
    max_transaction_workspace_bytes: usize,
    max_transaction_records: usize,
    max_transaction_journal_bytes: u64,
    max_query_memory_bytes: usize,
    cancellation: CoreCancellationToken,
    read_only: bool,
}

impl DatabaseEngine {
    pub(crate) async fn open(
        database_path: PathBuf,
        limits: &BoltLimits,
    ) -> Result<Self, EngineFailure> {
        let (commands, receiver) = mpsc::channel(limits.database_command_capacity);
        let (startup_tx, startup_rx) = oneshot::channel();
        let max_retained_rows = limits.max_retained_rows;
        let max_retained_bytes = limits.max_retained_bytes;
        tokio::task::spawn_blocking(move || {
            let graph = Graph::open_neo4j_writable(database_path).map_err(map_core_error);
            match graph {
                Ok(graph) => {
                    let _ = startup_tx.send(Ok(()));
                    worker_loop(graph, receiver, max_retained_rows, max_retained_bytes);
                }
                Err(error) => {
                    let _ = startup_tx.send(Err(error));
                }
            }
        });
        startup_rx.await.map_err(|_| worker_stopped())??;
        Ok(Self {
            commands,
            default_transaction_timeout: limits.transaction_timeout,
            max_transaction_workspace_bytes: limits.max_transaction_workspace_bytes,
            max_transaction_records: limits.max_transaction_records,
            max_transaction_journal_bytes: limits.max_transaction_journal_bytes,
            max_query_memory_bytes: limits.max_query_memory_bytes,
            cancellation: CoreCancellationToken::new(),
            read_only: false,
        })
    }

    fn transaction_options(&self, metadata: &Metadata) -> TransactionOptions {
        let timeout = metadata
            .get("tx_timeout")
            .and_then(|value| match value {
                PackValue::Integer(milliseconds) => u64::try_from(*milliseconds).ok(),
                _ => None,
            })
            .map(Duration::from_millis)
            .unwrap_or(self.default_transaction_timeout)
            .min(self.default_transaction_timeout);
        TransactionOptions {
            read_only: self.read_only,
            timeout: Some(timeout),
            max_workspace_bytes: Some(self.max_transaction_workspace_bytes),
            max_records: Some(self.max_transaction_records),
            max_journal_bytes: Some(self.max_transaction_journal_bytes),
            max_query_memory_bytes: Some(self.max_query_memory_bytes),
            cancellation_token: Some(self.cancellation.clone()),
            ..TransactionOptions::default()
        }
    }

    async fn send_unit(
        &self,
        command: impl FnOnce(UnitReply) -> DatabaseCommand,
    ) -> Result<(), EngineFailure> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(command(reply_tx))
            .await
            .map_err(|_| worker_stopped())?;
        reply_rx.await.map_err(|_| worker_stopped())?
    }
}

impl QueryEngine for DatabaseEngine {
    fn cancel(&self) {
        self.cancellation.cancel();
    }

    fn set_read_only(&mut self, read_only: bool) {
        self.read_only = read_only;
    }

    async fn begin(&mut self, metadata: &Metadata) -> Result<(), EngineFailure> {
        let options = self.transaction_options(metadata);
        self.send_unit(|reply| DatabaseCommand::Begin { options, reply })
            .await
    }

    async fn run(
        &mut self,
        query: &str,
        parameters: &Metadata,
        metadata: &Metadata,
        _explicit_transaction: bool,
    ) -> Result<QueryResult, EngineFailure> {
        let parameters = parameters_to_core(parameters)
            .map_err(|error| EngineFailure::new(INVALID_ARGUMENT, error.to_string()))?;
        let options = self.transaction_options(metadata);
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(DatabaseCommand::Run {
                query: query.to_owned(),
                parameters,
                options,
                reply: reply_tx,
            })
            .await
            .map_err(|_| worker_stopped())?;
        reply_rx.await.map_err(|_| worker_stopped())?
    }

    async fn finish_auto_commit(&mut self) -> Result<(), EngineFailure> {
        self.send_unit(DatabaseCommand::FinishAutoCommit).await
    }

    async fn commit(&mut self) -> Result<(), EngineFailure> {
        self.send_unit(DatabaseCommand::Commit).await
    }

    async fn rollback(&mut self) -> Result<(), EngineFailure> {
        self.send_unit(DatabaseCommand::Rollback).await
    }

    async fn reset(&mut self) -> Result<(), EngineFailure> {
        self.send_unit(DatabaseCommand::Reset).await
    }
}

fn worker_loop(
    mut graph: Graph,
    mut commands: mpsc::Receiver<DatabaseCommand>,
    max_retained_rows: usize,
    max_retained_bytes: usize,
) {
    while let Some(command) = commands.blocking_recv() {
        match command {
            DatabaseCommand::Begin { options, reply } => {
                match graph.transaction_with_options(options) {
                    Ok(transaction) => {
                        let _ = reply.send(Ok(()));
                        explicit_transaction_loop(
                            transaction,
                            &mut commands,
                            max_retained_rows,
                            max_retained_bytes,
                        );
                    }
                    Err(error) => {
                        let _ = reply.send(Err(map_core_error(error)));
                    }
                }
            }
            DatabaseCommand::Run {
                query,
                parameters,
                options,
                reply,
            } => match graph.transaction_with_options(options) {
                Ok(mut transaction) => match transaction.query(&query, parameters) {
                    Ok(result) => {
                        match convert_result(result, max_retained_rows, max_retained_bytes) {
                            Ok(result) => {
                                if reply.send(Ok(result)).is_ok() {
                                    auto_commit_loop(transaction, &mut commands);
                                }
                            }
                            Err(error) => {
                                let _ = reply.send(Err(error));
                            }
                        }
                    }
                    Err(error) => {
                        let _ = reply.send(Err(map_core_error(error)));
                    }
                },
                Err(error) => {
                    let _ = reply.send(Err(map_core_error(error)));
                }
            },
            DatabaseCommand::Reset(reply) => {
                let _ = reply.send(Ok(()));
            }
            command => reply_invalid_state(command, "no transaction is active"),
        }
    }
}

fn explicit_transaction_loop(
    mut transaction: Transaction<'_>,
    commands: &mut mpsc::Receiver<DatabaseCommand>,
    max_retained_rows: usize,
    max_retained_bytes: usize,
) {
    while let Some(command) = commands.blocking_recv() {
        match command {
            DatabaseCommand::Run {
                query,
                parameters,
                reply,
                ..
            } => {
                let result = transaction
                    .query(&query, parameters)
                    .map_err(map_core_error)
                    .and_then(|result| {
                        convert_result(result, max_retained_rows, max_retained_bytes)
                    });
                let _ = reply.send(result);
            }
            DatabaseCommand::Commit(reply) => {
                let result = transaction.commit().map_err(map_core_error);
                let _ = reply.send(result);
                return;
            }
            DatabaseCommand::Rollback(reply) | DatabaseCommand::Reset(reply) => {
                let result = transaction.rollback().map_err(map_core_error);
                let _ = reply.send(result);
                return;
            }
            command => reply_invalid_state(command, "an explicit transaction is active"),
        }
    }
}

fn auto_commit_loop(transaction: Transaction<'_>, commands: &mut mpsc::Receiver<DatabaseCommand>) {
    let Some(command) = commands.blocking_recv() else {
        return;
    };
    match command {
        DatabaseCommand::FinishAutoCommit(reply) => {
            let result = transaction.commit().map_err(map_core_error);
            let _ = reply.send(result);
        }
        DatabaseCommand::Reset(reply) | DatabaseCommand::Rollback(reply) => {
            let result = transaction.rollback().map_err(map_core_error);
            let _ = reply.send(result);
        }
        command => reply_invalid_state(command, "an auto-commit result is active"),
    }
}

fn reply_invalid_state(command: DatabaseCommand, message: &str) {
    let failure = || EngineFailure::new("Neo.ClientError.Request.Invalid", message);
    match command {
        DatabaseCommand::Begin { reply, .. }
        | DatabaseCommand::FinishAutoCommit(reply)
        | DatabaseCommand::Commit(reply)
        | DatabaseCommand::Rollback(reply)
        | DatabaseCommand::Reset(reply) => {
            let _ = reply.send(Err(failure()));
        }
        DatabaseCommand::Run { reply, .. } => {
            let _ = reply.send(Err(failure()));
        }
    }
}

fn convert_result(
    result: CoreQueryResult,
    max_rows: usize,
    max_bytes: usize,
) -> Result<QueryResult, EngineFailure> {
    if result.rows.len() > max_rows {
        return Err(EngineFailure::new(
            RESOURCE_LIMIT,
            "query result exceeds the retained row limit",
        ));
    }
    let mut retained_bytes = result
        .columns
        .iter()
        .try_fold(0_usize, |bytes, column| bytes.checked_add(column.len()))
        .ok_or_else(result_too_large)?;
    let mut rows = Vec::with_capacity(result.rows.len());
    for record in result.rows {
        let mut row = Vec::with_capacity(record.values.len());
        for value in record.values {
            let value = core_to_pack(&value)
                .map_err(|error| EngineFailure::new(INTERNAL_ERROR, error.to_string()))?;
            retained_bytes = retained_bytes
                .checked_add(estimated_pack_bytes(&value).ok_or_else(result_too_large)?)
                .ok_or_else(result_too_large)?;
            if retained_bytes > max_bytes {
                return Err(result_too_large());
            }
            row.push(value);
        }
        rows.push(row);
    }
    Ok(QueryResult {
        fields: result.columns,
        rows,
        retained_bytes,
    })
}

fn estimated_pack_bytes(value: &PackValue) -> Option<usize> {
    match value {
        PackValue::Null | PackValue::Boolean(_) => Some(1),
        PackValue::Integer(_) | PackValue::Float(_) => Some(9),
        PackValue::Bytes(value) => value.len().checked_add(5),
        PackValue::String(value) => value.len().checked_add(5),
        PackValue::List(values) => estimated_collection_bytes(values.iter()),
        PackValue::Map(values) => {
            let mut bytes = 5_usize;
            for (key, value) in values {
                bytes = bytes.checked_add(key.len().checked_add(5)?)?;
                bytes = bytes.checked_add(estimated_pack_bytes(value)?)?;
            }
            Some(bytes)
        }
        PackValue::Structure { fields, .. } => estimated_collection_bytes(fields.iter()),
    }
}

fn estimated_collection_bytes<'a>(
    mut values: impl Iterator<Item = &'a PackValue>,
) -> Option<usize> {
    values.try_fold(5_usize, |bytes, value| {
        bytes.checked_add(estimated_pack_bytes(value)?)
    })
}

fn result_too_large() -> EngineFailure {
    EngineFailure::new(
        RESOURCE_LIMIT,
        "query result exceeds the retained byte limit",
    )
}

fn worker_stopped() -> EngineFailure {
    EngineFailure::new(DATABASE_UNAVAILABLE, "database worker is unavailable")
}

fn map_core_error(error: CoreError) -> EngineFailure {
    let code = match &error {
        CoreError::Parse(_) => "Neo.ClientError.Statement.SyntaxError",
        CoreError::Validation(_)
        | CoreError::InvalidGraphReference(_)
        | CoreError::InvalidProcedureCall { .. }
        | CoreError::DataLoad(_) => INVALID_ARGUMENT,
        CoreError::UnsupportedQueryFeature(_)
        | CoreError::UnsupportedWriteQuery(_)
        | CoreError::DeferredProcedure { .. }
        | CoreError::UnsupportedProcedureMode { .. } => {
            "Neo.ClientError.Statement.UnsupportedFeature"
        }
        CoreError::UnknownProcedure { .. } => "Neo.ClientError.Procedure.ProcedureNotFound",
        CoreError::Transaction(TransactionErrorKind::TimedOut) => {
            "Neo.TransientError.Transaction.TransactionTimedOut"
        }
        CoreError::Transaction(TransactionErrorKind::Cancelled) => {
            "Neo.ClientError.Transaction.Terminated"
        }
        CoreError::Transaction(TransactionErrorKind::Conflict) => {
            "Neo.TransientError.Transaction.Outdated"
        }
        CoreError::Transaction(TransactionErrorKind::ResourceLimit) => RESOURCE_LIMIT,
        CoreError::Transaction(TransactionErrorKind::RollbackOnly) => {
            "Neo.ClientError.Transaction.TransactionMarkedAsFailed"
        }
        CoreError::AccessMode => SECURITY_FORBIDDEN,
        CoreError::Transaction(_) => "Neo.ClientError.Transaction.InvalidState",
        CoreError::Neo4jStore(_) | CoreError::Io(_) => DATABASE_UNAVAILABLE,
        CoreError::Execution(_) | CoreError::Console(_) | CoreError::Json(_) => INTERNAL_ERROR,
        _ => INTERNAL_ERROR,
    };
    let message = if matches!(error, CoreError::AccessMode) {
        "Permission denied.".to_owned()
    } else if matches!(error, CoreError::Neo4jStore(_) | CoreError::Io(_)) {
        "database storage is unavailable".to_owned()
    } else {
        error.to_string()
    };
    EngineFailure::new(code, message)
}

#[cfg(test)]
mod tests {
    use littlegraph_core::Neo4jStorage;

    use super::*;

    async fn engine() -> (tempfile::TempDir, DatabaseEngine) {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let engine = DatabaseEngine::open(directory.path().to_path_buf(), &BoltLimits::default())
            .await
            .unwrap();
        (directory, engine)
    }

    #[tokio::test]
    async fn auto_commit_is_retained_until_stream_completion() {
        let (_directory, mut engine) = engine().await;
        let result = engine
            .run(
                "CREATE (n:Person {name: 'Alice'}) RETURN n.name",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.rows, [vec![PackValue::String("Alice".into())]]);
        engine.finish_auto_commit().await.unwrap();

        let result = engine
            .run(
                "MATCH (n:Person) RETURN n.name",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.rows.len(), 1);
        engine.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_rollback_discards_writes() {
        let (_directory, mut engine) = engine().await;
        engine.begin(&Metadata::new()).await.unwrap();
        engine
            .run(
                "CREATE (n:Person {name: 'Bob'}) RETURN n.name",
                &Metadata::new(),
                &Metadata::new(),
                true,
            )
            .await
            .unwrap();
        engine.rollback().await.unwrap();

        let result = engine
            .run(
                "MATCH (n:Person) RETURN n.name",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
        engine.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn read_only_engine_allows_reads_and_rejects_writes() {
        let (_directory, mut engine) = engine().await;
        engine.set_read_only(true);

        let result = engine
            .run(
                "RETURN 1 AS value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.rows, [vec![PackValue::Integer(1)]]);
        engine.finish_auto_commit().await.unwrap();

        let failure = engine
            .run(
                "CREATE (:Person)",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap_err();
        assert_eq!(failure.code, SECURITY_FORBIDDEN);
        assert_eq!(failure.message, "Permission denied.");

        engine.begin(&Metadata::new()).await.unwrap();
        let failure = engine
            .run("CREATE (:Person)", &Metadata::new(), &Metadata::new(), true)
            .await
            .unwrap_err();
        assert_eq!(failure.code, SECURITY_FORBIDDEN);
        engine.rollback().await.unwrap();

        engine.set_read_only(false);
        engine
            .run(
                "CREATE (:Person)",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        engine.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn retained_result_limit_rolls_back_and_reset_recovers() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let limits = BoltLimits {
            max_retained_rows: 1,
            ..BoltLimits::default()
        };
        let mut engine = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();

        let error = engine
            .run(
                "UNWIND [1, 2] AS value RETURN value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, RESOURCE_LIMIT);
        engine.reset().await.unwrap();

        let result = engine
            .run(
                "RETURN 1 AS value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.rows, [vec![PackValue::Integer(1)]]);
        engine.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn query_memory_limit_maps_to_resource_failure() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let limits = BoltLimits {
            max_query_memory_bytes: 1,
            ..BoltLimits::default()
        };
        let mut engine = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();

        let failure = engine
            .run(
                "CALL db.schema.visualization()",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap_err();
        assert_eq!(failure.code, RESOURCE_LIMIT);
    }

    #[tokio::test]
    async fn unsupported_byte_array_parameter_is_recoverable() {
        let (_directory, mut engine) = engine().await;
        let parameters = Metadata::from([("value".into(), PackValue::Bytes(vec![1, 2, 3]))]);
        let failure = engine
            .run("RETURN $value", &parameters, &Metadata::new(), false)
            .await
            .unwrap_err();
        assert_eq!(failure.code, INVALID_ARGUMENT);
        assert!(failure.message.contains("parameters.value"));

        engine.reset().await.unwrap();
        let result = engine
            .run(
                "RETURN 1 AS value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert_eq!(result.rows, [vec![PackValue::Integer(1)]]);
        engine.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn transaction_workspace_limit_maps_to_resource_failure() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let limits = BoltLimits {
            max_transaction_workspace_bytes: 1,
            ..BoltLimits::default()
        };
        let mut engine = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();

        let failure = engine.begin(&Metadata::new()).await.unwrap_err();
        assert_eq!(failure.code, RESOURCE_LIMIT);
    }

    #[tokio::test]
    async fn transaction_record_limit_rolls_back_and_recovers() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let limits = BoltLimits {
            max_transaction_records: 1,
            ..BoltLimits::default()
        };
        let mut engine = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();

        let failure = engine
            .run(
                "CREATE (:OverRecordBudget {value: 1})",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap_err();
        assert_eq!(failure.code, RESOURCE_LIMIT);
        engine.reset().await.unwrap();

        let result = engine
            .run(
                "MATCH (n:OverRecordBudget) RETURN n.value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
        engine.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn transaction_journal_limit_fails_commit_without_publication() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let limits = BoltLimits {
            max_transaction_journal_bytes: 1,
            ..BoltLimits::default()
        };
        let mut engine = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();

        engine
            .run(
                "CREATE (:OverJournalBudget {value: 1})",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        let failure = engine.finish_auto_commit().await.unwrap_err();
        assert_eq!(failure.code, RESOURCE_LIMIT);
        engine.reset().await.unwrap();

        let result = engine
            .run(
                "MATCH (n:OverJournalBudget) RETURN n.value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
        engine.finish_auto_commit().await.unwrap();
        assert!(!directory.path().join(".littlegraph-write-journal").exists());
        assert!(!directory
            .path()
            .join(".littlegraph-write-journal.tmp")
            .exists());
    }

    #[tokio::test]
    async fn concurrent_explicit_commits_report_mvcc_conflict() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let limits = BoltLimits::default();
        let mut setup = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();
        setup
            .run(
                "CREATE (:ConflictPair {value: 0})",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        setup.finish_auto_commit().await.unwrap();

        let mut first = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();
        let mut second = DatabaseEngine::open(directory.path().to_path_buf(), &limits)
            .await
            .unwrap();
        first.begin(&Metadata::new()).await.unwrap();
        second.begin(&Metadata::new()).await.unwrap();
        first
            .run(
                "MATCH (n:ConflictPair) SET n.value = 1 RETURN n.value",
                &Metadata::new(),
                &Metadata::new(),
                true,
            )
            .await
            .unwrap();
        second
            .run(
                "MATCH (n:ConflictPair) SET n.value = 2 RETURN n.value",
                &Metadata::new(),
                &Metadata::new(),
                true,
            )
            .await
            .unwrap();

        first.commit().await.unwrap();
        let failure = second.commit().await.unwrap_err();
        assert_eq!(failure.code, "Neo.TransientError.Transaction.Outdated");
    }

    #[tokio::test]
    async fn closing_session_rolls_back_explicit_transaction() {
        let (directory, engine) = engine().await;
        let mut session = crate::state::Session::new(
            engine,
            "bolt-rollback-test",
            "localhost:7687",
            Some("neo4j".into()),
            Duration::from_secs(30),
        );
        session
            .handle(crate::message::RequestMessage::Hello(
                crate::message::HelloMessage {
                    user_agent: "test/1".into(),
                    bolt_agent: std::collections::BTreeMap::from([(
                        "product".into(),
                        "test/1".into(),
                    )]),
                    metadata: Metadata::new(),
                },
            ))
            .await;
        session
            .handle(crate::message::RequestMessage::Logon(
                std::collections::BTreeMap::from([(
                    "scheme".into(),
                    PackValue::String("none".into()),
                )]),
            ))
            .await;
        session
            .handle(crate::message::RequestMessage::Begin(Metadata::new()))
            .await;
        session
            .handle(crate::message::RequestMessage::Run(
                crate::message::RunMessage {
                    query: "CREATE (:DisconnectedWrite {value: 1})".into(),
                    parameters: Metadata::new(),
                    metadata: Metadata::new(),
                },
            ))
            .await;
        session.close().await;

        let mut verifier =
            DatabaseEngine::open(directory.path().to_path_buf(), &BoltLimits::default())
                .await
                .unwrap();
        let result = verifier
            .run(
                "MATCH (n:DisconnectedWrite) RETURN n.value",
                &Metadata::new(),
                &Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
        verifier.finish_auto_commit().await.unwrap();
    }
}
