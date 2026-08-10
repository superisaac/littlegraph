use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use crate::message::{Metadata, RequestMessage, ResponseMessage, RunMessage, StreamMessage};
use crate::packstream::PackValue;
use crate::BoltAuth;

const INVALID_REQUEST: &str = "Neo.ClientError.Request.Invalid";
const SECURITY_UNAUTHORIZED: &str = "Neo.ClientError.Security.Unauthorized";
const RESOURCE_LIMIT: &str = "Neo.TransientError.General.MemoryPoolOutOfMemoryError";

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct QueryResult {
    pub fields: Vec<String>,
    pub rows: Vec<Vec<PackValue>>,
    pub retained_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EngineFailure {
    pub code: String,
    pub message: String,
}

impl EngineFailure {
    pub fn new(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
        }
    }
}

pub(crate) trait QueryEngine {
    fn cancel(&self) {}

    fn set_read_only(&mut self, read_only: bool);

    async fn begin(&mut self, metadata: &Metadata) -> std::result::Result<(), EngineFailure>;

    async fn run(
        &mut self,
        query: &str,
        parameters: &Metadata,
        metadata: &Metadata,
        explicit_transaction: bool,
    ) -> std::result::Result<QueryResult, EngineFailure>;

    async fn finish_auto_commit(&mut self) -> std::result::Result<(), EngineFailure>;
    async fn commit(&mut self) -> std::result::Result<(), EngineFailure>;
    async fn rollback(&mut self) -> std::result::Result<(), EngineFailure>;
    async fn reset(&mut self) -> std::result::Result<(), EngineFailure>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionState {
    Negotiation,
    Authentication,
    Ready,
    AutoCommitStreaming,
    InTransaction,
    Failed,
    Closed,
}

#[derive(Debug)]
struct Cursor {
    result: QueryResult,
    next: usize,
}

pub(crate) struct Session<E> {
    engine: E,
    state: SessionState,
    cursor: Option<Cursor>,
    transaction_cursors: BTreeMap<i64, Cursor>,
    connection_id: String,
    advertised_address: String,
    default_database: Option<String>,
    reset_state: SessionState,
    next_query_id: Option<i64>,
    latest_query_id: Option<i64>,
    max_retained_rows: usize,
    max_retained_bytes: usize,
    max_open_results_per_transaction: usize,
    retained_rows: usize,
    retained_bytes: usize,
    max_transaction_timeout: Duration,
    transaction_deadline: Option<Instant>,
    auth: Option<BoltAuth>,
}

impl<E: QueryEngine> Session<E> {
    pub(crate) fn new(
        engine: E,
        connection_id: impl Into<String>,
        advertised_address: impl Into<String>,
        default_database: Option<String>,
        max_transaction_timeout: Duration,
    ) -> Self {
        Self {
            engine,
            state: SessionState::Negotiation,
            cursor: None,
            transaction_cursors: BTreeMap::new(),
            connection_id: connection_id.into(),
            advertised_address: advertised_address.into(),
            default_database,
            reset_state: SessionState::Negotiation,
            next_query_id: Some(0),
            latest_query_id: None,
            max_retained_rows: usize::MAX,
            max_retained_bytes: usize::MAX,
            max_open_results_per_transaction: usize::MAX,
            retained_rows: 0,
            retained_bytes: 0,
            max_transaction_timeout,
            transaction_deadline: None,
            auth: None,
        }
    }

    pub(crate) fn with_authentication(mut self, auth: Option<BoltAuth>) -> Self {
        self.auth = auth;
        self
    }

    pub(crate) fn with_retained_result_limits(
        mut self,
        max_rows: usize,
        max_bytes: usize,
        max_open_results_per_transaction: usize,
    ) -> Self {
        self.max_retained_rows = max_rows;
        self.max_retained_bytes = max_bytes;
        self.max_open_results_per_transaction = max_open_results_per_transaction;
        self
    }

    pub(crate) fn state(&self) -> SessionState {
        self.state
    }

    pub(crate) fn is_authenticated(&self) -> bool {
        self.reset_state == SessionState::Ready
    }

    pub(crate) fn message_timeout(&self, connection_idle_timeout: Duration) -> Duration {
        self.transaction_deadline
            .map(|deadline| {
                connection_idle_timeout.min(deadline.saturating_duration_since(Instant::now()))
            })
            .unwrap_or(connection_idle_timeout)
    }

    pub(crate) async fn handle(&mut self, request: RequestMessage) -> Vec<ResponseMessage> {
        if matches!(request, RequestMessage::Goodbye) {
            self.close().await;
            return Vec::new();
        }
        if self.state == SessionState::Closed {
            return Vec::new();
        }
        if self.state == SessionState::Failed {
            return if matches!(request, RequestMessage::Reset) {
                self.handle_reset().await
            } else {
                vec![ResponseMessage::Ignored]
            };
        }
        if matches!(request, RequestMessage::Reset) {
            return self.handle_reset().await;
        }

        match (self.state, request) {
            (SessionState::Negotiation, RequestMessage::Hello(hello)) => {
                if hello.user_agent.is_empty() {
                    return self
                        .fail(INVALID_REQUEST, "HELLO user_agent must not be empty")
                        .await;
                }
                self.state = SessionState::Authentication;
                self.reset_state = SessionState::Authentication;
                vec![ResponseMessage::Success(BTreeMap::from([
                    (
                        "server".into(),
                        PackValue::String(format!(
                            "Neo4j/littlegraph-{}",
                            env!("CARGO_PKG_VERSION")
                        )),
                    ),
                    (
                        "connection_id".into(),
                        PackValue::String(self.connection_id.clone()),
                    ),
                    ("hints".into(), PackValue::Map(BTreeMap::new())),
                ]))]
            }
            (SessionState::Authentication, RequestMessage::Logon(auth)) => {
                let read_only = match self.authenticate(&auth) {
                    Ok(read_only) => read_only,
                    Err(message) => return self.fail_authentication(message).await,
                };
                self.engine.set_read_only(read_only);
                self.state = SessionState::Ready;
                self.reset_state = SessionState::Ready;
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            (SessionState::Ready, RequestMessage::Logoff) => {
                self.engine.set_read_only(false);
                self.state = SessionState::Authentication;
                self.reset_state = SessionState::Authentication;
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            (SessionState::Ready, RequestMessage::Run(run)) => self.handle_run(run, false).await,
            (SessionState::Ready, RequestMessage::Begin(metadata)) => {
                if let Err(failure) = self.validate_transaction_metadata(&metadata) {
                    return self.fail_engine(failure).await;
                }
                let deadline = self.deadline_for(&metadata);
                match self.engine.begin(&metadata).await {
                    Ok(()) => {
                        self.state = SessionState::InTransaction;
                        self.next_query_id = Some(0);
                        self.latest_query_id = None;
                        self.transaction_deadline = deadline;
                        vec![ResponseMessage::Success(BTreeMap::new())]
                    }
                    Err(failure) => self.fail_engine(failure).await,
                }
            }
            (SessionState::Ready, RequestMessage::Route(route)) => {
                if let Err(failure) = self.validate_database(&route.metadata) {
                    return self.fail_engine(failure).await;
                }
                if route.metadata.contains_key("imp_user") {
                    return self
                        .fail(
                            "Neo.ClientError.Statement.UnsupportedFeature",
                            "impersonation is not supported",
                        )
                        .await;
                }
                let servers = ["ROUTE", "READ", "WRITE"]
                    .into_iter()
                    .map(|role| {
                        PackValue::Map(BTreeMap::from([
                            (
                                "addresses".into(),
                                PackValue::List(vec![PackValue::String(
                                    self.advertised_address.clone(),
                                )]),
                            ),
                            ("role".into(), PackValue::String(role.into())),
                        ]))
                    })
                    .collect();
                let mut routing_table = BTreeMap::from([
                    ("ttl".into(), PackValue::Integer(300)),
                    ("servers".into(), PackValue::List(servers)),
                ]);
                if let Some(database) = &self.default_database {
                    routing_table.insert("db".into(), PackValue::String(database.clone()));
                }
                vec![ResponseMessage::Success(BTreeMap::from([(
                    "rt".into(),
                    PackValue::Map(routing_table),
                )]))]
            }
            (SessionState::Ready, RequestMessage::Telemetry(_)) => {
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            (SessionState::InTransaction, RequestMessage::Run(run)) => {
                self.handle_run(run, true).await
            }
            (SessionState::InTransaction, RequestMessage::Commit) => {
                match self.engine.commit().await {
                    Ok(()) => {
                        self.clear_cursors();
                        self.state = SessionState::Ready;
                        self.transaction_deadline = None;
                        vec![ResponseMessage::Success(BTreeMap::new())]
                    }
                    Err(failure) => self.fail_engine(failure).await,
                }
            }
            (SessionState::InTransaction, RequestMessage::Rollback) => {
                match self.engine.rollback().await {
                    Ok(()) => {
                        self.clear_cursors();
                        self.state = SessionState::Ready;
                        self.transaction_deadline = None;
                        vec![ResponseMessage::Success(BTreeMap::new())]
                    }
                    Err(failure) => self.fail_engine(failure).await,
                }
            }
            (SessionState::AutoCommitStreaming, RequestMessage::Pull(stream)) => {
                self.handle_auto_commit_stream(stream, true).await
            }
            (SessionState::AutoCommitStreaming, RequestMessage::Discard(stream)) => {
                self.handle_auto_commit_stream(stream, false).await
            }
            (SessionState::InTransaction, RequestMessage::Pull(stream)) => {
                self.handle_transaction_stream(stream, true).await
            }
            (SessionState::InTransaction, RequestMessage::Discard(stream)) => {
                self.handle_transaction_stream(stream, false).await
            }
            (_, request) => {
                self.fail(
                    INVALID_REQUEST,
                    format!(
                        "request is not valid in state {:?}: {request:?}",
                        self.state
                    ),
                )
                .await
            }
        }
    }

    async fn handle_run(
        &mut self,
        run: RunMessage,
        explicit_transaction: bool,
    ) -> Vec<ResponseMessage> {
        if let Err(failure) = self.validate_transaction_metadata(&run.metadata) {
            return self.fail_engine(failure).await;
        }
        let query_id = if explicit_transaction {
            if self.transaction_cursors.len() >= self.max_open_results_per_transaction {
                return self.fail_engine(retained_results_too_large()).await;
            }
            let Some(query_id) = self.next_query_id else {
                return self
                    .fail(INVALID_REQUEST, "transaction query id space is exhausted")
                    .await;
            };
            Some(query_id)
        } else {
            None
        };
        let deadline = (!explicit_transaction).then(|| self.deadline_for(&run.metadata));
        match self
            .engine
            .run(
                &run.query,
                &run.parameters,
                &run.metadata,
                explicit_transaction,
            )
            .await
        {
            Ok(result) => {
                if let Err(failure) = self.retain_result(&result) {
                    return self.fail_engine(failure).await;
                }
                if let Some(deadline) = deadline {
                    self.transaction_deadline = deadline;
                }
                let fields = result
                    .fields
                    .iter()
                    .cloned()
                    .map(PackValue::String)
                    .collect();
                if let Some(query_id) = query_id {
                    self.transaction_cursors
                        .insert(query_id, Cursor { result, next: 0 });
                    self.next_query_id = query_id.checked_add(1);
                    self.latest_query_id = Some(query_id);
                    self.state = SessionState::InTransaction;
                } else {
                    self.cursor = Some(Cursor { result, next: 0 });
                    self.state = SessionState::AutoCommitStreaming;
                }
                let mut metadata = BTreeMap::from([
                    ("fields".into(), PackValue::List(fields)),
                    ("t_first".into(), PackValue::Integer(0)),
                ]);
                if let Some(query_id) = query_id {
                    metadata.insert("qid".into(), PackValue::Integer(query_id));
                }
                vec![ResponseMessage::Success(metadata)]
            }
            Err(failure) => self.fail_engine(failure).await,
        }
    }

    async fn handle_auto_commit_stream(
        &mut self,
        stream: StreamMessage,
        send_records: bool,
    ) -> Vec<ResponseMessage> {
        if !matches!(stream.qid, None | Some(-1)) {
            return self.fail(INVALID_REQUEST, "unknown query id").await;
        }
        let cursor = self
            .cursor
            .as_mut()
            .expect("streaming states have a cursor");
        let remaining = cursor.result.rows.len() - cursor.next;
        let count = if stream.n == -1 {
            remaining
        } else {
            remaining.min(stream.n as usize)
        };
        let end = cursor.next + count;
        let mut responses = if send_records {
            cursor.result.rows[cursor.next..end]
                .iter()
                .cloned()
                .map(ResponseMessage::Record)
                .collect()
        } else {
            Vec::new()
        };
        cursor.next = end;

        if end < cursor.result.rows.len() {
            responses.push(ResponseMessage::Success(BTreeMap::from([(
                "has_more".into(),
                PackValue::Boolean(true),
            )])));
            return responses;
        }

        let cursor = self.cursor.take().expect("streaming states have a cursor");
        self.release_result(&cursor.result);
        match self.engine.finish_auto_commit().await {
            Ok(()) => {
                self.state = SessionState::Ready;
                self.transaction_deadline = None;
                responses.push(ResponseMessage::Success(self.stream_summary_metadata()));
                responses
            }
            Err(failure) => {
                responses.extend(self.fail_engine(failure).await);
                responses
            }
        }
    }

    async fn handle_transaction_stream(
        &mut self,
        stream: StreamMessage,
        send_records: bool,
    ) -> Vec<ResponseMessage> {
        let query_id = match stream.qid {
            None | Some(-1) => self.latest_query_id,
            Some(query_id) => Some(query_id),
        };
        let Some(query_id) = query_id else {
            return self.fail(INVALID_REQUEST, "unknown query id").await;
        };
        let Some(cursor) = self.transaction_cursors.get_mut(&query_id) else {
            return self.fail(INVALID_REQUEST, "unknown query id").await;
        };
        let remaining = cursor.result.rows.len() - cursor.next;
        let count = if stream.n == -1 {
            remaining
        } else {
            remaining.min(stream.n as usize)
        };
        let end = cursor.next + count;
        let mut responses = if send_records {
            cursor.result.rows[cursor.next..end]
                .iter()
                .cloned()
                .map(ResponseMessage::Record)
                .collect()
        } else {
            Vec::new()
        };
        cursor.next = end;
        if end < cursor.result.rows.len() {
            responses.push(ResponseMessage::Success(BTreeMap::from([(
                "has_more".into(),
                PackValue::Boolean(true),
            )])));
            return responses;
        }

        let cursor = self
            .transaction_cursors
            .remove(&query_id)
            .expect("selected transaction cursor exists");
        self.release_result(&cursor.result);
        responses.push(ResponseMessage::Success(self.stream_summary_metadata()));
        responses
    }

    fn retain_result(&mut self, result: &QueryResult) -> Result<(), EngineFailure> {
        let rows = self
            .retained_rows
            .checked_add(result.rows.len())
            .ok_or_else(retained_results_too_large)?;
        let bytes = self
            .retained_bytes
            .checked_add(result.retained_bytes)
            .ok_or_else(retained_results_too_large)?;
        if rows > self.max_retained_rows || bytes > self.max_retained_bytes {
            return Err(retained_results_too_large());
        }
        self.retained_rows = rows;
        self.retained_bytes = bytes;
        Ok(())
    }

    fn release_result(&mut self, result: &QueryResult) {
        self.retained_rows -= result.rows.len();
        self.retained_bytes -= result.retained_bytes;
    }

    fn clear_cursors(&mut self) {
        self.cursor = None;
        self.transaction_cursors.clear();
        self.latest_query_id = None;
        self.retained_rows = 0;
        self.retained_bytes = 0;
    }

    async fn handle_reset(&mut self) -> Vec<ResponseMessage> {
        self.clear_cursors();
        self.transaction_deadline = None;
        match self.engine.reset().await {
            Ok(()) => {
                self.state = self.reset_state;
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            Err(failure) => self.fail_engine(failure).await,
        }
    }

    fn validate_transaction_metadata(
        &self,
        metadata: &Metadata,
    ) -> std::result::Result<(), EngineFailure> {
        self.validate_database(metadata)?;
        if let Some(bookmarks) = metadata.get("bookmarks") {
            match bookmarks {
                PackValue::Null => {}
                PackValue::List(values) if values.is_empty() => {}
                PackValue::List(_) => {
                    return Err(EngineFailure::new(
                        "Neo.ClientError.Statement.UnsupportedFeature",
                        "bookmarks are not supported",
                    ));
                }
                _ => {
                    return Err(EngineFailure::new(
                        INVALID_REQUEST,
                        "bookmarks must be a list",
                    ));
                }
            }
        }
        if metadata.contains_key("tx_metadata") {
            return Err(EngineFailure::new(
                "Neo.ClientError.Statement.UnsupportedFeature",
                "transaction metadata is not supported",
            ));
        }
        if metadata.contains_key("imp_user") {
            return Err(EngineFailure::new(
                "Neo.ClientError.Statement.UnsupportedFeature",
                "impersonation is not supported",
            ));
        }
        if metadata.contains_key("notifications_minimum_severity")
            || metadata.contains_key("notifications_disabled_categories")
            || metadata.contains_key("notifications_disabled_classifications")
        {
            return Err(EngineFailure::new(
                "Neo.ClientError.Statement.UnsupportedFeature",
                "notification configuration is not supported",
            ));
        }
        if let Some(mode) = metadata.get("mode") {
            if !matches!(mode, PackValue::String(value) if value == "r" || value == "w") {
                return Err(EngineFailure::new(
                    INVALID_REQUEST,
                    "access mode must be `r` or `w`",
                ));
            }
        }
        if let Some(timeout) = metadata.get("tx_timeout") {
            if !matches!(timeout, PackValue::Integer(value) if *value >= 0) {
                return Err(EngineFailure::new(
                    INVALID_REQUEST,
                    "transaction timeout must be a non-negative integer",
                ));
            }
        }
        Ok(())
    }

    fn deadline_for(&self, metadata: &Metadata) -> Option<Instant> {
        let requested = metadata
            .get("tx_timeout")
            .and_then(|value| match value {
                PackValue::Integer(milliseconds) => u64::try_from(*milliseconds).ok(),
                _ => None,
            })
            .map(Duration::from_millis)
            .unwrap_or(self.max_transaction_timeout)
            .min(self.max_transaction_timeout);
        Instant::now().checked_add(requested)
    }

    fn validate_database(&self, metadata: &Metadata) -> std::result::Result<(), EngineFailure> {
        let Some(database) = metadata.get("db") else {
            return Ok(());
        };
        let PackValue::String(database) = database else {
            return Err(EngineFailure::new(
                INVALID_REQUEST,
                "database must be a string",
            ));
        };
        if database.is_empty() || self.default_database.as_deref() == Some(database) {
            Ok(())
        } else {
            Err(EngineFailure::new(
                "Neo.ClientError.Database.DatabaseNotFound",
                format!("database `{database}` is not available"),
            ))
        }
    }

    fn stream_summary_metadata(&self) -> Metadata {
        let mut metadata = BTreeMap::from([("t_last".into(), PackValue::Integer(0))]);
        if let Some(database) = &self.default_database {
            metadata.insert("db".into(), PackValue::String(database.clone()));
        }
        metadata
    }

    fn authenticate(&self, token: &Metadata) -> std::result::Result<bool, String> {
        let scheme = auth_string(token, "scheme")?;
        let Some(expected) = &self.auth else {
            return if scheme == "none" {
                Ok(false)
            } else {
                Err("only the `none` authentication scheme is supported".into())
            };
        };
        if scheme != "basic" {
            return Err(format!(
                "Unsupported authentication token, scheme '{scheme}' is not supported."
            ));
        }
        let username = auth_string(token, "principal")?;
        let password = auth_string(token, "credentials")?;
        expected
            .authenticate(username, password)
            .ok_or_else(|| "The client is unauthorized due to authentication failure.".into())
    }

    async fn fail(&mut self, code: &str, message: impl Into<String>) -> Vec<ResponseMessage> {
        self.fail_engine(EngineFailure::new(code, message)).await
    }

    async fn fail_engine(&mut self, failure: EngineFailure) -> Vec<ResponseMessage> {
        self.clear_cursors();
        self.transaction_deadline = None;
        let _ = self.engine.reset().await;
        self.state = SessionState::Failed;
        vec![ResponseMessage::Failure {
            code: failure.code,
            message: failure.message,
        }]
    }

    async fn fail_authentication(&mut self, message: impl Into<String>) -> Vec<ResponseMessage> {
        self.clear_cursors();
        self.transaction_deadline = None;
        let _ = self.engine.reset().await;
        self.state = SessionState::Closed;
        vec![ResponseMessage::Failure {
            code: SECURITY_UNAUTHORIZED.into(),
            message: message.into(),
        }]
    }

    pub(crate) async fn close(&mut self) {
        self.clear_cursors();
        self.transaction_deadline = None;
        self.engine.cancel();
        let _ = self.engine.reset().await;
        self.state = SessionState::Closed;
    }
}

fn auth_string<'a>(token: &'a Metadata, key: &str) -> std::result::Result<&'a str, String> {
    match token.get(key) {
        Some(PackValue::String(value)) => Ok(value),
        Some(_) => Err(format!(
            "Unsupported authentication token, the value associated with the key `{key}` must be a String"
        )),
        None => Err(format!(
            "Unsupported authentication token, missing key `{key}`"
        )),
    }
}

fn retained_results_too_large() -> EngineFailure {
    EngineFailure::new(
        RESOURCE_LIMIT,
        "transaction results exceed the retained result limit",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::message::{HelloMessage, RouteMessage};

    #[derive(Default)]
    struct FakeEngine {
        in_transaction: bool,
        auto_commit_open: bool,
        resets: usize,
        read_only: bool,
    }

    impl QueryEngine for FakeEngine {
        fn set_read_only(&mut self, read_only: bool) {
            self.read_only = read_only;
        }

        async fn begin(&mut self, _metadata: &Metadata) -> std::result::Result<(), EngineFailure> {
            self.in_transaction = true;
            Ok(())
        }

        async fn run(
            &mut self,
            query: &str,
            _parameters: &Metadata,
            _metadata: &Metadata,
            explicit_transaction: bool,
        ) -> std::result::Result<QueryResult, EngineFailure> {
            if query == "FAIL" {
                return Err(EngineFailure::new(
                    "Neo.ClientError.Statement.SyntaxError",
                    "fake query failure",
                ));
            }
            self.auto_commit_open = !explicit_transaction;
            Ok(QueryResult {
                fields: vec!["n".into()],
                rows: vec![
                    vec![PackValue::Integer(1)],
                    vec![PackValue::Integer(2)],
                    vec![PackValue::Integer(3)],
                ],
                retained_bytes: 32,
            })
        }

        async fn finish_auto_commit(&mut self) -> std::result::Result<(), EngineFailure> {
            self.auto_commit_open = false;
            Ok(())
        }

        async fn commit(&mut self) -> std::result::Result<(), EngineFailure> {
            self.in_transaction = false;
            Ok(())
        }

        async fn rollback(&mut self) -> std::result::Result<(), EngineFailure> {
            self.in_transaction = false;
            Ok(())
        }

        async fn reset(&mut self) -> std::result::Result<(), EngineFailure> {
            self.auto_commit_open = false;
            self.in_transaction = false;
            self.resets += 1;
            Ok(())
        }
    }

    fn session() -> Session<FakeEngine> {
        Session::new(
            FakeEngine::default(),
            "bolt-1",
            "localhost:7687",
            Some("neo4j".into()),
            Duration::from_secs(30),
        )
    }

    fn password_session() -> Session<FakeEngine> {
        session().with_authentication(Some(BoltAuth::new("alice", "secret").unwrap()))
    }

    fn hello() -> RequestMessage {
        RequestMessage::Hello(HelloMessage {
            user_agent: "test/1".into(),
            bolt_agent: BTreeMap::from([("product".into(), "test/1".into())]),
            metadata: BTreeMap::new(),
        })
    }

    async fn authenticate(session: &mut Session<FakeEngine>) {
        assert!(matches!(
            session.handle(hello()).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Authentication);
        assert!(matches!(
            session
                .handle(RequestMessage::Logon(BTreeMap::from([(
                    "scheme".into(),
                    PackValue::String("none".into()),
                )])))
                .await
                .as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Ready);
    }

    fn run() -> RequestMessage {
        RequestMessage::Run(RunMessage {
            query: "RETURN 1".into(),
            parameters: BTreeMap::new(),
            metadata: BTreeMap::new(),
        })
    }

    #[derive(Clone, Copy, Debug)]
    enum RequestKind {
        Hello,
        Logon,
        Logoff,
        Goodbye,
        Reset,
        Run,
        Pull,
        Discard,
        Begin,
        Commit,
        Rollback,
        Route,
        Telemetry,
    }

    impl RequestKind {
        const ALL: [Self; 13] = [
            Self::Hello,
            Self::Logon,
            Self::Logoff,
            Self::Goodbye,
            Self::Reset,
            Self::Run,
            Self::Pull,
            Self::Discard,
            Self::Begin,
            Self::Commit,
            Self::Rollback,
            Self::Route,
            Self::Telemetry,
        ];

        fn message(self) -> RequestMessage {
            match self {
                Self::Hello => hello(),
                Self::Logon => RequestMessage::Logon(BTreeMap::from([(
                    "scheme".into(),
                    PackValue::String("none".into()),
                )])),
                Self::Logoff => RequestMessage::Logoff,
                Self::Goodbye => RequestMessage::Goodbye,
                Self::Reset => RequestMessage::Reset,
                Self::Run => run(),
                Self::Pull => RequestMessage::Pull(StreamMessage { n: 1, qid: None }),
                Self::Discard => RequestMessage::Discard(StreamMessage { n: 1, qid: None }),
                Self::Begin => RequestMessage::Begin(BTreeMap::new()),
                Self::Commit => RequestMessage::Commit,
                Self::Rollback => RequestMessage::Rollback,
                Self::Route => RequestMessage::Route(RouteMessage {
                    routing: BTreeMap::new(),
                    bookmarks: Vec::new(),
                    metadata: BTreeMap::new(),
                }),
                Self::Telemetry => RequestMessage::Telemetry(0),
            }
        }
    }

    async fn session_in_state(state: SessionState) -> Session<FakeEngine> {
        let mut session = session();
        match state {
            SessionState::Negotiation => {}
            SessionState::Authentication => {
                session.handle(hello()).await;
            }
            SessionState::Ready => authenticate(&mut session).await,
            SessionState::AutoCommitStreaming => {
                authenticate(&mut session).await;
                session.handle(run()).await;
            }
            SessionState::InTransaction => {
                authenticate(&mut session).await;
                session.handle(RequestMessage::Begin(BTreeMap::new())).await;
                session.handle(run()).await;
            }
            SessionState::Failed => {
                authenticate(&mut session).await;
                session.handle(RequestMessage::Commit).await;
            }
            SessionState::Closed => session.close().await,
        }
        assert_eq!(session.state(), state);
        session
    }

    fn is_state_transition(state: SessionState, request: RequestKind) -> bool {
        matches!(
            (state, request),
            (SessionState::Negotiation, RequestKind::Hello)
                | (SessionState::Authentication, RequestKind::Logon)
                | (
                    SessionState::Ready,
                    RequestKind::Logoff
                        | RequestKind::Run
                        | RequestKind::Begin
                        | RequestKind::Route
                        | RequestKind::Telemetry
                )
                | (
                    SessionState::AutoCommitStreaming,
                    RequestKind::Pull | RequestKind::Discard
                )
                | (
                    SessionState::InTransaction,
                    RequestKind::Run
                        | RequestKind::Pull
                        | RequestKind::Discard
                        | RequestKind::Commit
                        | RequestKind::Rollback
                )
        )
    }

    #[tokio::test]
    async fn request_state_matrix_matches_bolt_54() {
        const STATES: [SessionState; 7] = [
            SessionState::Negotiation,
            SessionState::Authentication,
            SessionState::Ready,
            SessionState::AutoCommitStreaming,
            SessionState::InTransaction,
            SessionState::Failed,
            SessionState::Closed,
        ];

        for state in STATES {
            for request in RequestKind::ALL {
                let mut session = session_in_state(state).await;
                let responses = session.handle(request.message()).await;

                if matches!(request, RequestKind::Goodbye) || state == SessionState::Closed {
                    assert!(responses.is_empty(), "{request:?} in {state:?}");
                    assert_eq!(session.state(), SessionState::Closed);
                } else if state == SessionState::Failed {
                    if matches!(request, RequestKind::Reset) {
                        assert!(matches!(
                            responses.as_slice(),
                            [ResponseMessage::Success(_)]
                        ));
                        assert_eq!(session.state(), SessionState::Ready);
                    } else {
                        assert_eq!(responses, [ResponseMessage::Ignored]);
                        assert_eq!(session.state(), SessionState::Failed);
                    }
                } else if matches!(request, RequestKind::Reset) {
                    assert!(matches!(
                        responses.as_slice(),
                        [ResponseMessage::Success(_)]
                    ));
                    let expected = match state {
                        SessionState::Negotiation | SessionState::Authentication => state,
                        _ => SessionState::Ready,
                    };
                    assert_eq!(session.state(), expected);
                } else if is_state_transition(state, request) {
                    assert!(
                        responses.iter().all(|response| !matches!(
                            response,
                            ResponseMessage::Failure { .. } | ResponseMessage::Ignored
                        )),
                        "{request:?} unexpectedly failed in {state:?}: {responses:?}"
                    );
                    assert_ne!(session.state(), SessionState::Failed);
                } else {
                    assert!(matches!(
                        responses.as_slice(),
                        [ResponseMessage::Failure { code, .. }] if code == INVALID_REQUEST
                    ));
                    assert_eq!(session.state(), SessionState::Failed);
                }
            }
        }
    }

    #[tokio::test]
    async fn requires_hello_then_logon_with_no_auth() {
        let mut session = session();
        let response = session.handle(hello()).await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Success(metadata)]
                if metadata.get("server") == Some(&PackValue::String(
                    format!("Neo4j/littlegraph-{}", env!("CARGO_PKG_VERSION"))
                ))
                    && metadata.get("connection_id")
                        == Some(&PackValue::String("bolt-1".into()))
                    && metadata.get("hints")
                        == Some(&PackValue::Map(BTreeMap::new()))
                    && metadata.len() == 3
        ));
        assert_eq!(session.state(), SessionState::Authentication);
        let response = session
            .handle(RequestMessage::Logon(BTreeMap::from([(
                "scheme".into(),
                PackValue::String("basic".into()),
            )])))
            .await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { code, .. }] if code == SECURITY_UNAUTHORIZED
        ));
        assert_eq!(session.state(), SessionState::Closed);
    }

    #[tokio::test]
    async fn configured_basic_authentication_supports_logoff_and_reauthentication() {
        let mut session = password_session();
        session.handle(hello()).await;
        let logon = RequestMessage::Logon(BTreeMap::from([
            ("scheme".into(), PackValue::String("basic".into())),
            ("principal".into(), PackValue::String("alice".into())),
            ("credentials".into(), PackValue::String("secret".into())),
        ]));
        assert!(matches!(
            session.handle(logon.clone()).await.as_slice(),
            [ResponseMessage::Success(metadata)] if metadata.is_empty()
        ));
        assert_eq!(session.state(), SessionState::Ready);

        assert!(matches!(
            session.handle(RequestMessage::Logoff).await.as_slice(),
            [ResponseMessage::Success(metadata)] if metadata.is_empty()
        ));
        assert_eq!(session.state(), SessionState::Authentication);
        assert!(matches!(
            session.handle(logon).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Ready);
    }

    #[tokio::test]
    async fn configured_authentication_applies_and_clears_account_access() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("auth.txt");
        std::fs::write(&path, "ro::reader-secret\nrw:writer:writer-secret\n").unwrap();
        let mut session = session().with_authentication(Some(BoltAuth::from_file(path).unwrap()));
        session.handle(hello()).await;

        let read_only_logon = RequestMessage::Logon(BTreeMap::from([
            ("scheme".into(), PackValue::String("basic".into())),
            ("principal".into(), PackValue::String(String::new())),
            (
                "credentials".into(),
                PackValue::String("reader-secret".into()),
            ),
        ]));
        assert!(matches!(
            session.handle(read_only_logon).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert!(session.engine.read_only);

        session.handle(RequestMessage::Logoff).await;
        assert!(!session.engine.read_only);

        let read_write_logon = RequestMessage::Logon(BTreeMap::from([
            ("scheme".into(), PackValue::String("basic".into())),
            ("principal".into(), PackValue::String("writer".into())),
            (
                "credentials".into(),
                PackValue::String("writer-secret".into()),
            ),
        ]));
        assert!(matches!(
            session.handle(read_write_logon).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert!(!session.engine.read_only);
    }

    #[tokio::test]
    async fn configured_basic_authentication_rejects_invalid_tokens_and_closes() {
        let tokens = [
            BTreeMap::new(),
            BTreeMap::from([("scheme".into(), PackValue::String("none".into()))]),
            BTreeMap::from([
                ("scheme".into(), PackValue::String("basic".into())),
                ("principal".into(), PackValue::String("bob".into())),
                ("credentials".into(), PackValue::String("secret".into())),
            ]),
            BTreeMap::from([
                ("scheme".into(), PackValue::String("basic".into())),
                ("principal".into(), PackValue::String("alice".into())),
                ("credentials".into(), PackValue::String("wrong".into())),
            ]),
            BTreeMap::from([
                ("scheme".into(), PackValue::String("basic".into())),
                ("principal".into(), PackValue::Integer(1)),
                ("credentials".into(), PackValue::String("secret".into())),
            ]),
            BTreeMap::from([
                ("scheme".into(), PackValue::String("basic".into())),
                ("principal".into(), PackValue::String("alice".into())),
            ]),
        ];

        for token in tokens {
            let mut session = password_session();
            session.handle(hello()).await;
            let response = session.handle(RequestMessage::Logon(token)).await;
            assert!(matches!(
                response.as_slice(),
                [ResponseMessage::Failure { code, .. }] if code == SECURITY_UNAUTHORIZED
            ));
            assert_eq!(session.state(), SessionState::Closed);
        }
    }

    #[tokio::test]
    async fn reset_before_hello_returns_to_negotiation() {
        let mut session = session();
        assert!(matches!(
            session.handle(RequestMessage::Commit).await.as_slice(),
            [ResponseMessage::Failure { .. }]
        ));
        assert!(matches!(
            session.handle(RequestMessage::Reset).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Negotiation);
    }

    #[tokio::test]
    async fn pages_auto_commit_result_and_commits_only_at_end() {
        let mut session = session();
        authenticate(&mut session).await;
        assert!(matches!(
            session.handle(run()).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::AutoCommitStreaming);
        let first = session
            .handle(RequestMessage::Pull(StreamMessage { n: 2, qid: None }))
            .await;
        assert_eq!(first.len(), 3);
        assert!(
            matches!(first.last(), Some(ResponseMessage::Success(metadata)) if metadata.get("has_more") == Some(&PackValue::Boolean(true)))
        );
        assert!(session.engine.auto_commit_open);
        let second = session
            .handle(RequestMessage::Pull(StreamMessage { n: -1, qid: None }))
            .await;
        assert_eq!(second.len(), 2);
        assert!(matches!(
            second.last(),
            Some(ResponseMessage::Success(metadata))
                if metadata.get("t_last") == Some(&PackValue::Integer(0))
                    && metadata.get("db") == Some(&PackValue::String("neo4j".into()))
        ));
        assert_eq!(session.state(), SessionState::Ready);
        assert!(!session.engine.auto_commit_open);
    }

    #[tokio::test]
    async fn explicit_transaction_remains_in_transaction_while_streaming() {
        let mut session = session();
        authenticate(&mut session).await;
        session.handle(RequestMessage::Begin(BTreeMap::new())).await;
        let response = session.handle(run()).await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Success(metadata)]
                if metadata.get("qid") == Some(&PackValue::Integer(0))
        ));
        assert_eq!(session.state(), SessionState::InTransaction);
        session
            .handle(RequestMessage::Discard(StreamMessage {
                n: -1,
                qid: Some(0),
            }))
            .await;
        assert_eq!(session.state(), SessionState::InTransaction);
        let response = session.handle(run()).await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Success(metadata)]
                if metadata.get("qid") == Some(&PackValue::Integer(1))
        ));
        session
            .handle(RequestMessage::Discard(StreamMessage { n: -1, qid: None }))
            .await;
        session.handle(RequestMessage::Commit).await;
        assert_eq!(session.state(), SessionState::Ready);
    }

    #[tokio::test]
    async fn explicit_transaction_multiplexes_results_by_query_id() {
        let mut session = session();
        authenticate(&mut session).await;
        session.handle(RequestMessage::Begin(BTreeMap::new())).await;

        session.handle(run()).await;
        let first = session
            .handle(RequestMessage::Pull(StreamMessage { n: 1, qid: Some(0) }))
            .await;
        assert!(matches!(
            first.as_slice(),
            [ResponseMessage::Record(values), ResponseMessage::Success(metadata)]
                if values == &vec![PackValue::Integer(1)]
                    && metadata.get("has_more") == Some(&PackValue::Boolean(true))
        ));

        let second_run = session.handle(run()).await;
        assert!(matches!(
            second_run.as_slice(),
            [ResponseMessage::Success(metadata)]
                if metadata.get("qid") == Some(&PackValue::Integer(1))
        ));
        let latest = session
            .handle(RequestMessage::Pull(StreamMessage { n: 1, qid: None }))
            .await;
        assert!(matches!(
            latest.first(),
            Some(ResponseMessage::Record(values))
                if values == &vec![PackValue::Integer(1)]
        ));
        let remainder = session
            .handle(RequestMessage::Pull(StreamMessage {
                n: -1,
                qid: Some(0),
            }))
            .await;
        assert!(matches!(
            remainder.as_slice(),
            [ResponseMessage::Record(first), ResponseMessage::Record(second), ResponseMessage::Success(_)]
                if first == &vec![PackValue::Integer(2)]
                    && second == &vec![PackValue::Integer(3)]
        ));

        assert!(matches!(
            session.handle(RequestMessage::Commit).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Ready);
        assert!(session.transaction_cursors.is_empty());
    }

    #[tokio::test]
    async fn explicit_transaction_enforces_aggregate_retained_result_limits() {
        for (max_rows, max_bytes) in [(5, usize::MAX), (usize::MAX, 63)] {
            let mut session =
                session().with_retained_result_limits(max_rows, max_bytes, usize::MAX);
            authenticate(&mut session).await;
            session.handle(RequestMessage::Begin(BTreeMap::new())).await;
            assert!(matches!(
                session.handle(run()).await.as_slice(),
                [ResponseMessage::Success(_)]
            ));

            let response = session.handle(run()).await;
            assert!(matches!(
                response.as_slice(),
                [ResponseMessage::Failure { code, .. }] if code == RESOURCE_LIMIT
            ));
            assert_eq!(session.state(), SessionState::Failed);
            assert!(session.transaction_cursors.is_empty());
            assert_eq!(session.retained_rows, 0);
            assert_eq!(session.retained_bytes, 0);
        }
    }

    #[tokio::test]
    async fn explicit_transaction_limits_open_results() {
        let mut session = session().with_retained_result_limits(usize::MAX, usize::MAX, 1);
        authenticate(&mut session).await;
        session.handle(RequestMessage::Begin(BTreeMap::new())).await;
        assert!(matches!(
            session.handle(run()).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));

        let response = session.handle(run()).await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { code, .. }] if code == RESOURCE_LIMIT
        ));
        assert_eq!(session.state(), SessionState::Failed);
        assert!(session.transaction_cursors.is_empty());
    }

    #[tokio::test]
    async fn rejects_unknown_explicit_query_id() {
        let mut session = session();
        authenticate(&mut session).await;
        session.handle(RequestMessage::Begin(BTreeMap::new())).await;
        session.handle(run()).await;
        let response = session
            .handle(RequestMessage::Pull(StreamMessage {
                n: -1,
                qid: Some(7),
            }))
            .await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { code, .. }] if code == INVALID_REQUEST
        ));
        assert_eq!(session.state(), SessionState::Failed);
    }

    #[tokio::test]
    async fn failure_ignores_until_reset() {
        let mut session = session();
        authenticate(&mut session).await;
        let response = session.handle(RequestMessage::Commit).await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { .. }]
        ));
        assert!(matches!(
            session.handle(run()).await.as_slice(),
            [ResponseMessage::Ignored]
        ));
        assert!(matches!(
            session.handle(RequestMessage::Reset).await.as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Ready);
    }

    #[tokio::test]
    async fn route_returns_single_advertised_server() {
        let mut session = session();
        authenticate(&mut session).await;
        let response = session
            .handle(RequestMessage::Route(RouteMessage {
                routing: BTreeMap::new(),
                bookmarks: Vec::new(),
                metadata: BTreeMap::new(),
            }))
            .await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Success(metadata)]
                if matches!(metadata.get("rt"), Some(PackValue::Map(routing_table))
                    if routing_table.get("db")
                        == Some(&PackValue::String("neo4j".into())))
        ));
    }

    #[tokio::test]
    async fn route_rejects_impersonation() {
        let mut session = session();
        authenticate(&mut session).await;
        let response = session
            .handle(RequestMessage::Route(RouteMessage {
                routing: BTreeMap::new(),
                bookmarks: Vec::new(),
                metadata: BTreeMap::from([("imp_user".into(), PackValue::String("alice".into()))]),
            }))
            .await;
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { code, .. }]
                if code == "Neo.ClientError.Statement.UnsupportedFeature"
        ));
        assert_eq!(session.state(), SessionState::Failed);
    }

    #[tokio::test]
    async fn accepts_the_configured_default_database() {
        let mut session = session();
        authenticate(&mut session).await;
        let response = session
            .handle(RequestMessage::Run(RunMessage {
                query: "RETURN 1".into(),
                parameters: BTreeMap::new(),
                metadata: BTreeMap::from([("db".into(), PackValue::String("neo4j".into()))]),
            }))
            .await;
        assert!(
            matches!(response.as_slice(), [ResponseMessage::Success(metadata)] if
            metadata.get("t_first") == Some(&PackValue::Integer(0)))
        );
    }

    #[tokio::test]
    async fn rejects_deferred_transaction_metadata() {
        for (key, value) in [
            (
                "bookmarks",
                PackValue::List(vec![PackValue::String("bookmark-1".into())]),
            ),
            ("tx_metadata", PackValue::Map(BTreeMap::new())),
            ("imp_user", PackValue::String("alice".into())),
            (
                "notifications_minimum_severity",
                PackValue::String("WARNING".into()),
            ),
        ] {
            let mut session = session();
            authenticate(&mut session).await;
            let response = session
                .handle(RequestMessage::Begin(BTreeMap::from([(key.into(), value)])))
                .await;
            assert!(matches!(
                response.as_slice(),
                [ResponseMessage::Failure { code, .. }]
                    if code == "Neo.ClientError.Statement.UnsupportedFeature"
            ));
        }
    }

    #[tokio::test]
    async fn accepts_empty_bookmarks() {
        let mut session = session();
        authenticate(&mut session).await;
        let response = session
            .handle(RequestMessage::Begin(BTreeMap::from([(
                "bookmarks".into(),
                PackValue::List(Vec::new()),
            )])))
            .await;
        assert!(matches!(response.as_slice(), [ResponseMessage::Success(_)]));
    }

    #[tokio::test]
    async fn goodbye_closes_without_response_and_rolls_back() {
        let mut session = session();
        authenticate(&mut session).await;
        session.handle(RequestMessage::Begin(BTreeMap::new())).await;
        assert!(session.handle(RequestMessage::Goodbye).await.is_empty());
        assert_eq!(session.state(), SessionState::Closed);
        assert!(!session.engine.in_transaction);
    }
}
