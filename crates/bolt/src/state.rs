use std::collections::BTreeMap;

use crate::message::{Metadata, RequestMessage, ResponseMessage, RunMessage, StreamMessage};
use crate::packstream::PackValue;

const INVALID_REQUEST: &str = "Neo.ClientError.Request.Invalid";
const SECURITY_UNAUTHORIZED: &str = "Neo.ClientError.Security.Unauthorized";

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct QueryResult {
    pub fields: Vec<String>,
    pub rows: Vec<Vec<PackValue>>,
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
    fn begin(&mut self, metadata: &Metadata) -> std::result::Result<(), EngineFailure>;

    fn run(
        &mut self,
        query: &str,
        parameters: &Metadata,
        metadata: &Metadata,
        explicit_transaction: bool,
    ) -> std::result::Result<QueryResult, EngineFailure>;

    fn finish_auto_commit(&mut self) -> std::result::Result<(), EngineFailure>;
    fn commit(&mut self) -> std::result::Result<(), EngineFailure>;
    fn rollback(&mut self) -> std::result::Result<(), EngineFailure>;
    fn reset(&mut self) -> std::result::Result<(), EngineFailure>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionState {
    Negotiation,
    Authentication,
    Ready,
    AutoCommitStreaming,
    InTransaction,
    TransactionStreaming,
    Failed,
    Closed,
}

#[derive(Debug)]
struct Cursor {
    result: QueryResult,
    next: usize,
    explicit_transaction: bool,
}

pub(crate) struct Session<E> {
    engine: E,
    state: SessionState,
    cursor: Option<Cursor>,
    connection_id: String,
    advertised_address: String,
    default_database: Option<String>,
    reset_state: SessionState,
}

impl<E: QueryEngine> Session<E> {
    pub(crate) fn new(
        engine: E,
        connection_id: impl Into<String>,
        advertised_address: impl Into<String>,
        default_database: Option<String>,
    ) -> Self {
        Self {
            engine,
            state: SessionState::Negotiation,
            cursor: None,
            connection_id: connection_id.into(),
            advertised_address: advertised_address.into(),
            default_database,
            reset_state: SessionState::Negotiation,
        }
    }

    pub(crate) fn state(&self) -> SessionState {
        self.state
    }

    pub(crate) fn handle(&mut self, request: RequestMessage) -> Vec<ResponseMessage> {
        if matches!(request, RequestMessage::Goodbye) {
            self.close();
            return Vec::new();
        }
        if self.state == SessionState::Closed {
            return Vec::new();
        }
        if self.state == SessionState::Failed {
            return if matches!(request, RequestMessage::Reset) {
                self.handle_reset()
            } else {
                vec![ResponseMessage::Ignored]
            };
        }
        if matches!(request, RequestMessage::Reset) {
            return self.handle_reset();
        }

        match (self.state, request) {
            (SessionState::Negotiation, RequestMessage::Hello(hello)) => {
                if hello.user_agent.is_empty() {
                    return self.fail(INVALID_REQUEST, "HELLO user_agent must not be empty");
                }
                self.state = SessionState::Authentication;
                self.reset_state = SessionState::Authentication;
                vec![ResponseMessage::Success(BTreeMap::from([
                    (
                        "server".into(),
                        PackValue::String(format!("littlegraph/{}", env!("CARGO_PKG_VERSION"))),
                    ),
                    (
                        "connection_id".into(),
                        PackValue::String(self.connection_id.clone()),
                    ),
                ]))]
            }
            (SessionState::Authentication, RequestMessage::Logon(auth)) => {
                match auth.get("scheme") {
                    Some(PackValue::String(scheme)) if scheme == "none" => {
                        self.state = SessionState::Ready;
                        self.reset_state = SessionState::Ready;
                        vec![ResponseMessage::Success(BTreeMap::new())]
                    }
                    _ => self.fail(
                        SECURITY_UNAUTHORIZED,
                        "only the `none` authentication scheme is supported",
                    ),
                }
            }
            (SessionState::Ready, RequestMessage::Logoff) => {
                self.state = SessionState::Authentication;
                self.reset_state = SessionState::Authentication;
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            (SessionState::Ready, RequestMessage::Run(run)) => self.handle_run(run, false),
            (SessionState::Ready, RequestMessage::Begin(metadata)) => {
                if let Err(failure) = self.validate_transaction_metadata(&metadata) {
                    return self.fail_engine(failure);
                }
                match self.engine.begin(&metadata) {
                    Ok(()) => {
                        self.state = SessionState::InTransaction;
                        vec![ResponseMessage::Success(BTreeMap::new())]
                    }
                    Err(failure) => self.fail_engine(failure),
                }
            }
            (SessionState::Ready, RequestMessage::Route(route)) => {
                if let Err(failure) = self.validate_database(&route.metadata) {
                    return self.fail_engine(failure);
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
                vec![ResponseMessage::Success(BTreeMap::from([(
                    "rt".into(),
                    PackValue::Map(BTreeMap::from([
                        ("ttl".into(), PackValue::Integer(300)),
                        ("servers".into(), PackValue::List(servers)),
                    ])),
                )]))]
            }
            (SessionState::Ready, RequestMessage::Telemetry(_)) => {
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            (SessionState::InTransaction, RequestMessage::Run(run)) => self.handle_run(run, true),
            (SessionState::InTransaction, RequestMessage::Commit) => match self.engine.commit() {
                Ok(()) => {
                    self.state = SessionState::Ready;
                    vec![ResponseMessage::Success(BTreeMap::new())]
                }
                Err(failure) => self.fail_engine(failure),
            },
            (SessionState::InTransaction, RequestMessage::Rollback) => {
                match self.engine.rollback() {
                    Ok(()) => {
                        self.state = SessionState::Ready;
                        vec![ResponseMessage::Success(BTreeMap::new())]
                    }
                    Err(failure) => self.fail_engine(failure),
                }
            }
            (SessionState::AutoCommitStreaming, RequestMessage::Pull(stream))
            | (SessionState::TransactionStreaming, RequestMessage::Pull(stream)) => {
                self.handle_stream(stream, true)
            }
            (SessionState::AutoCommitStreaming, RequestMessage::Discard(stream))
            | (SessionState::TransactionStreaming, RequestMessage::Discard(stream)) => {
                self.handle_stream(stream, false)
            }
            (_, request) => self.fail(
                INVALID_REQUEST,
                format!(
                    "request is not valid in state {:?}: {request:?}",
                    self.state
                ),
            ),
        }
    }

    fn handle_run(&mut self, run: RunMessage, explicit_transaction: bool) -> Vec<ResponseMessage> {
        if let Err(failure) = self.validate_transaction_metadata(&run.metadata) {
            return self.fail_engine(failure);
        }
        match self.engine.run(
            &run.query,
            &run.parameters,
            &run.metadata,
            explicit_transaction,
        ) {
            Ok(result) => {
                let fields = result
                    .fields
                    .iter()
                    .cloned()
                    .map(PackValue::String)
                    .collect();
                self.cursor = Some(Cursor {
                    result,
                    next: 0,
                    explicit_transaction,
                });
                self.state = if explicit_transaction {
                    SessionState::TransactionStreaming
                } else {
                    SessionState::AutoCommitStreaming
                };
                vec![ResponseMessage::Success(BTreeMap::from([(
                    "fields".into(),
                    PackValue::List(fields),
                )]))]
            }
            Err(failure) => self.fail_engine(failure),
        }
    }

    fn handle_stream(&mut self, stream: StreamMessage, send_records: bool) -> Vec<ResponseMessage> {
        if !matches!(stream.qid, None | Some(-1)) {
            return self.fail(INVALID_REQUEST, "unknown query id");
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

        let explicit_transaction = cursor.explicit_transaction;
        self.cursor = None;
        if explicit_transaction {
            self.state = SessionState::InTransaction;
            responses.push(ResponseMessage::Success(BTreeMap::new()));
            return responses;
        }
        match self.engine.finish_auto_commit() {
            Ok(()) => {
                self.state = SessionState::Ready;
                responses.push(ResponseMessage::Success(BTreeMap::new()));
                responses
            }
            Err(failure) => {
                responses.extend(self.fail_engine(failure));
                responses
            }
        }
    }

    fn handle_reset(&mut self) -> Vec<ResponseMessage> {
        self.cursor = None;
        match self.engine.reset() {
            Ok(()) => {
                self.state = self.reset_state;
                vec![ResponseMessage::Success(BTreeMap::new())]
            }
            Err(failure) => self.fail_engine(failure),
        }
    }

    fn validate_transaction_metadata(
        &self,
        metadata: &Metadata,
    ) -> std::result::Result<(), EngineFailure> {
        self.validate_database(metadata)?;
        if metadata.contains_key("imp_user") {
            return Err(EngineFailure::new(
                "Neo.ClientError.Statement.UnsupportedFeature",
                "impersonation is not supported",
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

    fn fail(&mut self, code: &str, message: impl Into<String>) -> Vec<ResponseMessage> {
        self.fail_engine(EngineFailure::new(code, message))
    }

    fn fail_engine(&mut self, failure: EngineFailure) -> Vec<ResponseMessage> {
        self.cursor = None;
        let _ = self.engine.reset();
        self.state = SessionState::Failed;
        vec![ResponseMessage::Failure {
            code: failure.code,
            message: failure.message,
        }]
    }

    pub(crate) fn close(&mut self) {
        self.cursor = None;
        let _ = self.engine.reset();
        self.state = SessionState::Closed;
    }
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
    }

    impl QueryEngine for FakeEngine {
        fn begin(&mut self, _metadata: &Metadata) -> std::result::Result<(), EngineFailure> {
            self.in_transaction = true;
            Ok(())
        }

        fn run(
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
            })
        }

        fn finish_auto_commit(&mut self) -> std::result::Result<(), EngineFailure> {
            self.auto_commit_open = false;
            Ok(())
        }

        fn commit(&mut self) -> std::result::Result<(), EngineFailure> {
            self.in_transaction = false;
            Ok(())
        }

        fn rollback(&mut self) -> std::result::Result<(), EngineFailure> {
            self.in_transaction = false;
            Ok(())
        }

        fn reset(&mut self) -> std::result::Result<(), EngineFailure> {
            self.auto_commit_open = false;
            self.in_transaction = false;
            self.resets += 1;
            Ok(())
        }
    }

    fn session() -> Session<FakeEngine> {
        Session::new(FakeEngine::default(), "bolt-1", "localhost:7687", None)
    }

    fn hello() -> RequestMessage {
        RequestMessage::Hello(HelloMessage {
            user_agent: "test/1".into(),
            bolt_agent: BTreeMap::from([("product".into(), "test/1".into())]),
            metadata: BTreeMap::new(),
        })
    }

    fn authenticate(session: &mut Session<FakeEngine>) {
        assert!(matches!(
            session.handle(hello()).as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Authentication);
        assert!(matches!(
            session
                .handle(RequestMessage::Logon(BTreeMap::from([(
                    "scheme".into(),
                    PackValue::String("none".into()),
                )])))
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

    #[test]
    fn requires_hello_then_logon_with_no_auth() {
        let mut session = session();
        assert!(matches!(
            session.handle(hello()).as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Authentication);
        let response = session.handle(RequestMessage::Logon(BTreeMap::from([(
            "scheme".into(),
            PackValue::String("basic".into()),
        )])));
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { .. }]
        ));
        assert_eq!(session.state(), SessionState::Failed);
    }

    #[test]
    fn reset_before_hello_returns_to_negotiation() {
        let mut session = session();
        assert!(matches!(
            session.handle(RequestMessage::Commit).as_slice(),
            [ResponseMessage::Failure { .. }]
        ));
        assert!(matches!(
            session.handle(RequestMessage::Reset).as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Negotiation);
    }

    #[test]
    fn pages_auto_commit_result_and_commits_only_at_end() {
        let mut session = session();
        authenticate(&mut session);
        assert!(matches!(
            session.handle(run()).as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::AutoCommitStreaming);
        let first = session.handle(RequestMessage::Pull(StreamMessage { n: 2, qid: None }));
        assert_eq!(first.len(), 3);
        assert!(
            matches!(first.last(), Some(ResponseMessage::Success(metadata)) if metadata.get("has_more") == Some(&PackValue::Boolean(true)))
        );
        assert!(session.engine.auto_commit_open);
        let second = session.handle(RequestMessage::Pull(StreamMessage { n: -1, qid: None }));
        assert_eq!(second.len(), 2);
        assert_eq!(session.state(), SessionState::Ready);
        assert!(!session.engine.auto_commit_open);
    }

    #[test]
    fn explicit_transaction_returns_to_transaction_after_streaming() {
        let mut session = session();
        authenticate(&mut session);
        session.handle(RequestMessage::Begin(BTreeMap::new()));
        session.handle(run());
        assert_eq!(session.state(), SessionState::TransactionStreaming);
        session.handle(RequestMessage::Discard(StreamMessage { n: -1, qid: None }));
        assert_eq!(session.state(), SessionState::InTransaction);
        session.handle(RequestMessage::Commit);
        assert_eq!(session.state(), SessionState::Ready);
    }

    #[test]
    fn failure_ignores_until_reset() {
        let mut session = session();
        authenticate(&mut session);
        let response = session.handle(RequestMessage::Commit);
        assert!(matches!(
            response.as_slice(),
            [ResponseMessage::Failure { .. }]
        ));
        assert!(matches!(
            session.handle(run()).as_slice(),
            [ResponseMessage::Ignored]
        ));
        assert!(matches!(
            session.handle(RequestMessage::Reset).as_slice(),
            [ResponseMessage::Success(_)]
        ));
        assert_eq!(session.state(), SessionState::Ready);
    }

    #[test]
    fn route_returns_single_advertised_server() {
        let mut session = session();
        authenticate(&mut session);
        let response = session.handle(RequestMessage::Route(RouteMessage {
            routing: BTreeMap::new(),
            bookmarks: Vec::new(),
            metadata: BTreeMap::new(),
        }));
        assert!(
            matches!(response.as_slice(), [ResponseMessage::Success(metadata)] if metadata.contains_key("rt"))
        );
    }

    #[test]
    fn goodbye_closes_without_response_and_rolls_back() {
        let mut session = session();
        authenticate(&mut session);
        session.handle(RequestMessage::Begin(BTreeMap::new()));
        assert!(session.handle(RequestMessage::Goodbye).is_empty());
        assert_eq!(session.state(), SessionState::Closed);
        assert!(!session.engine.in_transaction);
    }
}
