use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::{timeout, Instant};

use crate::chunk::{self, ChunkFrame};
use crate::error::Result;
use crate::handshake::{self, HandshakeOutcome};
use crate::message::{self, ResponseMessage};
use crate::state::{QueryEngine, Session, SessionState};
use crate::BoltLimits;

pub(crate) async fn serve_stream<S, E>(
    stream: &mut S,
    session: &mut Session<E>,
    limits: &BoltLimits,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    E: QueryEngine,
{
    let result = serve_stream_inner(stream, session, limits).await;
    session.close().await;
    result
}

async fn serve_stream_inner<S, E>(
    stream: &mut S,
    session: &mut Session<E>,
    limits: &BoltLimits,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    E: QueryEngine,
{
    let mut authentication_deadline = Some(Instant::now() + limits.authentication_timeout);
    if handshake::negotiate(
        stream,
        limits.handshake_timeout.min(limits.authentication_timeout),
    )
    .await?
        == HandshakeOutcome::Unsupported
    {
        return Ok(());
    }

    loop {
        let authenticated = session.is_authenticated();
        let packstream_limits = limits.packstream_limits(authenticated);
        let (message_timeout, authentication_pending) = connection_timeout(
            session,
            limits.connection_idle_timeout,
            authentication_deadline,
        );
        let frame = timeout(
            message_timeout,
            chunk::read_frame(
                stream,
                limits.inbound_message_bytes(authenticated),
                limits.max_chunks_per_message,
            ),
        )
        .await
        .map_err(|_| timeout_error(authentication_pending))?;
        let frame = match frame {
            Ok(frame) => frame,
            Err(error @ crate::BoltError::Protocol(_)) => {
                let failure = ResponseMessage::Failure {
                    code: "Neo.ClientError.Request.Invalid".into(),
                    message: error.to_string(),
                };
                let _ = write_response(
                    stream,
                    &failure,
                    limits,
                    packstream_limits,
                    message_timeout,
                    authentication_pending,
                )
                .await;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        let payload = match frame {
            ChunkFrame::Noop => continue,
            ChunkFrame::Message(payload) => payload,
        };
        let request = match message::decode_request(&payload, packstream_limits) {
            Ok(request) => request,
            Err(error) => {
                let failure = ResponseMessage::Failure {
                    code: "Neo.ClientError.Request.Invalid".into(),
                    message: error.to_string(),
                };
                let (message_timeout, authentication_pending) = connection_timeout(
                    session,
                    limits.connection_idle_timeout,
                    authentication_deadline,
                );
                let _ = write_response(
                    stream,
                    &failure,
                    limits,
                    packstream_limits,
                    message_timeout,
                    authentication_pending,
                )
                .await;
                return Err(error);
            }
        };
        let was_authenticated = session.is_authenticated();
        let responses = session.handle(request).await;
        if was_authenticated && !session.is_authenticated() {
            authentication_deadline = Some(Instant::now() + limits.authentication_timeout);
        } else if session.is_authenticated() {
            authentication_deadline = None;
        }
        for response in responses {
            let (message_timeout, authentication_pending) = connection_timeout(
                session,
                limits.connection_idle_timeout,
                authentication_deadline,
            );
            write_response(
                stream,
                &response,
                limits,
                packstream_limits,
                message_timeout,
                authentication_pending,
            )
            .await?;
        }
        if session.state() == SessionState::Closed {
            return Ok(());
        }
    }
}

async fn write_response<S>(
    stream: &mut S,
    response: &ResponseMessage,
    limits: &BoltLimits,
    packstream_limits: crate::packstream::PackstreamLimits,
    message_timeout: std::time::Duration,
    authentication_pending: bool,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let payload = message::encode_response(response, packstream_limits)?;
    timeout(
        message_timeout,
        chunk::write_message(stream, &payload, limits.outbound_chunk_bytes),
    )
    .await
    .map_err(|_| timeout_error(authentication_pending))?
}

fn connection_timeout<E: QueryEngine>(
    session: &Session<E>,
    connection_idle_timeout: std::time::Duration,
    authentication_deadline: Option<Instant>,
) -> (std::time::Duration, bool) {
    let message_timeout = session.message_timeout(connection_idle_timeout);
    match authentication_deadline {
        Some(deadline) => {
            let authentication_timeout = deadline.saturating_duration_since(Instant::now());
            if authentication_timeout <= message_timeout {
                (authentication_timeout, true)
            } else {
                (message_timeout, false)
            }
        }
        None => (message_timeout, false),
    }
}

fn timeout_error(authentication_pending: bool) -> crate::BoltError {
    if authentication_pending {
        crate::BoltError::AuthenticationTimeout
    } else {
        crate::BoltError::ConnectionIdleTimeout
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::Duration;

    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::handshake::BOLT_MAGIC_PREAMBLE;
    use crate::message::{Metadata, RequestMessage};
    use crate::packstream::{self, PackValue, PackstreamLimits};
    use crate::state::{EngineFailure, QueryResult};

    #[derive(Default)]
    struct FakeEngine;

    impl QueryEngine for FakeEngine {
        fn set_read_only(&mut self, _read_only: bool) {}

        async fn begin(&mut self, _metadata: &Metadata) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        async fn run(
            &mut self,
            _query: &str,
            _parameters: &Metadata,
            _metadata: &Metadata,
            _explicit_transaction: bool,
        ) -> std::result::Result<QueryResult, EngineFailure> {
            Ok(QueryResult {
                fields: vec!["answer".into()],
                rows: vec![vec![PackValue::Integer(42)]],
                retained_bytes: 16,
            })
        }

        async fn finish_auto_commit(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        async fn commit(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        async fn rollback(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        async fn reset(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }
    }

    fn encode_request(request: RequestMessage) -> Vec<u8> {
        let value = match request {
            RequestMessage::Logon(metadata) => PackValue::Structure {
                tag: 0x6A,
                fields: vec![PackValue::Map(metadata)],
            },
            RequestMessage::Run(run) => PackValue::Structure {
                tag: 0x10,
                fields: vec![
                    PackValue::String(run.query),
                    PackValue::Map(run.parameters),
                    PackValue::Map(run.metadata),
                ],
            },
            RequestMessage::Pull(stream) => PackValue::Structure {
                tag: 0x3F,
                fields: vec![PackValue::Map(BTreeMap::from([(
                    "n".into(),
                    PackValue::Integer(stream.n),
                )]))],
            },
            RequestMessage::Begin(metadata) => PackValue::Structure {
                tag: 0x11,
                fields: vec![PackValue::Map(metadata)],
            },
            RequestMessage::Goodbye => PackValue::Structure {
                tag: 0x02,
                fields: vec![],
            },
            _ => panic!("unsupported test request"),
        };
        packstream::encode(&value, PackstreamLimits::default()).unwrap()
    }

    fn frame(message: &[u8]) -> Vec<u8> {
        let mut bytes = (message.len() as u16).to_be_bytes().to_vec();
        bytes.extend_from_slice(message);
        bytes.extend_from_slice(&[0, 0]);
        bytes
    }

    async fn read_response(client: &mut tokio::io::DuplexStream) -> PackValue {
        let ChunkFrame::Message(bytes) = chunk::read_frame(client, 4096, 4096).await.unwrap()
        else {
            panic!("expected response message");
        };
        packstream::decode(&bytes, PackstreamLimits::default()).unwrap()
    }

    #[tokio::test]
    async fn negotiates_and_runs_fragmented_pipelined_messages() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            outbound_chunk_bytes: 3,
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut input = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        input.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        input.extend_from_slice(&[0; 12]);
        for byte in input {
            client.write_all(&[byte]).await.unwrap();
        }
        let mut negotiated = [0; 4];
        client.read_exact(&mut negotiated).await.unwrap();
        assert_eq!(negotiated, [0, 0, 4, 5]);

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        let mut requests = frame(&packstream::encode(&hello, PackstreamLimits::default()).unwrap());
        requests.extend(frame(&encode_request(RequestMessage::Logon(
            BTreeMap::from([("scheme".into(), PackValue::String("none".into()))]),
        ))));
        requests.extend(frame(&encode_request(RequestMessage::Run(
            crate::message::RunMessage {
                query: "RETURN 42".into(),
                parameters: BTreeMap::new(),
                metadata: BTreeMap::new(),
            },
        ))));
        requests.extend(frame(&encode_request(RequestMessage::Pull(
            crate::message::StreamMessage { n: -1, qid: None },
        ))));
        client.write_all(&requests).await.unwrap();

        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x71, .. }
        ));
        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        client
            .write_all(&frame(&encode_request(RequestMessage::Goodbye)))
            .await
            .unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn sends_request_failure_before_closing_a_malformed_message() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let malformed = PackValue::Structure {
            tag: 0x10,
            fields: vec![
                PackValue::String("RETURN 1".into()),
                PackValue::Map(BTreeMap::new()),
                PackValue::Integer(42),
            ],
        };
        client
            .write_all(&frame(
                &packstream::encode(&malformed, PackstreamLimits::default()).unwrap(),
            ))
            .await
            .unwrap();

        let PackValue::Structure { tag, fields } = read_response(&mut client).await else {
            panic!("expected failure response");
        };
        assert_eq!(tag, 0x7F);
        assert!(matches!(
            fields.as_slice(),
            [PackValue::Map(metadata)]
                if metadata.get("code") == Some(&PackValue::String(
                    "Neo.ClientError.Request.Invalid".into()
                ))
        ));
        assert!(task.await.unwrap().is_err());
    }

    #[tokio::test]
    async fn idle_timeout_closes_the_session_and_resets_the_engine() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            connection_idle_timeout: Duration::from_millis(10),
            ..BoltLimits::default()
        };
        let client_task = tokio::spawn(async move {
            let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
            handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
            handshake.extend_from_slice(&[0; 12]);
            client.write_all(&handshake).await.unwrap();
            let mut selected = [0; 4];
            client.read_exact(&mut selected).await.unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        let mut session = Session::new(
            FakeEngine,
            "bolt-1",
            "localhost:7687",
            None,
            Duration::from_secs(30),
        );

        let result = serve_stream(&mut server, &mut session, &limits).await;

        client_task.await.unwrap();
        assert!(matches!(
            result,
            Err(crate::BoltError::ConnectionIdleTimeout)
        ));
        assert_eq!(session.state(), SessionState::Closed);
    }

    #[tokio::test]
    async fn authentication_timeout_closes_an_unauthenticated_session() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            authentication_timeout: Duration::from_millis(20),
            connection_idle_timeout: Duration::from_secs(1),
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let result = tokio::time::timeout(Duration::from_millis(250), task)
            .await
            .expect("authentication timeout did not close the connection")
            .unwrap();
        assert!(matches!(
            result,
            Err(crate::BoltError::AuthenticationTimeout)
        ));
    }

    #[tokio::test]
    async fn oversized_unauthenticated_message_fails_before_closing() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            max_unauthenticated_message_bytes: 128,
            max_message_bytes: 4096,
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(BTreeMap::from([
                ("user_agent".into(), PackValue::String("x".repeat(256))),
                (
                    "bolt_agent".into(),
                    PackValue::Map(BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        client
            .write_all(&frame(
                &packstream::encode(&hello, PackstreamLimits::default()).unwrap(),
            ))
            .await
            .unwrap();

        let PackValue::Structure { tag, fields } = read_response(&mut client).await else {
            panic!("expected FAILURE response");
        };
        assert_eq!(tag, 0x7F);
        assert!(matches!(
            fields.as_slice(),
            [PackValue::Map(metadata)]
                if metadata.get("code") == Some(&PackValue::String(
                    "Neo.ClientError.Request.Invalid".into()
                ))
                && matches!(metadata.get("message"), Some(PackValue::String(message))
                    if message.contains("128 bytes"))
        ));
        assert!(matches!(
            task.await.unwrap(),
            Err(crate::BoltError::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn unauthenticated_packstream_nesting_is_limited() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
                (
                    "nested".into(),
                    PackValue::List(vec![PackValue::List(vec![PackValue::List(vec![
                        PackValue::Null,
                    ])])]),
                ),
            ]))],
        };
        client
            .write_all(&frame(
                &packstream::encode(&hello, PackstreamLimits::default()).unwrap(),
            ))
            .await
            .unwrap();

        let PackValue::Structure { tag, fields } = read_response(&mut client).await else {
            panic!("expected FAILURE response");
        };
        assert_eq!(tag, 0x7F);
        assert!(matches!(
            fields.as_slice(),
            [PackValue::Map(metadata)]
                if matches!(metadata.get("message"), Some(PackValue::String(message))
                    if message.contains("nesting exceeds the limit of 4"))
        ));
        assert!(matches!(
            task.await.unwrap(),
            Err(crate::BoltError::Packstream { .. })
        ));
    }

    #[tokio::test]
    async fn authentication_lifts_the_pre_authentication_message_limit() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            max_unauthenticated_message_bytes: 128,
            max_message_bytes: 4096,
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        for request in [
            packstream::encode(&hello, PackstreamLimits::default()).unwrap(),
            encode_request(RequestMessage::Logon(BTreeMap::from([(
                "scheme".into(),
                PackValue::String("none".into()),
            )]))),
        ] {
            client.write_all(&frame(&request)).await.unwrap();
            assert!(matches!(
                read_response(&mut client).await,
                PackValue::Structure { tag: 0x70, .. }
            ));
        }

        let begin = encode_request(RequestMessage::Begin(BTreeMap::from([(
            "padding".into(),
            PackValue::String("x".repeat(256)),
        )])));
        assert!(begin.len() > 128);
        client.write_all(&frame(&begin)).await.unwrap();
        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        client
            .write_all(&frame(&encode_request(RequestMessage::Goodbye)))
            .await
            .unwrap();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn logoff_starts_a_new_authentication_timeout() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            authentication_timeout: Duration::from_millis(100),
            connection_idle_timeout: Duration::from_secs(1),
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                Duration::from_secs(30),
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        for request in [
            packstream::encode(&hello, PackstreamLimits::default()).unwrap(),
            encode_request(RequestMessage::Logon(BTreeMap::from([(
                "scheme".into(),
                PackValue::String("none".into()),
            )]))),
        ] {
            client.write_all(&frame(&request)).await.unwrap();
            assert!(matches!(
                read_response(&mut client).await,
                PackValue::Structure { tag: 0x70, .. }
            ));
        }

        tokio::time::sleep(Duration::from_millis(150)).await;
        let logoff = PackValue::Structure {
            tag: 0x6B,
            fields: vec![],
        };
        client
            .write_all(&frame(
                &packstream::encode(&logoff, PackstreamLimits::default()).unwrap(),
            ))
            .await
            .unwrap();
        assert!(matches!(
            read_response(&mut client).await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        let result = tokio::time::timeout(Duration::from_millis(300), task)
            .await
            .expect("authentication timeout after LOGOFF did not close the connection")
            .unwrap();
        assert!(matches!(
            result,
            Err(crate::BoltError::AuthenticationTimeout)
        ));
    }

    #[tokio::test]
    async fn transaction_timeout_closes_before_the_connection_idle_timeout() {
        let (mut client, mut server) = duplex(4096);
        let limits = BoltLimits {
            handshake_timeout: Duration::from_secs(1),
            connection_idle_timeout: Duration::from_secs(1),
            transaction_timeout: Duration::from_millis(20),
            ..BoltLimits::default()
        };
        let task = tokio::spawn(async move {
            let mut session = Session::new(
                FakeEngine,
                "bolt-1",
                "localhost:7687",
                None,
                limits.transaction_timeout,
            );
            serve_stream(&mut server, &mut session, &limits).await
        });

        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        client.write_all(&handshake).await.unwrap();
        let mut selected = [0; 4];
        client.read_exact(&mut selected).await.unwrap();

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        for request in [
            frame(&packstream::encode(&hello, PackstreamLimits::default()).unwrap()),
            frame(&encode_request(RequestMessage::Logon(BTreeMap::from([(
                "scheme".into(),
                PackValue::String("none".into()),
            )])))),
            frame(&encode_request(RequestMessage::Begin(BTreeMap::new()))),
        ] {
            client.write_all(&request).await.unwrap();
            assert!(matches!(
                read_response(&mut client).await,
                PackValue::Structure { tag: 0x70, .. }
            ));
        }

        let result = tokio::time::timeout(Duration::from_millis(250), task)
            .await
            .expect("transaction timeout did not close the connection")
            .unwrap();
        assert!(matches!(
            result,
            Err(crate::BoltError::ConnectionIdleTimeout)
        ));
    }
}
