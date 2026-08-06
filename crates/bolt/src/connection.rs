use tokio::io::{AsyncRead, AsyncWrite};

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
    session.close();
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
    if handshake::negotiate(stream, limits.handshake_timeout).await?
        == HandshakeOutcome::Unsupported
    {
        return Ok(());
    }

    let packstream_limits = limits.into();
    loop {
        let payload = match chunk::read_frame(
            stream,
            limits.max_message_bytes,
            limits.max_chunks_per_message,
        )
        .await?
        {
            ChunkFrame::Noop => continue,
            ChunkFrame::Message(payload) => payload,
        };
        let request = message::decode_request(&payload, packstream_limits)?;
        for response in session.handle(request) {
            write_response(stream, &response, limits, packstream_limits).await?;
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
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let payload = message::encode_response(response, packstream_limits)?;
    chunk::write_message(stream, &payload, limits.outbound_chunk_bytes).await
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
        fn begin(&mut self, _metadata: &Metadata) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        fn run(
            &mut self,
            _query: &str,
            _parameters: &Metadata,
            _metadata: &Metadata,
            _explicit_transaction: bool,
        ) -> std::result::Result<QueryResult, EngineFailure> {
            Ok(QueryResult {
                fields: vec!["answer".into()],
                rows: vec![vec![PackValue::Integer(42)]],
            })
        }

        fn finish_auto_commit(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        fn commit(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        fn rollback(&mut self) -> std::result::Result<(), EngineFailure> {
            Ok(())
        }

        fn reset(&mut self) -> std::result::Result<(), EngineFailure> {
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
            let mut session = Session::new(FakeEngine, "bolt-1", "localhost:7687", None);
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
}
