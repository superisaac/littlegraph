use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::{BoltError, Result};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ChunkFrame {
    Noop,
    Message(Vec<u8>),
}

pub(crate) async fn read_frame<R>(
    reader: &mut R,
    max_message_bytes: usize,
    max_chunks: usize,
) -> Result<ChunkFrame>
where
    R: AsyncRead + Unpin,
{
    let mut message = Vec::new();
    let mut chunk_count = 0_usize;
    loop {
        let length = reader.read_u16().await? as usize;
        if length == 0 {
            return Ok(if message.is_empty() {
                ChunkFrame::Noop
            } else {
                ChunkFrame::Message(message)
            });
        }

        chunk_count = chunk_count
            .checked_add(1)
            .ok_or_else(|| BoltError::Protocol("chunk count overflow".into()))?;
        if chunk_count > max_chunks {
            return Err(BoltError::Protocol(format!(
                "message exceeds the limit of {max_chunks} chunks"
            )));
        }
        let new_length = message
            .len()
            .checked_add(length)
            .ok_or_else(|| BoltError::Protocol("message length overflow".into()))?;
        if new_length > max_message_bytes {
            return Err(BoltError::Protocol(format!(
                "message exceeds the limit of {max_message_bytes} bytes"
            )));
        }
        message.reserve(length);
        let start = message.len();
        message.resize(new_length, 0);
        reader.read_exact(&mut message[start..]).await?;
    }
}

pub(crate) async fn write_message<W>(
    writer: &mut W,
    message: &[u8],
    chunk_bytes: usize,
) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    if message.is_empty() {
        return Err(BoltError::Protocol(
            "an empty message is indistinguishable from a NOOP".into(),
        ));
    }
    if !(1..=u16::MAX as usize).contains(&chunk_bytes) {
        return Err(BoltError::InvalidConfiguration(
            "outbound chunk size must be between 1 and 65535".into(),
        ));
    }
    for chunk in message.chunks(chunk_bytes) {
        writer.write_u16(chunk.len() as u16).await?;
        writer.write_all(chunk).await?;
    }
    writer.write_u16(0).await?;
    writer.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use tokio::io::{duplex, AsyncWriteExt};

    use super::*;

    #[tokio::test]
    async fn reads_noop_and_fragmented_multi_chunk_message() {
        let (mut client, mut server) = duplex(64);
        let bytes = [0, 0, 0, 2, 1, 2, 0, 1, 3, 0, 0];
        let sender = tokio::spawn(async move {
            for byte in bytes {
                client.write_all(&[byte]).await.unwrap();
            }
        });
        assert_eq!(
            read_frame(&mut server, 16, 4).await.unwrap(),
            ChunkFrame::Noop
        );
        assert_eq!(
            read_frame(&mut server, 16, 4).await.unwrap(),
            ChunkFrame::Message(vec![1, 2, 3])
        );
        sender.await.unwrap();
    }

    #[tokio::test]
    async fn writes_bounded_chunks_and_terminator() {
        let (mut client, mut server) = duplex(64);
        write_message(&mut client, &[1, 2, 3, 4, 5], 2)
            .await
            .unwrap();
        assert_eq!(
            read_frame(&mut server, 16, 3).await.unwrap(),
            ChunkFrame::Message(vec![1, 2, 3, 4, 5])
        );
    }

    #[tokio::test]
    async fn rejects_limits_before_reading_payload() {
        let (mut client, mut server) = duplex(64);
        client.write_u16(20).await.unwrap();
        let error = read_frame(&mut server, 10, 2).await.unwrap_err();
        assert!(matches!(error, BoltError::Protocol(message) if message.contains("10 bytes")));
    }

    #[tokio::test]
    async fn reports_truncated_chunk() {
        let (mut client, mut server) = duplex(64);
        client.write_all(&[0, 3, 1]).await.unwrap();
        drop(client);
        let error = read_frame(&mut server, 10, 2).await.unwrap_err();
        assert!(matches!(error, BoltError::Io(error) if error.kind() == ErrorKind::UnexpectedEof));
    }
}
