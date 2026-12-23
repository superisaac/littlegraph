use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::time::timeout;

use crate::error::{BoltError, Result};

pub(crate) const BOLT_MAGIC_PREAMBLE: u32 = 0x6060_B017;
const HANDSHAKE_BYTES: usize = 20;
const BOLT_5_4: ProtocolVersion = ProtocolVersion::new(5, 4, 0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProtocolVersion {
    major: u8,
    minor: u8,
    range: u8,
}

impl ProtocolVersion {
    const fn new(major: u8, minor: u8, range: u8) -> Self {
        Self {
            major,
            minor,
            range,
        }
    }

    fn decode(encoded: u32) -> Option<Self> {
        if encoded >> 24 != 0 {
            return None;
        }
        let version = Self {
            major: encoded as u8,
            minor: (encoded >> 8) as u8,
            range: (encoded >> 16) as u8,
        };
        (version.range <= version.minor).then_some(version)
    }

    const fn encode(self) -> u32 {
        self.major as u32 | ((self.minor as u32) << 8) | ((self.range as u32) << 16)
    }

    fn matches(self, supported: Self) -> bool {
        self.major == supported.major
            && supported.minor <= self.minor
            && supported.minor >= self.minor - self.range
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HandshakeOutcome {
    Negotiated,
    Unsupported,
}

pub(crate) async fn negotiate<S>(stream: &mut S, deadline: Duration) -> Result<HandshakeOutcome>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    timeout(deadline, negotiate_inner(stream))
        .await
        .map_err(|_| BoltError::HandshakeTimeout)?
}

async fn negotiate_inner<S>(stream: &mut S) -> Result<HandshakeOutcome>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut request = [0_u8; HANDSHAKE_BYTES];
    stream.read_exact(&mut request).await?;
    let encoded = negotiate_request(&request)?;
    stream.write_all(&encoded.to_be_bytes()).await?;
    stream.flush().await?;
    Ok(if encoded == 0 {
        HandshakeOutcome::Unsupported
    } else {
        HandshakeOutcome::Negotiated
    })
}

pub(crate) fn negotiate_request(request: &[u8; HANDSHAKE_BYTES]) -> Result<u32> {
    let preamble = u32::from_be_bytes(request[0..4].try_into().expect("fixed preamble slice"));
    if preamble != BOLT_MAGIC_PREAMBLE {
        return Err(BoltError::InvalidPreamble);
    }

    let selected = request[4..]
        .as_chunks::<4>()
        .0
        .iter()
        .filter_map(|bytes| ProtocolVersion::decode(u32::from_be_bytes(*bytes)))
        .find(|proposal| proposal.matches(BOLT_5_4));

    Ok(selected.map_or(0, |_| BOLT_5_4.encode()))
}

#[cfg(test)]
mod tests {
    use tokio::io::{duplex, AsyncReadExt, AsyncWriteExt};

    use super::*;

    fn request(proposals: [u32; 4]) -> Vec<u8> {
        let mut bytes = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        for proposal in proposals {
            bytes.extend_from_slice(&proposal.to_be_bytes());
        }
        bytes
    }

    #[test]
    fn protocol_version_layout_and_range_match_neo4j() {
        assert_eq!(ProtocolVersion::new(5, 4, 0).encode(), 0x0000_0405);
        assert_eq!(
            ProtocolVersion::decode(0x0003_0705),
            Some(ProtocolVersion::new(5, 7, 3))
        );
        assert!(ProtocolVersion::new(5, 7, 3).matches(BOLT_5_4));
        assert!(!ProtocolVersion::new(5, 7, 2).matches(BOLT_5_4));
        assert_eq!(ProtocolVersion::decode(0x0100_0405), None);
        assert_eq!(ProtocolVersion::decode(0x0005_0405), None);
    }

    #[tokio::test]
    async fn negotiates_exact_version_after_fragmented_input() {
        let (mut client, mut server) = duplex(64);
        let task =
            tokio::spawn(async move { negotiate(&mut server, Duration::from_secs(1)).await });
        for byte in request([0x0000_0305, 0x0000_0405, 0, 0]) {
            client.write_all(&[byte]).await.unwrap();
        }
        let mut response = [0; 4];
        client.read_exact(&mut response).await.unwrap();
        assert_eq!(response, [0, 0, 4, 5]);
        assert_eq!(task.await.unwrap().unwrap(), HandshakeOutcome::Negotiated);
    }

    #[tokio::test]
    async fn negotiates_version_range_in_proposal_order() {
        let (mut client, mut server) = duplex(64);
        client
            .write_all(&request([0x0001_0505, 0, 0, 0]))
            .await
            .unwrap();
        assert_eq!(
            negotiate(&mut server, Duration::from_secs(1))
                .await
                .unwrap(),
            HandshakeOutcome::Negotiated
        );
        let mut response = [0; 4];
        client.read_exact(&mut response).await.unwrap();
        assert_eq!(response, [0, 0, 4, 5]);
    }

    #[tokio::test]
    async fn returns_zero_for_unsupported_versions() {
        let (mut client, mut server) = duplex(64);
        client
            .write_all(&request([0x0000_0404, 0, 0, 0]))
            .await
            .unwrap();
        assert_eq!(
            negotiate(&mut server, Duration::from_secs(1))
                .await
                .unwrap(),
            HandshakeOutcome::Unsupported
        );
        let mut response = [1; 4];
        client.read_exact(&mut response).await.unwrap();
        assert_eq!(response, [0; 4]);
    }

    #[tokio::test]
    async fn invalid_preamble_gets_no_response() {
        let (mut client, mut server) = duplex(64);
        let mut bytes = request([0x0000_0405, 0, 0, 0]);
        bytes[0] = 0;
        client.write_all(&bytes).await.unwrap();
        assert!(matches!(
            negotiate(&mut server, Duration::from_secs(1)).await,
            Err(BoltError::InvalidPreamble)
        ));
    }

    #[tokio::test]
    async fn times_out_incomplete_handshake() {
        let (_client, mut server) = duplex(64);
        assert!(matches!(
            negotiate(&mut server, Duration::from_millis(1)).await,
            Err(BoltError::HandshakeTimeout)
        ));
    }
}
