use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use littlegraph_core::Graph;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;

use crate::connection::serve_stream;
use crate::database::DatabaseEngine;
use crate::state::Session;
use crate::{BoltError, BoltServerConfig, BoltTlsConfig, CancellationToken, Result};

/// A bound Bolt TCP server.
pub struct BoltServer {
    listener: TcpListener,
    config: BoltServerConfig,
    tls_acceptor: Option<TlsAcceptor>,
}

impl BoltServer {
    /// Validate writable database access and bind the configured listener.
    pub async fn bind(mut config: BoltServerConfig) -> Result<Self> {
        config.validate()?;
        let tls_acceptor = if let Some(tls) = config.tls.clone() {
            Some(
                tokio::task::spawn_blocking(move || load_tls_acceptor(&tls))
                    .await
                    .map_err(|error| {
                        BoltError::InvalidConfiguration(format!(
                            "TLS configuration task failed: {error}"
                        ))
                    })??,
            )
        } else {
            None
        };
        let database_path = config.database_path.clone();
        tokio::task::spawn_blocking(move || Graph::open_neo4j_writable(database_path))
            .await
            .map_err(|error| BoltError::Database(format!("validation task failed: {error}")))?
            .map_err(|error| BoltError::Database(error.to_string()))?;
        let listener = TcpListener::bind(config.listen_addr).await?;
        if config.advertised_addr.port() == 0 {
            config
                .advertised_addr
                .set_port(listener.local_addr()?.port());
        }
        Ok(Self {
            listener,
            config,
            tls_acceptor,
        })
    }

    /// Return the actual bound address, including an operating-system assigned port.
    pub fn local_addr(&self) -> Result<std::net::SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Accept and serve connections until cancellation, then drain active sessions.
    pub async fn serve(self, shutdown: CancellationToken) -> Result<()> {
        let permits = Arc::new(Semaphore::new(self.config.limits.max_connections));
        let connection_ids = AtomicU64::new(1);
        let mut tasks = JoinSet::new();

        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                Some(completed) = tasks.join_next(), if !tasks.is_empty() => {
                    log_connection_result(completed);
                }
                permit = permits.clone().acquire_owned() => {
                    let permit = permit.map_err(|_| {
                        BoltError::Protocol("connection admission control closed".into())
                    })?;
                    let accepted = tokio::select! {
                        _ = shutdown.cancelled() => break,
                        accepted = self.listener.accept() => accepted,
                    };
                    let (stream, peer_address) = accepted?;
                    let id = connection_ids.fetch_add(1, Ordering::Relaxed);
                    let config = self.config.clone();
                    let tls_acceptor = self.tls_acceptor.clone();
                    let session_shutdown = shutdown.clone();
                    tasks.spawn(async move {
                        let result = serve_connection(
                            stream,
                            permit,
                            config,
                            tls_acceptor,
                            id,
                            session_shutdown,
                        )
                        .await;
                        (id, peer_address, result)
                    });
                }
            }
        }

        let grace = self.config.limits.shutdown_grace_period;
        if timeout(grace, async {
            while let Some(completed) = tasks.join_next().await {
                log_connection_result(completed);
            }
        })
        .await
        .is_err()
        {
            tasks.abort_all();
            while let Some(completed) = tasks.join_next().await {
                log_connection_result(completed);
            }
        }
        Ok(())
    }
}

fn log_connection_result(
    completed: std::result::Result<(u64, SocketAddr, Result<()>), tokio::task::JoinError>,
) {
    match completed {
        Ok((connection_id, peer_address, Ok(()))) => {
            log::debug!("Bolt connection bolt-{connection_id} from {peer_address} closed");
        }
        Ok((connection_id, peer_address, Err(error))) => {
            log::debug!(
                "Bolt connection bolt-{connection_id} from {peer_address} closed with error: {error}"
            );
        }
        Err(error) if error.is_cancelled() => {
            log::debug!("Bolt connection task was cancelled during shutdown");
        }
        Err(error) => {
            log::error!("Bolt connection task failed: {error}");
        }
    }
}

async fn serve_connection(
    stream: TcpStream,
    _permit: OwnedSemaphorePermit,
    config: BoltServerConfig,
    tls_acceptor: Option<TlsAcceptor>,
    connection_id: u64,
    shutdown: CancellationToken,
) -> Result<()> {
    if let Some(acceptor) = tls_acceptor {
        let mut stream = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            result = timeout(config.limits.handshake_timeout, acceptor.accept(stream)) => {
                result
                    .map_err(|_| BoltError::Protocol("TLS handshake timed out".into()))??
            }
        };
        open_session_and_serve(&mut stream, &config, connection_id, shutdown).await
    } else {
        let mut stream = stream;
        open_session_and_serve(&mut stream, &config, connection_id, shutdown).await
    }
}

async fn open_session_and_serve<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    stream: &mut S,
    config: &BoltServerConfig,
    connection_id: u64,
    shutdown: CancellationToken,
) -> Result<()> {
    let engine = DatabaseEngine::open(config.database_path.clone(), &config.limits)
        .await
        .map_err(|error| BoltError::Database(error.message))?;
    let advertised_address = config.advertised_addr.to_string();
    let mut session = Session::new(
        engine,
        format!("bolt-{connection_id}"),
        advertised_address,
        Some("neo4j".into()),
        config.limits.transaction_timeout,
    )
    .with_authentication(config.auth.clone())
    .with_retained_result_limits(
        config.limits.max_retained_rows,
        config.limits.max_retained_bytes,
        config.limits.max_open_results_per_transaction,
    );
    tokio::select! {
        result = serve_stream(stream, &mut session, &config.limits) => result,
        _ = shutdown.cancelled() => {
            session.close().await;
            Ok(())
        }
    }
}

fn load_tls_acceptor(config: &BoltTlsConfig) -> Result<TlsAcceptor> {
    let certificate_file = File::open(&config.certificate_file).map_err(|error| {
        BoltError::InvalidConfiguration(format!(
            "failed to open TLS certificate file {}: {error}",
            config.certificate_file.display()
        ))
    })?;
    let mut certificate_reader = BufReader::new(certificate_file);
    let mut certificates = rustls_pemfile::certs(&mut certificate_reader)
        .collect::<std::io::Result<Vec<_>>>()
        .map_err(|error| {
            BoltError::InvalidConfiguration(format!(
                "failed to read TLS certificates from {}: {error}",
                config.certificate_file.display()
            ))
        })?;
    if certificates.is_empty() {
        return Err(BoltError::InvalidConfiguration(format!(
            "TLS certificate file {} contains no certificates",
            config.certificate_file.display()
        )));
    }

    if let Some(ca_file) = &config.ca_file {
        let file = File::open(ca_file).map_err(|error| {
            BoltError::InvalidConfiguration(format!(
                "failed to open TLS CA file {}: {error}",
                ca_file.display()
            ))
        })?;
        let mut reader = BufReader::new(file);
        let ca_certificates = rustls_pemfile::certs(&mut reader)
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(|error| {
                BoltError::InvalidConfiguration(format!(
                    "failed to read TLS CA certificates from {}: {error}",
                    ca_file.display()
                ))
            })?;
        if ca_certificates.is_empty() {
            return Err(BoltError::InvalidConfiguration(format!(
                "TLS CA file {} contains no certificates",
                ca_file.display()
            )));
        }
        for certificate in ca_certificates {
            if !certificates.contains(&certificate) {
                certificates.push(certificate);
            }
        }
    }

    let key_file = File::open(&config.certificate_file).map_err(|error| {
        BoltError::InvalidConfiguration(format!(
            "failed to reopen TLS certificate file {}: {error}",
            config.certificate_file.display()
        ))
    })?;
    let mut key_reader = BufReader::new(key_file);
    let private_key = rustls_pemfile::private_key(&mut key_reader)
        .map_err(|error| {
            BoltError::InvalidConfiguration(format!(
                "failed to read TLS private key from {}: {error}",
                config.certificate_file.display()
            ))
        })?
        .ok_or_else(|| {
            BoltError::InvalidConfiguration(format!(
                "TLS certificate file {} contains no private key",
                config.certificate_file.display()
            ))
        })?;
    let server_config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certificates, private_key)
        .map_err(|error| {
            BoltError::InvalidConfiguration(format!("invalid TLS certificate or key: {error}"))
        })?;
    Ok(TlsAcceptor::from(Arc::new(server_config)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
    use rustls::pki_types::{CertificateDer, ServerName};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::TlsConnector;

    use super::*;
    use crate::chunk::{self, ChunkFrame};
    use crate::handshake::BOLT_MAGIC_PREAMBLE;
    use crate::packstream::{self, PackValue, PackstreamLimits};
    use crate::state::QueryEngine;
    use littlegraph_core::Neo4jStorage;

    async fn negotiate<S>(stream: &mut S)
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        stream.write_all(&handshake).await.unwrap();
        let mut selected = [0_u8; 4];
        stream.read_exact(&mut selected).await.unwrap();
        assert_eq!(selected, [0, 0, 4, 5]);
    }

    async fn write(stream: &mut TcpStream, message: PackValue) {
        let limits = PackstreamLimits::default();
        let payload = packstream::encode(&message, limits).unwrap();
        chunk::write_message(stream, &payload, u16::MAX as usize)
            .await
            .unwrap();
    }

    fn frame_in_chunks(message: PackValue, chunk_bytes: usize) -> Vec<u8> {
        let payload = packstream::encode(&message, PackstreamLimits::default()).unwrap();
        let mut frame = Vec::new();
        for chunk in payload.chunks(chunk_bytes) {
            frame.extend_from_slice(&(chunk.len() as u16).to_be_bytes());
            frame.extend_from_slice(chunk);
        }
        frame.extend_from_slice(&[0, 0]);
        frame
    }

    async fn write_slowly(stream: &mut TcpStream, bytes: &[u8]) {
        for (index, byte) in bytes.iter().enumerate() {
            stream.write_all(std::slice::from_ref(byte)).await.unwrap();
            if index % 16 == 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }

    async fn receive_slowly(stream: &mut TcpStream) -> PackValue {
        let mut payload = Vec::new();
        loop {
            let mut length = [0_u8; 2];
            for byte in &mut length {
                stream.read_exact(std::slice::from_mut(byte)).await.unwrap();
                tokio::task::yield_now().await;
            }
            let length = u16::from_be_bytes(length) as usize;
            if length == 0 {
                if payload.is_empty() {
                    continue;
                }
                break;
            }
            for _ in 0..length {
                let mut byte = [0_u8; 1];
                stream.read_exact(&mut byte).await.unwrap();
                payload.push(byte[0]);
                tokio::task::yield_now().await;
            }
        }
        packstream::decode(&payload, PackstreamLimits::default()).unwrap()
    }

    async fn receive(stream: &mut TcpStream) -> PackValue {
        let ChunkFrame::Message(payload) = chunk::read_frame(stream, 4096, 16).await.unwrap()
        else {
            panic!("expected Bolt response");
        };
        packstream::decode(&payload, PackstreamLimits::default()).unwrap()
    }

    async fn send(stream: &mut TcpStream, message: PackValue) -> PackValue {
        write(stream, message).await;
        receive(stream).await
    }

    async fn authenticate(stream: &mut TcpStream) {
        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(std::collections::BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(std::collections::BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        assert!(matches!(
            send(stream, hello).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        let logon = PackValue::Structure {
            tag: 0x6A,
            fields: vec![PackValue::Map(std::collections::BTreeMap::from([(
                "scheme".into(),
                PackValue::String("none".into()),
            )]))],
        };
        assert!(matches!(
            send(stream, logon).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
    }

    fn private_ca_tls_config(
        directory: &tempfile::TempDir,
    ) -> (BoltTlsConfig, CertificateDer<'static>) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_certificate = ca_params.self_signed(&ca_key).unwrap();

        let server_key = KeyPair::generate().unwrap();
        let server_params = CertificateParams::new(vec!["localhost".into()]).unwrap();
        let server_certificate = server_params
            .signed_by(&server_key, &ca_certificate, &ca_key)
            .unwrap();
        let certificate_file = directory.path().join("server.pem");
        let ca_file = directory.path().join("ca.pem");
        std::fs::write(
            &certificate_file,
            format!("{}{}", server_certificate.pem(), server_key.serialize_pem()),
        )
        .unwrap();
        std::fs::write(&ca_file, ca_certificate.pem()).unwrap();
        (
            BoltTlsConfig {
                certificate_file,
                ca_file: Some(ca_file),
            },
            ca_certificate.der().clone(),
        )
    }

    #[tokio::test]
    async fn negotiates_bolt_over_tls_with_a_private_ca_and_rejects_plaintext() {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let (tls, ca_certificate) = private_ca_tls_config(&directory);
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: database,
            auth: None,
            tls: Some(tls),
            limits: crate::BoltLimits::default(),
        };
        let server = BoltServer::bind(config).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca_certificate).unwrap();
        let client_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(client_config));
        let tcp = TcpStream::connect(address).await.unwrap();
        let mut tls_stream = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        negotiate(&mut tls_stream).await;

        let mut plaintext = TcpStream::connect(address).await.unwrap();
        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        plaintext.write_all(&handshake).await.unwrap();
        let mut selected = [0_u8; 4];
        if plaintext.read_exact(&mut selected).await.is_ok() {
            assert_ne!(selected, [0, 0, 4, 5], "plaintext negotiated Bolt");
        }
        let mut remaining = Vec::new();
        tokio::time::timeout(
            Duration::from_secs(1),
            plaintext.read_to_end(&mut remaining),
        )
        .await
        .unwrap()
        .unwrap();

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn rejects_tls_certificate_files_without_a_private_key() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let (tls, _) = private_ca_tls_config(&directory);
        let certificate_file = tls.ca_file.unwrap();
        let result = BoltServer::bind(BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: Some(BoltTlsConfig {
                certificate_file,
                ca_file: None,
            }),
            limits: crate::BoltLimits::default(),
        })
        .await;
        assert!(matches!(
            result,
            Err(BoltError::InvalidConfiguration(message)) if message.contains("private key")
        ));
    }

    #[tokio::test]
    async fn binds_port_zero_negotiates_and_shuts_down() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: None,
            limits: crate::BoltLimits::default(),
        };
        let server = BoltServer::bind(config).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let serve_shutdown = shutdown.clone();
        let task = tokio::spawn(server.serve(serve_shutdown));

        let mut stream = TcpStream::connect(address).await.unwrap();
        negotiate(&mut stream).await;

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn password_authentication_failure_is_sent_before_connection_close() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let server = BoltServer::bind(BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: Some(crate::BoltAuth::new("alice", "secret").unwrap()),
            tls: None,
            limits: crate::BoltLimits::default(),
        })
        .await
        .unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut stream = TcpStream::connect(address).await.unwrap();
        negotiate(&mut stream).await;
        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(std::collections::BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(std::collections::BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        assert!(matches!(
            send(&mut stream, hello).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        let logon = PackValue::Structure {
            tag: 0x6A,
            fields: vec![PackValue::Map(std::collections::BTreeMap::from([
                ("scheme".into(), PackValue::String("basic".into())),
                ("principal".into(), PackValue::String("alice".into())),
                ("credentials".into(), PackValue::String("wrong".into())),
            ]))],
        };
        assert!(matches!(
            send(&mut stream, logon).await,
            PackValue::Structure { tag: 0x7F, .. }
        ));
        let mut byte = [0_u8; 1];
        assert_eq!(stream.read(&mut byte).await.unwrap(), 0);

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn advertises_the_bound_port_when_configured_with_port_zero() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:0".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: None,
            limits: crate::BoltLimits::default(),
        };
        let server = BoltServer::bind(config).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut stream = TcpStream::connect(address).await.unwrap();
        negotiate(&mut stream).await;
        authenticate(&mut stream).await;
        let response = send(
            &mut stream,
            PackValue::Structure {
                tag: 0x66,
                fields: vec![
                    PackValue::Map(std::collections::BTreeMap::new()),
                    PackValue::List(Vec::new()),
                    PackValue::Map(std::collections::BTreeMap::new()),
                ],
            },
        )
        .await;

        let PackValue::Structure { tag: 0x70, fields } = response else {
            panic!("expected ROUTE success response");
        };
        let [PackValue::Map(metadata)] = fields.as_slice() else {
            panic!("expected ROUTE success metadata");
        };
        let Some(PackValue::Map(routing_table)) = metadata.get("rt") else {
            panic!("expected routing table metadata");
        };
        let Some(PackValue::List(servers)) = routing_table.get("servers") else {
            panic!("expected routing table servers");
        };
        assert_eq!(
            routing_table.get("db"),
            Some(&PackValue::String("neo4j".into()))
        );
        let expected = PackValue::String(format!("127.0.0.1:{}", address.port()));
        assert_eq!(servers.len(), 3);
        for server in servers {
            let PackValue::Map(server) = server else {
                panic!("expected routing server entry");
            };
            assert_eq!(
                server.get("addresses"),
                Some(&PackValue::List(vec![expected.clone()]))
            );
        }

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn handles_slow_fragmented_multi_chunk_messages_and_noops_over_tcp() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: None,
            limits: crate::BoltLimits {
                outbound_chunk_bytes: 3,
                ..crate::BoltLimits::default()
            },
        };
        let server = BoltServer::bind(config).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut stream = TcpStream::connect(address).await.unwrap();
        let mut handshake = BOLT_MAGIC_PREAMBLE.to_be_bytes().to_vec();
        handshake.extend_from_slice(&0x0000_0405_u32.to_be_bytes());
        handshake.extend_from_slice(&[0; 12]);
        write_slowly(&mut stream, &handshake).await;
        let mut selected = [0_u8; 4];
        stream.read_exact(&mut selected).await.unwrap();
        assert_eq!(selected, [0, 0, 4, 5]);

        let hello = PackValue::Structure {
            tag: 0x01,
            fields: vec![PackValue::Map(std::collections::BTreeMap::from([
                ("user_agent".into(), PackValue::String("test/1".into())),
                (
                    "bolt_agent".into(),
                    PackValue::Map(std::collections::BTreeMap::from([(
                        "product".into(),
                        PackValue::String("test/1".into()),
                    )])),
                ),
            ]))],
        };
        let mut hello_frame = vec![0, 0, 0, 0];
        hello_frame.extend(frame_in_chunks(hello, 2));
        write_slowly(&mut stream, &hello_frame).await;
        assert!(matches!(
            receive_slowly(&mut stream).await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        for request in [
            PackValue::Structure {
                tag: 0x6A,
                fields: vec![PackValue::Map(std::collections::BTreeMap::from([(
                    "scheme".into(),
                    PackValue::String("none".into()),
                )]))],
            },
            PackValue::Structure {
                tag: 0x10,
                fields: vec![
                    PackValue::String("RETURN $value".into()),
                    PackValue::Map(std::collections::BTreeMap::from([(
                        "value".into(),
                        PackValue::String("x".repeat(512)),
                    )])),
                    PackValue::Map(std::collections::BTreeMap::new()),
                ],
            },
            PackValue::Structure {
                tag: 0x3F,
                fields: vec![PackValue::Map(std::collections::BTreeMap::from([(
                    "n".into(),
                    PackValue::Integer(-1),
                )]))],
            },
        ] {
            write_slowly(&mut stream, &frame_in_chunks(request, 3)).await;
            assert!(matches!(
                receive_slowly(&mut stream).await,
                PackValue::Structure {
                    tag: 0x70 | 0x71,
                    ..
                }
            ));
        }
        assert!(matches!(
            receive_slowly(&mut stream).await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn half_close_and_shutdown_roll_back_before_releasing_connections() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: None,
            limits: crate::BoltLimits {
                max_connections: 1,
                ..crate::BoltLimits::default()
            },
        };
        let server = BoltServer::bind(config.clone()).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut first = TcpStream::connect(address).await.unwrap();
        negotiate(&mut first).await;
        authenticate(&mut first).await;
        assert!(matches!(
            send(
                &mut first,
                PackValue::Structure {
                    tag: 0x11,
                    fields: vec![PackValue::Map(std::collections::BTreeMap::new())],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            send(
                &mut first,
                PackValue::Structure {
                    tag: 0x10,
                    fields: vec![
                        PackValue::String("CREATE (:DisconnectedWrite {value: 1})".into()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                    ],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        first.shutdown().await.unwrap();

        let mut second = TcpStream::connect(address).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), negotiate(&mut second))
            .await
            .unwrap();
        authenticate(&mut second).await;
        assert!(matches!(
            send(
                &mut second,
                PackValue::Structure {
                    tag: 0x11,
                    fields: vec![PackValue::Map(std::collections::BTreeMap::new())],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            send(
                &mut second,
                PackValue::Structure {
                    tag: 0x10,
                    fields: vec![
                        PackValue::String("CREATE (:ShutdownWrite {value: 2})".into()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                    ],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        shutdown.cancel();
        task.await.unwrap().unwrap();

        let mut verifier = DatabaseEngine::open(directory.path().to_path_buf(), &config.limits)
            .await
            .unwrap();
        let result = verifier
            .run(
                "MATCH (n:DisconnectedWrite) RETURN n.value",
                &crate::message::Metadata::new(),
                &crate::message::Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
        verifier.finish_auto_commit().await.unwrap();
        let result = verifier
            .run(
                "MATCH (n:ShutdownWrite) RETURN n.value",
                &crate::message::Metadata::new(),
                &crate::message::Metadata::new(),
                false,
            )
            .await
            .unwrap();
        assert!(result.rows.is_empty());
        verifier.finish_auto_commit().await.unwrap();
    }

    #[tokio::test]
    async fn explicit_transaction_multiplexes_query_ids_over_tcp() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: None,
            limits: crate::BoltLimits::default(),
        };
        let server = BoltServer::bind(config).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut stream = TcpStream::connect(address).await.unwrap();
        negotiate(&mut stream).await;
        authenticate(&mut stream).await;
        assert!(matches!(
            send(
                &mut stream,
                PackValue::Structure {
                    tag: 0x11,
                    fields: vec![PackValue::Map(std::collections::BTreeMap::new())],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        let first_run = send(
            &mut stream,
            PackValue::Structure {
                tag: 0x10,
                fields: vec![
                    PackValue::String("UNWIND [1, 2, 3] AS x RETURN x".into()),
                    PackValue::Map(std::collections::BTreeMap::new()),
                    PackValue::Map(std::collections::BTreeMap::new()),
                ],
            },
        )
        .await;
        assert!(matches!(
            first_run,
            PackValue::Structure { tag: 0x70, fields }
                if matches!(fields.as_slice(), [PackValue::Map(metadata)]
                    if metadata.get("qid") == Some(&PackValue::Integer(0)))
        ));

        write(
            &mut stream,
            PackValue::Structure {
                tag: 0x3F,
                fields: vec![PackValue::Map(std::collections::BTreeMap::from([
                    ("n".into(), PackValue::Integer(1)),
                    ("qid".into(), PackValue::Integer(0)),
                ]))],
            },
        )
        .await;
        assert_eq!(
            receive(&mut stream).await,
            PackValue::Structure {
                tag: 0x71,
                fields: vec![PackValue::List(vec![PackValue::Integer(1)])],
            }
        );
        assert!(matches!(
            receive(&mut stream).await,
            PackValue::Structure { tag: 0x70, fields }
                if matches!(fields.as_slice(), [PackValue::Map(metadata)]
                    if metadata.get("has_more") == Some(&PackValue::Boolean(true)))
        ));

        let second_run = send(
            &mut stream,
            PackValue::Structure {
                tag: 0x10,
                fields: vec![
                    PackValue::String("RETURN 20 AS x".into()),
                    PackValue::Map(std::collections::BTreeMap::new()),
                    PackValue::Map(std::collections::BTreeMap::new()),
                ],
            },
        )
        .await;
        assert!(matches!(
            second_run,
            PackValue::Structure { tag: 0x70, fields }
                if matches!(fields.as_slice(), [PackValue::Map(metadata)]
                    if metadata.get("qid") == Some(&PackValue::Integer(1)))
        ));

        write(
            &mut stream,
            PackValue::Structure {
                tag: 0x3F,
                fields: vec![PackValue::Map(std::collections::BTreeMap::from([(
                    "n".into(),
                    PackValue::Integer(-1),
                )]))],
            },
        )
        .await;
        assert_eq!(
            receive(&mut stream).await,
            PackValue::Structure {
                tag: 0x71,
                fields: vec![PackValue::List(vec![PackValue::Integer(20)])],
            }
        );
        assert!(matches!(
            receive(&mut stream).await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        write(
            &mut stream,
            PackValue::Structure {
                tag: 0x3F,
                fields: vec![PackValue::Map(std::collections::BTreeMap::from([
                    ("n".into(), PackValue::Integer(-1)),
                    ("qid".into(), PackValue::Integer(0)),
                ]))],
            },
        )
        .await;
        for expected in [2, 3] {
            assert_eq!(
                receive(&mut stream).await,
                PackValue::Structure {
                    tag: 0x71,
                    fields: vec![PackValue::List(vec![PackValue::Integer(expected)])],
                }
            );
        }
        assert!(matches!(
            receive(&mut stream).await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            send(
                &mut stream,
                PackValue::Structure {
                    tag: 0x12,
                    fields: vec![],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn unsupported_byte_parameter_fails_and_reset_recovers_connection() {
        let directory = tempfile::tempdir().unwrap();
        Neo4jStorage::initialize_if_empty(directory.path()).unwrap();
        let config = BoltServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            advertised_addr: "127.0.0.1:7687".parse().unwrap(),
            database_path: directory.path().to_path_buf(),
            auth: None,
            tls: None,
            limits: crate::BoltLimits::default(),
        };
        let server = BoltServer::bind(config).await.unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let task = tokio::spawn(server.serve(shutdown.clone()));

        let mut stream = TcpStream::connect(address).await.unwrap();
        negotiate(&mut stream).await;
        authenticate(&mut stream).await;

        let failure = send(
            &mut stream,
            PackValue::Structure {
                tag: 0x10,
                fields: vec![
                    PackValue::String("RETURN $payload".into()),
                    PackValue::Map(std::collections::BTreeMap::from([(
                        "payload".into(),
                        PackValue::Bytes(vec![0x01, 0x02, 0x03]),
                    )])),
                    PackValue::Map(std::collections::BTreeMap::new()),
                ],
            },
        )
        .await;
        let PackValue::Structure { tag, fields } = failure else {
            panic!("expected FAILURE response");
        };
        assert_eq!(tag, 0x7F);
        assert!(matches!(
            fields.as_slice(),
            [PackValue::Map(metadata)]
                if metadata.get("code") == Some(&PackValue::String(
                    "Neo.ClientError.Statement.ArgumentError".into()
                ))
                && matches!(metadata.get("message"), Some(PackValue::String(message))
                    if message.contains("parameters.payload")
                        && message.contains("byte arrays"))
        ));

        assert!(matches!(
            send(
                &mut stream,
                PackValue::Structure {
                    tag: 0x10,
                    fields: vec![
                        PackValue::String("RETURN 1".into()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                    ],
                },
            )
            .await,
            PackValue::Structure { tag: 0x7E, .. }
        ));
        assert!(matches!(
            send(
                &mut stream,
                PackValue::Structure {
                    tag: 0x0F,
                    fields: vec![],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            send(
                &mut stream,
                PackValue::Structure {
                    tag: 0x10,
                    fields: vec![
                        PackValue::String("RETURN 42 AS answer".into()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                        PackValue::Map(std::collections::BTreeMap::new()),
                    ],
                },
            )
            .await,
            PackValue::Structure { tag: 0x70, .. }
        ));
        assert!(matches!(
            send(
                &mut stream,
                PackValue::Structure {
                    tag: 0x3F,
                    fields: vec![PackValue::Map(std::collections::BTreeMap::from([(
                        "n".into(),
                        PackValue::Integer(-1),
                    )]))],
                },
            )
            .await,
            PackValue::Structure {
                tag: 0x71,
                fields
            } if fields == vec![PackValue::List(vec![PackValue::Integer(42)])]
        ));
        assert!(matches!(
            {
                let ChunkFrame::Message(payload) =
                    chunk::read_frame(&mut stream, 4096, 16).await.unwrap()
                else {
                    panic!("expected stream summary");
                };
                packstream::decode(&payload, PackstreamLimits::default()).unwrap()
            },
            PackValue::Structure { tag: 0x70, .. }
        ));

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }
}
