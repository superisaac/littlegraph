use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use littlegraph_core::Graph;
use rmcp::transport::{
    streamable_http_server::session::never::NeverSessionManager, StreamableHttpServerConfig,
    StreamableHttpService,
};
use tokio::sync::Semaphore;

use crate::handler::McpHandler;
use crate::{AuthContext, CancellationToken, McpAuth, McpServerConfig, McpServerError, Result};

#[derive(Clone)]
struct AppState {
    auth: Option<McpAuth>,
    requests: Arc<Semaphore>,
}

/// A bound Neo4j-compatible MCP listener.
pub struct McpServer {
    listener: std::net::TcpListener,
    config: Arc<McpServerConfig>,
    tls: Option<RustlsConfig>,
}

impl McpServer {
    /// Validate database and TLS access and bind the configured listener.
    pub async fn bind(config: McpServerConfig) -> Result<Self> {
        config.validate()?;
        let database_path = config.database_path.clone();
        tokio::task::spawn_blocking(move || Graph::open_neo4j_writable(database_path))
            .await
            .map_err(|error| McpServerError::Database(format!("validation task failed: {error}")))?
            .map_err(|error| McpServerError::Database(error.to_string()))?;

        let tls = match &config.tls {
            Some(tls) => {
                let mut certificates =
                    tokio::fs::read(&tls.certificate_file)
                        .await
                        .map_err(|error| {
                            McpServerError::InvalidConfiguration(format!(
                                "failed to read TLS certificate file {}: {error}",
                                tls.certificate_file.display()
                            ))
                        })?;
                if let Some(ca_file) = &tls.ca_file {
                    let ca = tokio::fs::read(ca_file).await.map_err(|error| {
                        McpServerError::InvalidConfiguration(format!(
                            "failed to read TLS CA file {}: {error}",
                            ca_file.display()
                        ))
                    })?;
                    certificates.push(b'\n');
                    certificates.extend(ca);
                }
                let key = tokio::fs::read(&tls.certificate_file)
                    .await
                    .map_err(|error| {
                        McpServerError::InvalidConfiguration(format!(
                            "failed to read TLS private key file {}: {error}",
                            tls.certificate_file.display()
                        ))
                    })?;
                Some(
                    RustlsConfig::from_pem(certificates, key)
                        .await
                        .map_err(|error| {
                            McpServerError::InvalidConfiguration(format!(
                                "failed to load MCP TLS configuration: {error}"
                            ))
                        })?,
                )
            }
            None => None,
        };

        let listener = std::net::TcpListener::bind(config.listen_addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            config: Arc::new(config),
            tls,
        })
    }

    /// Return the actual bound address, including an assigned port for port zero.
    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Serve MCP requests until cancellation.
    pub async fn serve(self, shutdown: CancellationToken) -> Result<()> {
        let local_addr = self.listener.local_addr()?;
        let protocol_shutdown = CancellationToken::new();
        let handler = McpHandler::new(
            self.config.database_path.clone(),
            self.config.limits.clone(),
            protocol_shutdown.clone(),
        );
        let allowed_hosts = allowed_hosts(local_addr, &self.config.allowed_hosts);
        let service = StreamableHttpService::new(
            move || Ok(handler.clone()),
            Arc::new(NeverSessionManager::default()),
            StreamableHttpServerConfig::default()
                .with_legacy_session_mode(false)
                .with_json_response(true)
                .with_sse_keep_alive(None)
                .with_max_request_body_bytes(self.config.limits.max_request_bytes)
                .with_allowed_hosts(allowed_hosts)
                .with_cancellation_token(protocol_shutdown.clone()),
        );

        let state = AppState {
            auth: self.config.auth.clone(),
            requests: Arc::new(Semaphore::new(self.config.limits.max_concurrent_requests)),
        };
        let mcp = Router::new()
            .route_service("/mcp", service.clone())
            .route_service("/mcp/", service)
            .layer(middleware::from_fn_with_state(state, protect_mcp));
        let router = Router::new().route("/healthz", get(healthz)).merge(mcp);

        let handle = axum_server::Handle::new();
        let shutdown_handle = handle.clone();
        let shutdown_signal = shutdown.clone();
        let grace = self.config.limits.shutdown_grace_period;
        let shutdown_task = tokio::spawn(async move {
            shutdown_signal.cancelled().await;
            protocol_shutdown.cancel();
            shutdown_handle.graceful_shutdown(Some(grace));
        });

        let result = if let Some(tls) = self.tls {
            let acceptor = RustlsAcceptor::new(tls)
                .handshake_timeout(self.config.limits.tls_handshake_timeout);
            axum_server::from_tcp(self.listener)?
                .acceptor(acceptor)
                .handle(handle)
                .serve(router.into_make_service())
                .await
        } else {
            axum_server::from_tcp(self.listener)?
                .handle(handle)
                .serve(router.into_make_service())
                .await
        };
        shutdown_task.abort();
        result.map_err(|error| McpServerError::Http(error.to_string()))
    }
}

async fn healthz() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"status":"ok"}"#,
    )
        .into_response()
}

async fn protect_mcp(State(state): State<AppState>, mut request: Request, next: Next) -> Response {
    if request.method() == Method::OPTIONS {
        let mut response = StatusCode::NO_CONTENT.into_response();
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("POST, OPTIONS"),
        );
        response.headers_mut().insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static(
                "Content-Type, Authorization, Mcp-Session-Id, MCP-Protocol-Version",
            ),
        );
        return response;
    }
    if request.method() != Method::POST {
        let mut response = (StatusCode::METHOD_NOT_ALLOWED, "Method Not Allowed").into_response();
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("POST, OPTIONS"));
        return response;
    }
    match authenticate(&state.auth, request.headers()) {
        Ok(auth) => {
            request.extensions_mut().insert(auth);
        }
        Err(error) => {
            return match error {
                AuthError::Malformed => {
                    (StatusCode::BAD_REQUEST, "Malformed Authorization header").into_response()
                }
                AuthError::Unauthorized => unauthorized(),
            };
        }
    }
    let Ok(_permit) = state.requests.clone().try_acquire_owned() else {
        return (StatusCode::SERVICE_UNAVAILABLE, "MCP server is busy").into_response();
    };
    next.run(request).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthError {
    Malformed,
    Unauthorized,
}

fn authenticate(
    expected: &Option<McpAuth>,
    headers: &HeaderMap,
) -> std::result::Result<AuthContext, AuthError> {
    let Some(expected) = expected else {
        return Ok(AuthContext { read_only: false });
    };
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(value) = values.next() else {
        return Err(AuthError::Unauthorized);
    };
    if values.next().is_some() {
        return Err(AuthError::Malformed);
    }
    let value = value.to_str().map_err(|_| AuthError::Malformed)?;
    let Some((scheme, credential)) = value.trim().split_once(' ') else {
        return Err(AuthError::Malformed);
    };
    if credential.is_empty() || credential.contains(' ') {
        return Err(AuthError::Malformed);
    }
    let authenticated = if scheme.eq_ignore_ascii_case("Bearer") {
        expected.authenticate("", credential)
    } else if scheme.eq_ignore_ascii_case("Basic") {
        let decoded = BASE64_STANDARD
            .decode(credential)
            .map_err(|_| AuthError::Malformed)?;
        let decoded = std::str::from_utf8(&decoded).map_err(|_| AuthError::Malformed)?;
        let (username, password) = decoded.split_once(':').ok_or(AuthError::Malformed)?;
        expected.authenticate(username, password)
    } else {
        return Err(AuthError::Malformed);
    };
    authenticated.ok_or(AuthError::Unauthorized)
}

fn unauthorized() -> Response {
    let mut response = (StatusCode::UNAUTHORIZED, "Unauthorized").into_response();
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Basic realm=\"littlegraph\", Bearer"),
    );
    response
}

fn allowed_hosts(address: SocketAddr, configured: &[String]) -> Vec<String> {
    let mut hosts = configured.to_vec();
    hosts.push(address.ip().to_string());
    hosts.push(address.to_string());
    if address.ip().is_loopback() || address.ip().is_unspecified() {
        hosts.push("localhost".into());
        hosts.push(format!("localhost:{}", address.port()));
        hosts.push("127.0.0.1".into());
        hosts.push(format!("127.0.0.1:{}", address.port()));
        hosts.push("::1".into());
        hosts.push(format!("[::1]:{}", address.port()));
    }
    hosts.sort();
    hosts.dedup();
    hosts
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;
    use std::sync::Arc;

    use littlegraph_core::Neo4jStorage;
    use rcgen::{CertificateParams, KeyPair};
    use rustls::pki_types::ServerName;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_rustls::TlsConnector;

    use super::*;
    use crate::{McpLimits, McpTlsConfig};

    #[tokio::test]
    async fn serves_mcp_health_over_tls_with_a_combined_pem_bundle() {
        let directory = tempfile::tempdir().unwrap();
        let database = directory.path().join("neo4j");
        Neo4jStorage::initialize_if_empty(&database).unwrap();
        let key = KeyPair::generate().unwrap();
        let certificate = CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let pem_path = directory.path().join("server.pem");
        let mut pem_file = std::fs::File::create(&pem_path).unwrap();
        write!(pem_file, "{}{}", certificate.pem(), key.serialize_pem()).unwrap();

        let server = McpServer::bind(McpServerConfig {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            allowed_hosts: Vec::new(),
            database_path: database,
            auth: None,
            tls: Some(McpTlsConfig {
                certificate_file: pem_path,
                ca_file: None,
            }),
            limits: McpLimits::default(),
        })
        .await
        .unwrap();
        let address = server.local_addr().unwrap();
        let shutdown = CancellationToken::new();
        let serve_shutdown = shutdown.clone();
        let task = tokio::spawn(server.serve(serve_shutdown));

        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate.der().clone()).unwrap();
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let tcp = tokio::net::TcpStream::connect(address).await.unwrap();
        let mut tls = TlsConnector::from(Arc::new(client))
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        tls.write_all(
            format!("GET /healthz HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
        let mut response = Vec::new();
        tls.read_to_end(&mut response).await.unwrap();
        assert!(response.starts_with(b"HTTP/1.1 200"));
        assert!(response
            .windows(br#"{"status":"ok"}"#.len())
            .any(|window| window == br#"{"status":"ok"}"#));

        shutdown.cancel();
        task.await.unwrap().unwrap();
    }

    #[test]
    fn allowed_hosts_preserve_configured_authorities_for_wildcard_listeners() {
        let hosts = allowed_hosts(
            "0.0.0.0:3000".parse().unwrap(),
            &["graph.example:3000".into()],
        );
        assert!(hosts.contains(&"graph.example:3000".to_owned()));
        assert!(hosts.contains(&"localhost:3000".to_owned()));
        assert!(hosts.contains(&"127.0.0.1:3000".to_owned()));
    }

    #[test]
    fn basic_and_bearer_auth_distinguish_malformed_and_incorrect_credentials() {
        let expected =
            Some(McpAuth::from_lines([(1, "rw:alice:secret"), (2, "ro::token")]).unwrap());
        let mut headers = HeaderMap::new();
        assert_eq!(
            authenticate(&expected, &headers),
            Err(AuthError::Unauthorized)
        );

        headers.insert(header::AUTHORIZATION, "bearer token".parse().unwrap());
        assert_eq!(
            authenticate(&expected, &headers),
            Ok(AuthContext { read_only: true })
        );

        headers.insert(
            header::AUTHORIZATION,
            "Basic YWxpY2U6c2VjcmV0".parse().unwrap(),
        );
        assert_eq!(
            authenticate(&expected, &headers),
            Ok(AuthContext { read_only: false })
        );

        headers.insert(header::AUTHORIZATION, "Bearer wrong-token".parse().unwrap());
        assert_eq!(
            authenticate(&expected, &headers),
            Err(AuthError::Unauthorized)
        );

        headers.insert(header::AUTHORIZATION, "Bearer token extra".parse().unwrap());
        assert_eq!(authenticate(&expected, &headers), Err(AuthError::Malformed));

        let response = unauthorized();
        assert_eq!(
            response.headers()[header::WWW_AUTHENTICATE],
            "Basic realm=\"littlegraph\", Bearer"
        );
    }
}
