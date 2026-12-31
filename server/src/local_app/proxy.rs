//! Configures the local application proxy.
use std::{
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures_util::{stream, Stream, StreamExt};
use hudsucker::{
    certificate_authority::RcgenAuthority,
    hyper::{body::Body as HyperBody, header, Method, Request, Response, StatusCode, Uri},
    hyper_util::rt::TokioIo,
    rustls::crypto::aws_lc_rs,
    Body, Error as ProxyError, HttpContext, HttpHandler, Proxy, RequestOrResponse,
};
use parking_lot::RwLock;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::JoinHandle,
};

use crate::{
    api::cursor::proxy::{remove_hop_by_hop_headers, UPSTREAM_URL_HEADER},
    cursor::{
        inference::{is_run_inference_path, RunInferenceService},
        services::tab::is_tab_path,
    },
    network::{
        is_loopback_host, NetworkClients, UpstreamProxy, UpstreamProxyAuth, UpstreamProxyScheme,
    },
    store::TabMode,
    Error, Result,
};

use super::{
    ca::LoadedCa,
    proxy_release::{self, ProxyRelease},
    settings,
};

const UPSTREAM_TUNNEL_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONNECT_RESPONSE_BYTES: usize = 16 * 1024;
const SLOW_PASSTHROUGH_THRESHOLD_MS: u128 = 10_000;

trait AsyncTunnelStream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncTunnelStream for T {}

struct UpstreamTunnel {
    stream: Box<dyn AsyncTunnelStream>,
    leading_bytes: Vec<u8>,
}

#[derive(Default)]
pub struct ProxyRuntime {
    url: Option<String>,
    port: Option<u16>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
    release: Option<ProxyRelease>,
}

impl ProxyRuntime {
    pub fn running(&self) -> bool {
        self.task.as_ref().is_some_and(|task| !task.is_finished())
    }
    pub fn url(&self) -> Option<String> {
        self.running().then(|| self.url.clone()).flatten()
    }
    pub fn port(&self) -> Option<u16> {
        if self.running() {
            self.port
        } else {
            None
        }
    }

    pub async fn start(
        &mut self,
        backend: SocketAddr,
        ca: LoadedCa,
        requested_port: u16,
        tab_mode: Arc<RwLock<TabMode>>,
        clients: NetworkClients,
        run_inference: Option<RunInferenceService>,
    ) -> Result<(String, u16)> {
        if let Some(url) = self.url() {
            return Ok((url, self.port.unwrap_or_default()));
        }
        self.stop().await?;
        let listener = bind_proxy_listener(requested_port).await?;
        let address = listener.local_addr()?;
        let url = format!("http://{address}");
        let (stop, done) = oneshot::channel();
        let authority = RcgenAuthority::new(ca.issuer, 1_000, aws_lc_rs::default_provider());
        let proxy = Proxy::builder()
            .with_listener(listener)
            .with_ca(authority)
            .with_rustls_connector(aws_lc_rs::default_provider())
            .with_http_handler(CursorRelay {
                backend,
                local_proxy_port: address.port(),
                tab_mode,
                clients,
                run_inference,
            })
            .with_graceful_shutdown(async move {
                let _ = done.await;
            })
            .build()
            .map_err(|error| Error::Store(format!("build Cursor proxy: {error}")))?;
        self.release = proxy_release::arm(&url)?;
        self.stop = Some(stop);
        self.url = Some(url.clone());
        self.port = Some(address.port());
        self.task = Some(tokio::spawn(async move {
            if let Err(error) = proxy.start().await {
                tracing::error!(%error, "Cursor proxy stopped unexpectedly");
            }
        }));
        Ok((url, address.port()))
    }

    pub async fn stop(&mut self) -> Result<()> {
        let cleanup = self
            .url
            .take()
            .map_or(Ok(()), |url| settings::clear_proxy_settings(&url));
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(mut task) = self.task.take() {
            if tokio::time::timeout(std::time::Duration::from_secs(5), &mut task)
                .await
                .is_err()
            {
                task.abort();
            }
        }
        self.port = None;
        if let Some(release) = self.release.take() {
            if cleanup.is_ok() {
                release.disarm().await;
            }
        }
        cleanup
    }
}

async fn bind_proxy_listener(requested_port: u16) -> Result<TcpListener> {
    let requested = SocketAddr::from(([127, 0, 0, 1], requested_port));
    match TcpListener::bind(requested).await {
        Ok(listener) => Ok(listener),
        Err(error) if requested_port != 0 => {
            tracing::warn!(%requested, %error, "configured proxy port unavailable; selecting a random port");
            Ok(TcpListener::bind("127.0.0.1:0").await?)
        }
        Err(error) => Err(error.into()),
    }
}

#[derive(Clone)]
struct CursorRelay {
    backend: SocketAddr,
    local_proxy_port: u16,
    tab_mode: Arc<RwLock<TabMode>>,
    clients: NetworkClients,
    run_inference: Option<RunInferenceService>,
}

impl CursorRelay {
    async fn route_request(&mut self, mut request: Request<Body>) -> RequestOrResponse {
        let original = request.uri().clone();
        if request.method() == Method::CONNECT {
            if let Some(authority) = original.authority() {
                if !is_cursor_host(authority.host()) {
                    let authority = authority.as_str().to_owned();
                    return match self.tunnel_connect_via_proxy(request, &authority).await {
                        Ok(response) => RequestOrResponse::Response(response),
                        Err(request) => (*request).into(),
                    };
                }
            }
            return request.into();
        }

        let host = original.host().unwrap_or_default();
        if is_cursor_host(host) && is_run_inference_path(original.path()) {
            if let Some(service) = &self.run_inference {
                return RequestOrResponse::Response(service.handle(request).await);
            }
        }
        let locally_routed = should_route_locally(original.path(), *self.tab_mode.read());
        if is_cursor_host(host) && locally_routed {
            if let Ok(value) = original.to_string().parse() {
                request.headers_mut().insert(UPSTREAM_URL_HEADER, value);
            }
            let path = original
                .path_and_query()
                .map(|value| value.as_str())
                .unwrap_or("/");
            if let Ok(uri) = format!("http://{}{}", self.backend, path).parse::<Uri>() {
                *request.uri_mut() = uri;
            }
            return request.into();
        }
        if !is_websocket_upgrade(&request)
            && matches!(original.scheme_str(), Some("http" | "https"))
            && original.authority().is_some()
            && (is_cursor_host(host) || !is_loopback_host(host))
        {
            return RequestOrResponse::Response(self.forward_passthrough(request).await);
        }
        request.into()
    }

    async fn tunnel_connect_via_proxy(
        &self,
        request: Request<Body>,
        authority: &str,
    ) -> std::result::Result<Response<Body>, Box<Request<Body>>> {
        let upstream_proxy = match self
            .clients
            .connect_proxy_for(authority, self.local_proxy_port)
            .await
        {
            Ok(Some(proxy)) => proxy,
            Ok(None) => return Err(Box::new(request)),
            Err(error) => {
                tracing::warn!(
                    %authority,
                    error = %crate::error::error_detail(&error),
                    "failed resolving upstream proxy for CONNECT tunnel"
                );
                return Ok(bad_gateway("upstream proxy configuration unavailable"));
            }
        };

        let tunnel = match open_upstream_tunnel(&upstream_proxy, authority).await {
            Ok(tunnel) => tunnel,
            Err(error) => {
                tracing::warn!(
                    %authority,
                    proxy = %upstream_proxy.display_addr(),
                    error = %error,
                    "upstream proxy CONNECT tunnel failed"
                );
                return Ok(bad_gateway("upstream proxy tunnel failed"));
            }
        };

        let authority = authority.to_owned();
        let on_upgrade = hudsucker::hyper::upgrade::on(request);
        tokio::spawn(async move {
            match on_upgrade.await {
                Ok(upgraded) => {
                    let mut client = TokioIo::new(upgraded);
                    let mut upstream = tunnel.stream;
                    if !tunnel.leading_bytes.is_empty() {
                        if let Err(error) = client.write_all(&tunnel.leading_bytes).await {
                            tracing::debug!(
                                %authority,
                                %error,
                                "failed forwarding leading upstream tunnel bytes"
                            );
                            return;
                        }
                    }
                    if let Err(error) =
                        tokio::io::copy_bidirectional(&mut client, &mut upstream).await
                    {
                        tracing::debug!(
                            %authority,
                            %error,
                            "upstream proxy tunnel closed with error"
                        );
                    }
                }
                Err(error) => {
                    tracing::debug!(%authority, %error, "CONNECT client upgrade failed");
                }
            }
        });
        Ok(Response::new(Body::empty()))
    }

    async fn forward_passthrough(&self, request: Request<Body>) -> Response<Body> {
        let started = Instant::now();
        let (parts, body) = request.into_parts();
        let method = parts.method;
        let url = parts.uri.to_string();
        let mut headers = parts.headers;
        let use_h2 = requires_http2_passthrough(parts.uri.host().unwrap_or_default(), &headers);
        headers.remove(header::HOST);
        remove_hop_by_hop_headers(&mut headers);
        if !use_h2 {
            join_cookie_headers(&mut headers);
        }

        let client = match if use_h2 {
            self.clients.passthrough_h2_client().await
        } else {
            self.clients.passthrough_client().await
        } {
            Ok(client) => client,
            Err(error) => {
                let detail = crate::error::error_detail(&error);
                tracing::warn!(
                    %method,
                    %url,
                    error = %detail,
                    "failed building passthrough HTTP client"
                );
                return bad_gateway("upstream client unavailable");
            }
        };

        let mut builder = client.request(method.clone(), &url).headers(headers);
        if !body.is_end_stream() && body.size_hint().exact() != Some(0) {
            let stream = body_data_stream(body)
                .map(|chunk| chunk.map_err(|error| std::io::Error::other(error.to_string())));
            builder = builder.body(reqwest::Body::wrap_stream(stream));
        }

        let upstream = match builder.send().await {
            Ok(response) => response,
            Err(error) => {
                let detail = crate::error::error_detail(&Error::from(error));
                tracing::warn!(
                    %method,
                    %url,
                    elapsed_ms = started.elapsed().as_millis(),
                    error = %detail,
                    "Cursor proxy passthrough request failed"
                );
                return bad_gateway("upstream passthrough request failed");
            }
        };

        let status = upstream.status();
        let mut response_headers = upstream.headers().clone();
        remove_hop_by_hop_headers(&mut response_headers);
        let elapsed_ms = started.elapsed().as_millis();
        if !status.is_success() || elapsed_ms >= SLOW_PASSTHROUGH_THRESHOLD_MS {
            tracing::warn!(
                %method,
                %url,
                %status,
                elapsed_ms,
                "forwarded Cursor proxy passthrough request"
            );
        } else {
            tracing::debug!(
                %method,
                %url,
                %status,
                elapsed_ms,
                "forwarded Cursor proxy passthrough request"
            );
        }

        let stream = upstream
            .bytes_stream()
            .map(|chunk| chunk.map_err(|error| ProxyError::from(std::io::Error::other(error))));
        let mut response = Response::new(Body::from_stream(stream));
        *response.status_mut() = status;
        *response.headers_mut() = response_headers;
        response
    }
}

impl HttpHandler for CursorRelay {
    async fn handle_request(
        &mut self,
        _ctx: &HttpContext,
        request: Request<Body>,
    ) -> RequestOrResponse {
        self.route_request(request).await
    }

    async fn should_intercept_connect(
        &mut self,
        _ctx: &HttpContext,
        request: &Request<Body>,
    ) -> bool {
        request
            .uri()
            .authority()
            .is_some_and(|authority| is_cursor_host(authority.host()))
    }

    async fn should_intercept_tls(
        &mut self,
        _ctx: &HttpContext,
        hello: hudsucker::rustls::server::ClientHello<'_>,
    ) -> bool {
        hello.server_name().is_some_and(is_cursor_host)
    }
}

fn is_websocket_upgrade(request: &Request<Body>) -> bool {
    request
        .headers()
        .get(header::UPGRADE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
}

fn requires_http2_passthrough(host: &str, headers: &header::HeaderMap) -> bool {
    let is_grpc = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value
                .trim()
                .get(..16)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case("application/grpc"))
        });
    if is_grpc {
        return true;
    }
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host == "api5.cursor.sh" || host.ends_with(".api5.cursor.sh")
}

fn join_cookie_headers(headers: &mut header::HeaderMap) {
    if headers.get_all(header::COOKIE).iter().count() <= 1 {
        return;
    }
    let mut joined = Vec::new();
    for value in headers.get_all(header::COOKIE) {
        if !joined.is_empty() {
            joined.extend_from_slice(b"; ");
        }
        joined.extend_from_slice(value.as_bytes());
    }
    if let Ok(value) = header::HeaderValue::from_bytes(&joined) {
        headers.insert(header::COOKIE, value);
    }
}

fn bad_gateway(message: &str) -> Response<Body> {
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Body::from(message.to_owned()))
        .expect("static 502 response always builds")
}

pub(crate) fn body_data_stream(
    mut body: Body,
) -> impl Stream<Item = std::result::Result<Bytes, ProxyError>> + Send + 'static {
    stream::poll_fn(move |cx| loop {
        match Pin::new(&mut body).poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Ok(data) = frame.into_data() {
                    if !data.is_empty() {
                        return Poll::Ready(Some(Ok(data)));
                    }
                }
            }
            Poll::Ready(Some(Err(error))) => return Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => return Poll::Pending,
        }
    })
}

async fn open_upstream_tunnel(
    proxy: &UpstreamProxy,
    authority: &str,
) -> std::result::Result<UpstreamTunnel, String> {
    tokio::time::timeout(
        UPSTREAM_TUNNEL_TIMEOUT,
        open_upstream_tunnel_inner(proxy, authority),
    )
    .await
    .map_err(|_| {
        format!(
            "timed out after {}s establishing tunnel via {}",
            UPSTREAM_TUNNEL_TIMEOUT.as_secs(),
            proxy.display_addr()
        )
    })?
}

async fn open_upstream_tunnel_inner(
    proxy: &UpstreamProxy,
    authority: &str,
) -> std::result::Result<UpstreamTunnel, String> {
    let tcp = TcpStream::connect((proxy.host.as_str(), proxy.port))
        .await
        .map_err(|error| format!("connect upstream proxy {}: {error}", proxy.display_addr()))?;
    let _ = tcp.set_nodelay(true);
    match proxy.scheme {
        UpstreamProxyScheme::Http => http_connect_handshake(tcp, authority, &proxy.auth).await,
        UpstreamProxyScheme::Https => {
            let connector = native_tls::TlsConnector::new()
                .map_err(|error| format!("initialize TLS connector for HTTPS proxy: {error}"))?;
            let tls = tokio_native_tls::TlsConnector::from(connector)
                .connect(&proxy.host, tcp)
                .await
                .map_err(|error| {
                    format!(
                        "TLS handshake with HTTPS proxy {}: {error}",
                        proxy.display_addr()
                    )
                })?;
            http_connect_handshake(tls, authority, &proxy.auth).await
        }
        UpstreamProxyScheme::Socks5 | UpstreamProxyScheme::Socks5h => {
            socks5_connect_handshake(tcp, authority, &proxy.auth).await
        }
    }
}

async fn http_connect_handshake<S>(
    mut stream: S,
    authority: &str,
    auth: &UpstreamProxyAuth,
) -> std::result::Result<UpstreamTunnel, String>
where
    S: AsyncTunnelStream + 'static,
{
    let (host, port) = split_authority(authority)?;
    let target = format_authority(&host, port);
    let mut request = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n");
    if let UpstreamProxyAuth::Basic(header_value) = auth {
        request.push_str("Proxy-Authorization: ");
        request.push_str(header_value);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|error| format!("write CONNECT request: {error}"))?;

    let mut buffer = Vec::with_capacity(256);
    let mut chunk = [0_u8; 512];
    let header_end = loop {
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|error| format!("read CONNECT response: {error}"))?;
        if read == 0 {
            return Err("upstream proxy closed connection before CONNECT response".into());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(pos) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break pos + 4;
        }
        if buffer.len() > MAX_CONNECT_RESPONSE_BYTES {
            return Err("upstream proxy CONNECT response header exceeded limit".into());
        }
    };

    let status_line_end = buffer[..header_end]
        .windows(2)
        .position(|window| window == b"\r\n")
        .unwrap_or(header_end);
    let status_line = std::str::from_utf8(&buffer[..status_line_end]).unwrap_or_default();
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or_default();
    let status_code = parts
        .next()
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or_default();
    if !version.starts_with("HTTP/") || !(200..300).contains(&status_code) {
        return Err(format!(
            "upstream proxy rejected CONNECT {target}: {status_line}"
        ));
    }

    let leading_bytes = buffer[header_end..].to_vec();
    Ok(UpstreamTunnel {
        stream: Box::new(stream),
        leading_bytes,
    })
}

async fn socks5_connect_handshake(
    mut stream: TcpStream,
    authority: &str,
    auth: &UpstreamProxyAuth,
) -> std::result::Result<UpstreamTunnel, String> {
    let (host, port) = split_authority(authority)?;
    let greeting: &[u8] = match auth {
        UpstreamProxyAuth::UserPass { .. } => &[0x05, 0x02, 0x00, 0x02],
        _ => &[0x05, 0x01, 0x00],
    };
    stream
        .write_all(greeting)
        .await
        .map_err(|error| format!("write SOCKS5 greeting: {error}"))?;

    let mut method_reply = [0_u8; 2];
    stream
        .read_exact(&mut method_reply)
        .await
        .map_err(|error| format!("read SOCKS5 greeting reply: {error}"))?;
    if method_reply[0] != 0x05 {
        return Err(format!("invalid SOCKS5 version {}", method_reply[0]));
    }
    match method_reply[1] {
        0x00 => {}
        0x02 => {
            let UpstreamProxyAuth::UserPass { username, password } = auth else {
                return Err("SOCKS5 proxy requested username/password authentication".into());
            };
            let user_bytes = username.as_bytes();
            let pass_bytes = password.as_bytes();
            if user_bytes.len() > u8::MAX as usize || pass_bytes.len() > u8::MAX as usize {
                return Err("SOCKS5 credentials exceed 255 bytes".into());
            }
            let mut auth_req = Vec::with_capacity(3 + user_bytes.len() + pass_bytes.len());
            auth_req.push(0x01);
            auth_req.push(user_bytes.len() as u8);
            auth_req.extend_from_slice(user_bytes);
            auth_req.push(pass_bytes.len() as u8);
            auth_req.extend_from_slice(pass_bytes);
            stream
                .write_all(&auth_req)
                .await
                .map_err(|error| format!("write SOCKS5 credentials: {error}"))?;
            let mut auth_reply = [0_u8; 2];
            stream
                .read_exact(&mut auth_reply)
                .await
                .map_err(|error| format!("read SOCKS5 auth reply: {error}"))?;
            if auth_reply[1] != 0x00 {
                return Err("SOCKS5 proxy rejected credentials".into());
            }
        }
        other => {
            return Err(format!(
                "SOCKS5 proxy rejected authentication method (0x{other:02x})"
            ));
        }
    }

    let mut connect_req = Vec::with_capacity(32 + host.len());
    connect_req.extend_from_slice(&[0x05, 0x01, 0x00]);
    match host.parse::<IpAddr>() {
        Ok(IpAddr::V4(ipv4)) => {
            connect_req.push(0x01);
            connect_req.extend_from_slice(&ipv4.octets());
        }
        Ok(IpAddr::V6(ipv6)) => {
            connect_req.push(0x04);
            connect_req.extend_from_slice(&ipv6.octets());
        }
        Err(_) => {
            let host_bytes = host.as_bytes();
            if host_bytes.len() > u8::MAX as usize {
                return Err(format!("SOCKS5 target host exceeds 255 bytes: {host}"));
            }
            connect_req.push(0x03);
            connect_req.push(host_bytes.len() as u8);
            connect_req.extend_from_slice(host_bytes);
        }
    }
    connect_req.extend_from_slice(&port.to_be_bytes());
    stream
        .write_all(&connect_req)
        .await
        .map_err(|error| format!("write SOCKS5 CONNECT request: {error}"))?;

    let mut reply_head = [0_u8; 4];
    stream
        .read_exact(&mut reply_head)
        .await
        .map_err(|error| format!("read SOCKS5 CONNECT reply: {error}"))?;
    if reply_head[0] != 0x05 || reply_head[1] != 0x00 {
        return Err(format!(
            "SOCKS5 proxy rejected CONNECT {authority} (rep=0x{:02x})",
            reply_head[1]
        ));
    }
    let drain_len = match reply_head[3] {
        0x01 => 4 + 2,
        0x04 => 16 + 2,
        0x03 => {
            let mut len = [0_u8; 1];
            stream
                .read_exact(&mut len)
                .await
                .map_err(|error| format!("read SOCKS5 domain length: {error}"))?;
            usize::from(len[0]) + 2
        }
        atyp => return Err(format!("unknown SOCKS5 address type 0x{atyp:02x}")),
    };
    let mut discard = vec![0_u8; drain_len];
    stream
        .read_exact(&mut discard)
        .await
        .map_err(|error| format!("read SOCKS5 bind address: {error}"))?;

    Ok(UpstreamTunnel {
        stream: Box::new(stream),
        leading_bytes: Vec::new(),
    })
}

fn split_authority(authority: &str) -> std::result::Result<(String, u16), String> {
    let uri = format!("https://{authority}/")
        .parse::<Uri>()
        .map_err(|error| format!("invalid CONNECT authority {authority}: {error}"))?;
    let host = uri
        .host()
        .ok_or_else(|| format!("missing host in CONNECT authority {authority}"))?
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_owned();
    let port = uri.port_u16().unwrap_or(443);
    Ok((host, port))
}

fn format_authority(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub fn is_cursor_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host.ends_with(".cursor.sh")
}

fn should_route_locally(path: &str, tab_mode: TabMode) -> bool {
    crate::api::cursor::routes::is_local_path(path)
        || (is_tab_path(path) && tab_mode != TabMode::Direct)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_cli_transport_and_model_metadata_routes_stay_local() {
        for path in [
            "/aiserver.v1.InferenceService/RecordAgentFollowupClassification",
            "/aiserver.v1.InferenceService/RecordAgentPostTurnLabeling",
            "/agent.v1.AgentService/GetDefaultModelForCli",
            "/aiserver.v1.AiService/GetDefaultModelForCli",
            "/aiserver.v1.AiService/GetDefaultModel",
            "/aiserver.v1.AiService/GetDefaultModelNudgeData",
            "/agent.v1.AgentService/GetNewChatNudgeParameterizedModelPicker",
            "/aiserver.v1.AuthService/GetUserMeta",
            "/auth/full_stripe_profile",
            "/auth/stripe_profile",
        ] {
            assert!(
                should_route_locally(path, TabMode::Direct),
                "{path} must stay local"
            );
        }
        for path in [
            "/aiserver.v1.AiService/GetServerConfig",
            "/aiserver.v1.ServerConfigService/GetServerConfig",
            "/aiserver.v1.AnalyticsService/BootstrapStatsig",
            "/aiserver.v1.AiService/AvailableDocs",
            "/aiserver.v1.DashboardService/GetEffectiveUserPlugins",
            "/aiserver.v1.DashboardService/GetUserPrivacyMode",
            "/agent.v1.AgentService/UpdateConversationMetadata",
        ] {
            assert!(
                !should_route_locally(path, TabMode::Direct),
                "{path} must pass through to preserve Cursor local_loop and server config"
            );
        }
    }

    #[tokio::test]
    async fn cursor_passthrough_forwards_via_configured_upstream_proxy() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let (seen_tx, seen_rx) = oneshot::channel::<String>();
        let upstream_task = tokio::spawn(async move {
            let (mut socket, _) = upstream_listener.accept().await.unwrap();
            let mut buf = [0_u8; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = seen_tx.send(req);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Encoding: gzip\r\nContent-Length: 4\r\nConnection: close\r\n\r\nraw!",
                )
                .await
                .unwrap();
        });

        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}", dir.path().join("test.db").display());
        let store = crate::store::Store::connect(&db_url).await.unwrap();
        store
            .set_proxy_settings(crate::store::ProxySettingsInput {
                mode: crate::store::ProxyMode::Custom,
                address: format!("http://{upstream_addr}"),
                auth_enabled: false,
                username: String::new(),
                password: None,
            })
            .await
            .unwrap();
        let clients = NetworkClients::new(store);
        let mut relay = CursorRelay {
            backend: SocketAddr::from(([127, 0, 0, 1], 1)),
            local_proxy_port: 53944,
            tab_mode: Arc::new(RwLock::new(TabMode::Direct)),
            clients,
            run_inference: None,
        };
        let request = Request::builder()
            .method(Method::POST)
            .uri("http://api2.cursor.sh/aiserver.v1.AiService/GetServerConfig")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap();

        let response = match relay.route_request(request).await {
            RequestOrResponse::Response(response) => response,
            RequestOrResponse::Request(_) => panic!("expected passthrough response"),
        };

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CONTENT_ENCODING).unwrap(),
            "gzip",
            "transparent passthrough must preserve Content-Encoding without decompressing"
        );
        let mut body = Vec::new();
        let mut stream = body_data_stream(response.into_body());
        while let Some(chunk) = stream.next().await {
            body.extend_from_slice(&chunk.unwrap());
        }
        assert_eq!(body, b"raw!");

        let seen = seen_rx.await.unwrap();
        assert!(
            seen.starts_with("POST http://api2.cursor.sh/aiserver.v1.AiService/GetServerConfig "),
            "unexpected upstream proxy request: {seen}"
        );
        upstream_task.await.unwrap();
    }

    #[tokio::test]
    async fn non_cursor_connect_tunnels_through_http_upstream_proxy() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let (seen_tx, seen_rx) = oneshot::channel::<String>();
        let upstream_task = tokio::spawn(async move {
            let (mut socket, _) = upstream_listener.accept().await.unwrap();
            let mut buf = [0_u8; 1024];
            let n = socket.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).into_owned();
            let _ = seen_tx.send(req);
            socket
                .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            let mut payload = [0_u8; 4];
            socket.read_exact(&mut payload).await.unwrap();
            assert_eq!(&payload, b"ping");
            socket.write_all(b"pong").await.unwrap();
        });

        let proxy = UpstreamProxy {
            scheme: UpstreamProxyScheme::Http,
            host: upstream_addr.ip().to_string(),
            port: upstream_addr.port(),
            auth: UpstreamProxyAuth::Basic("Basic dXNlcjpwYXNz".into()),
        };
        let mut tunnel = open_upstream_tunnel(&proxy, "metrics.cursor.com:443")
            .await
            .unwrap();
        assert!(tunnel.leading_bytes.is_empty());
        tunnel.stream.write_all(b"ping").await.unwrap();
        let mut reply = [0_u8; 4];
        tunnel.stream.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"pong");

        let seen = seen_rx.await.unwrap();
        assert!(seen.starts_with("CONNECT metrics.cursor.com:443 HTTP/1.1\r\n"));
        assert!(seen.contains("Proxy-Authorization: Basic dXNlcjpwYXNz\r\n"));
        upstream_task.await.unwrap();
    }

    #[tokio::test]
    async fn http_connect_handshake_defaults_port_and_rejects_non_http_replies() {
        assert_eq!(format_authority("example.com", 443), "example.com:443");
        assert_eq!(format_authority("::1", 443), "[::1]:443");

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 512];
            let n = socket.read(&mut buf).await.unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            assert!(req.starts_with("CONNECT example.com:443 HTTP/1.1\r\n"));
            socket.write_all(b"GARBAGE 200 OK\r\n\r\n").await.unwrap();
        });
        let proxy = UpstreamProxy {
            scheme: UpstreamProxyScheme::Http,
            host: addr.ip().to_string(),
            port: addr.port(),
            auth: UpstreamProxyAuth::None,
        };
        let err = open_upstream_tunnel(&proxy, "example.com")
            .await
            .err()
            .expect("non-HTTP status line must be rejected");
        assert!(err.contains("rejected CONNECT example.com:443"), "{err}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn non_cursor_connect_tunnels_through_socks5_upstream_proxy() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        let upstream_task = tokio::spawn(async move {
            let (mut socket, _) = upstream_listener.accept().await.unwrap();
            let mut greeting = [0_u8; 4];
            socket.read_exact(&mut greeting).await.unwrap();
            assert_eq!(greeting, [0x05, 0x02, 0x00, 0x02]);
            socket.write_all(&[0x05, 0x02]).await.unwrap();

            let mut auth_head = [0_u8; 2];
            socket.read_exact(&mut auth_head).await.unwrap();
            assert_eq!(auth_head[0], 0x01);
            let mut user = vec![0_u8; usize::from(auth_head[1])];
            socket.read_exact(&mut user).await.unwrap();
            let mut plen = [0_u8; 1];
            socket.read_exact(&mut plen).await.unwrap();
            let mut pass = vec![0_u8; usize::from(plen[0])];
            socket.read_exact(&mut pass).await.unwrap();
            assert_eq!(user, b"alice");
            assert_eq!(pass, b"secret");
            socket.write_all(&[0x01, 0x00]).await.unwrap();

            let mut req_head = [0_u8; 5];
            socket.read_exact(&mut req_head).await.unwrap();
            assert_eq!(&req_head[..4], &[0x05, 0x01, 0x00, 0x03]);
            let mut domain = vec![0_u8; usize::from(req_head[4])];
            socket.read_exact(&mut domain).await.unwrap();
            assert_eq!(domain, b"metrics.cursor.com");
            let mut port = [0_u8; 2];
            socket.read_exact(&mut port).await.unwrap();
            assert_eq!(u16::from_be_bytes(port), 443);
            socket
                .write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x1f, 0x90])
                .await
                .unwrap();

            let mut payload = [0_u8; 5];
            socket.read_exact(&mut payload).await.unwrap();
            assert_eq!(&payload, b"hello");
            socket.write_all(b"world").await.unwrap();
        });

        let proxy = UpstreamProxy {
            scheme: UpstreamProxyScheme::Socks5h,
            host: upstream_addr.ip().to_string(),
            port: upstream_addr.port(),
            auth: UpstreamProxyAuth::UserPass {
                username: "alice".into(),
                password: "secret".into(),
            },
        };
        let mut tunnel = open_upstream_tunnel(&proxy, "metrics.cursor.com:443")
            .await
            .unwrap();
        tunnel.stream.write_all(b"hello").await.unwrap();
        let mut reply = [0_u8; 5];
        tunnel.stream.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"world");
        upstream_task.await.unwrap();
    }

    #[tokio::test]
    async fn body_data_stream_skips_empty_data_frames() {
        let chunks = vec![
            Ok::<Bytes, ProxyError>(Bytes::new()),
            Ok(Bytes::from_static(b"hello")),
            Ok(Bytes::new()),
            Ok(Bytes::from_static(b" world")),
        ];
        let body = Body::from_stream(stream::iter(chunks));
        let collected = body_data_stream(body)
            .map(|item| item.unwrap())
            .collect::<Vec<_>>()
            .await;
        assert_eq!(
            collected,
            vec![Bytes::from_static(b"hello"), Bytes::from_static(b" world")]
        );
    }

    #[test]
    fn join_cookie_headers_combines_multiple_http2_cookies() {
        let mut headers = header::HeaderMap::new();
        headers.append(header::COOKIE, header::HeaderValue::from_static("a=1"));
        headers.append(header::COOKIE, header::HeaderValue::from_static("b=2"));
        join_cookie_headers(&mut headers);
        let values = headers.get_all(header::COOKIE).iter().collect::<Vec<_>>();
        assert_eq!(values, vec![&header::HeaderValue::from_static("a=1; b=2")]);
    }

    #[tokio::test]
    async fn http_connect_handshake_tolerates_non_utf8_proxy_response_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0_u8; 512];
            let _ = socket.read(&mut buf).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 Connection Established\r\nX-Proxy-Note: \xff\xfe\r\n\r\n")
                .await
                .unwrap();
        });
        let proxy = UpstreamProxy {
            scheme: UpstreamProxyScheme::Http,
            host: addr.ip().to_string(),
            port: addr.port(),
            auth: UpstreamProxyAuth::None,
        };
        let tunnel = open_upstream_tunnel(&proxy, "example.com:443")
            .await
            .expect("valid 200 status line must succeed despite non-UTF-8 headers");
        assert!(tunnel.leading_bytes.is_empty());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn cursor_passthrough_preserves_http1_framing_merges_cookies_and_strips_hop_headers() {
        let dir = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite://{}", dir.path().join("framing.db").display());
        let store = crate::store::Store::connect(&db_url).await.unwrap();

        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();
        store
            .set_proxy_settings(crate::store::ProxySettingsInput {
                mode: crate::store::ProxyMode::Custom,
                address: format!("http://{proxy_addr}"),
                auth_enabled: false,
                username: String::new(),
                password: None,
            })
            .await
            .unwrap();
        let clients = NetworkClients::new(store);
        let mut relay = CursorRelay {
            backend: SocketAddr::from(([127, 0, 0, 1], 1)),
            local_proxy_port: 53944,
            tab_mode: Arc::new(RwLock::new(TabMode::Direct)),
            clients,
            run_inference: None,
        };

        // Case 1: Content-Length + streaming body (with empty chunks) + multi-Cookie + Proxy-Connection.
        let (seen1_tx, seen1_rx) = oneshot::channel::<String>();
        let (seen2_tx, seen2_rx) = oneshot::channel::<String>();
        let server = tokio::spawn(async move {
            // Request 1: fixed Content-Length (5 bytes)
            let (mut s1, _) = proxy_listener.accept().await.unwrap();
            let mut buf1 = Vec::new();
            let mut tmp = [0_u8; 1024];
            loop {
                let n = s1.read(&mut tmp).await.unwrap();
                assert!(n > 0);
                buf1.extend_from_slice(&tmp[..n]);
                if let Some(end) = buf1.windows(4).position(|w| w == b"\r\n\r\n") {
                    if buf1.len() >= end + 4 + 5 {
                        break;
                    }
                }
            }
            let _ = seen1_tx.send(String::from_utf8_lossy(&buf1).into_owned());
            s1.write_all(
                b"HTTP/1.1 200 OK\r\nProxy-Connection: keep-alive\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
            )
            .await
            .unwrap();

            // Request 2: chunked streaming body without Content-Length
            let (mut s2, _) = proxy_listener.accept().await.unwrap();
            let mut buf2 = Vec::new();
            loop {
                let n = s2.read(&mut tmp).await.unwrap();
                assert!(n > 0);
                buf2.extend_from_slice(&tmp[..n]);
                if buf2.windows(5).any(|w| w == b"0\r\n\r\n") {
                    break;
                }
            }
            let _ = seen2_tx.send(String::from_utf8_lossy(&buf2).into_owned());
            s2.write_all(
                b"HTTP/1.1 200 OK\r\nProxy-Connection: keep-alive\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndone",
            )
            .await
            .unwrap();
        });

        let req1 = Request::builder()
            .method(Method::POST)
            .uri("http://api2.cursor.sh/aiserver.v1.AiService/FixedBody")
            .header(header::CONTENT_LENGTH, "5")
            .header(header::COOKIE, "a=1")
            .header(header::COOKIE, "b=2")
            .header("proxy-connection", "keep-alive")
            .body(Body::from_stream(stream::iter(vec![
                Ok::<Bytes, ProxyError>(Bytes::new()),
                Ok(Bytes::from_static(b"he")),
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"llo")),
            ])))
            .unwrap();
        let resp1 = match relay.route_request(req1).await {
            RequestOrResponse::Response(response) => response,
            RequestOrResponse::Request(_) => panic!("expected passthrough response"),
        };
        assert_eq!(resp1.status(), StatusCode::OK);
        assert!(resp1.headers().get("proxy-connection").is_none());

        let seen1 = seen1_rx.await.unwrap();
        let (head1, body1) = seen1.split_once("\r\n\r\n").unwrap();
        let head1_lower = head1.to_ascii_lowercase();
        assert!(head1.starts_with(
            "POST http://api2.cursor.sh/aiserver.v1.AiService/FixedBody HTTP/1.1\r\n"
        ));
        assert!(head1_lower.contains("content-length: 5"), "{head1}");
        assert!(!head1_lower.contains("transfer-encoding:"), "{head1}");
        assert!(!head1_lower.contains("proxy-connection:"), "{head1}");
        assert_eq!(
            head1_lower.matches("\r\ncookie:").count(),
            1,
            "multiple Cookie headers must merge into one HTTP/1.1 header: {head1}"
        );
        assert!(head1_lower.contains("\r\ncookie: a=1; b=2"), "{head1}");
        assert_eq!(body1, "hello");

        let req2 = Request::builder()
            .method(Method::POST)
            .uri("http://api2.cursor.sh/aiserver.v1.AiService/ChunkedBody")
            .body(Body::from_stream(stream::iter(vec![
                Ok::<Bytes, ProxyError>(Bytes::new()),
                Ok(Bytes::from_static(b"foo")),
                Ok(Bytes::new()),
                Ok(Bytes::from_static(b"bar")),
            ])))
            .unwrap();
        let resp2 = match relay.route_request(req2).await {
            RequestOrResponse::Response(response) => response,
            RequestOrResponse::Request(_) => panic!("expected passthrough response"),
        };
        assert_eq!(resp2.status(), StatusCode::OK);
        assert!(resp2.headers().get("proxy-connection").is_none());

        let seen2 = seen2_rx.await.unwrap();
        let (head2, body2) = seen2.split_once("\r\n\r\n").unwrap();
        let head2_lower = head2.to_ascii_lowercase();
        assert!(
            head2_lower.contains("transfer-encoding: chunked"),
            "{head2}"
        );
        assert!(!head2_lower.contains("content-length:"), "{head2}");
        assert_eq!(body2, "3\r\nfoo\r\n3\r\nbar\r\n0\r\n\r\n");
        server.await.unwrap();
    }

    #[test]
    fn requires_http2_passthrough_matches_grpc_and_api5_hosts() {
        let empty = header::HeaderMap::new();
        assert!(requires_http2_passthrough(
            "agentn.global.api5.cursor.sh",
            &empty
        ));
        assert!(requires_http2_passthrough("api5.cursor.sh", &empty));
        assert!(!requires_http2_passthrough("api2.cursor.sh", &empty));
        assert!(!requires_http2_passthrough(
            "us-only.gcpp.cursor.sh",
            &empty
        ));

        let mut grpc = header::HeaderMap::new();
        grpc.insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/grpc+proto"),
        );
        assert!(requires_http2_passthrough("api2.cursor.sh", &grpc));

        let mut connect = header::HeaderMap::new();
        connect.insert(
            header::CONTENT_TYPE,
            header::HeaderValue::from_static("application/proto"),
        );
        assert!(!requires_http2_passthrough("api2.cursor.sh", &connect));
    }
}
