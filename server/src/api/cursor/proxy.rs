//! Selects local handling or the configured official Cursor upstream.
use std::time::{Duration, Instant};

use axum::{
    body::{to_bytes, Body, Bytes},
    extract::Extension,
    http::{header, Request, Response},
};

use super::routes;
use crate::Result;

const CURSOR_UPSTREAM: &str = "https://api2.cursor.sh";
const CURSOR_RESPONSE_HEADERS_TIMEOUT: Duration = Duration::from_secs(20);
const SLOW_UPSTREAM_THRESHOLD_MS: u128 = 10_000;
const SLOW_LONG_LIVED_THRESHOLD_MS: u128 = 30_000;
pub const UPSTREAM_URL_HEADER: &str = "x-server-upstream-url";

#[derive(Clone)]
pub struct CursorProxy {
    clients: crate::network::NetworkClients,
    upstream: String,
}

pub struct BufferedResponse {
    pub status: axum::http::StatusCode,
    pub headers: axum::http::HeaderMap,
    pub body: Bytes,
}

impl BufferedResponse {
    pub fn into_response(self) -> Response<Body> {
        let body = self.body.clone();
        self.with_body(body)
    }

    pub fn with_body(mut self, body: Bytes) -> Response<Body> {
        self.headers.insert(
            header::CONTENT_LENGTH,
            body.len()
                .to_string()
                .parse()
                .expect("body length is always a valid header value"),
        );
        let mut response = Response::new(Body::from(body));
        *response.status_mut() = self.status;
        *response.headers_mut() = self.headers;
        response
    }
}

impl CursorProxy {
    pub fn cursor(clients: crate::network::NetworkClients) -> Self {
        Self {
            clients,
            upstream: CURSOR_UPSTREAM.into(),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_upstream(clients: crate::network::NetworkClients, upstream: String) -> Self {
        Self { clients, upstream }
    }

    async fn client(&self) -> Result<reqwest::Client> {
        self.clients.cursor_client().await
    }
}

pub async fn forward(
    Extension(proxy): Extension<CursorProxy>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    forward_request(&proxy, request, None).await
}

pub(crate) async fn forward_to_service(
    proxy: &CursorProxy,
    request: Request<Body>,
    service_url: &str,
) -> Result<Response<Body>> {
    forward_request(proxy, request, Some(service_url)).await
}

async fn forward_request(
    proxy: &CursorProxy,
    request: Request<Body>,
    service_url: Option<&str>,
) -> Result<Response<Body>> {
    let started = Instant::now();
    let (parts, body) = request.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map_or("/", |value| value.as_str())
        .to_owned();
    let url = match service_url {
        Some(service_url) => format!("{}{}", service_url.trim_end_matches('/'), path),
        None => upstream_url(&parts.headers, &proxy.upstream, &path)?,
    };

    let mut headers = parts.headers;
    headers.remove(UPSTREAM_URL_HEADER);
    headers.remove(header::HOST);
    remove_hop_by_hop_headers(&mut headers);

    let client = proxy.client().await?;
    let upstream = send_upstream(
        client
            .request(parts.method.clone(), url)
            .headers(headers)
            .body(reqwest::Body::wrap_stream(body.into_data_stream())),
        response_headers_timeout(&path),
    )
    .await;

    let upstream = match upstream {
        Ok(response) => response,
        Err(error) => {
            tracing::error!(
                method = %parts.method,
                path,
                elapsed_ms = started.elapsed().as_millis(),
                error = %crate::error::error_detail(&error),
                "Cursor upstream request failed"
            );
            return Err(error);
        }
    };

    let status = upstream.status();
    let mut response_headers = upstream.headers().clone();
    remove_hop_by_hop_headers(&mut response_headers);
    let mut response = Response::new(Body::from_stream(upstream.bytes_stream()));
    *response.status_mut() = status;
    *response.headers_mut() = response_headers;

    let elapsed_ms = started.elapsed().as_millis();
    let slow_threshold_ms = if is_long_lived_upstream_path(&path) {
        SLOW_LONG_LIVED_THRESHOLD_MS
    } else {
        SLOW_UPSTREAM_THRESHOLD_MS
    };
    if !status.is_success() || elapsed_ms >= slow_threshold_ms {
        tracing::warn!(
            method = %parts.method,
            path,
            %status,
            elapsed_ms,
            "forwarded Cursor backend request"
        );
    } else {
        tracing::debug!(
            method = %parts.method,
            path,
            %status,
            elapsed_ms,
            "forwarded Cursor backend request"
        );
    }
    Ok(response)
}

pub async fn forward_buffered(
    proxy: &CursorProxy,
    request: Request<Body>,
) -> Result<BufferedResponse> {
    let started = Instant::now();
    let (parts, body) = request.into_parts();
    let method = parts.method;
    let path = parts
        .uri
        .path_and_query()
        .map_or("/", |value| value.as_str())
        .to_owned();
    let url = upstream_url(&parts.headers, &proxy.upstream, &path)?;
    let mut headers = parts.headers;
    headers.remove(UPSTREAM_URL_HEADER);
    headers.remove(header::HOST);
    remove_hop_by_hop_headers(&mut headers);
    headers.insert(
        "connect-accept-encoding",
        axum::http::HeaderValue::from_static("identity"),
    );
    headers.insert(
        header::ACCEPT_ENCODING,
        axum::http::HeaderValue::from_static("identity"),
    );
    let body = to_bytes(body, usize::MAX)
        .await
        .map_err(|error| crate::Error::Protocol(format!("cannot read request body: {error}")))?;
    let result = async {
        let client = proxy.client().await?;
        let upstream = match send_upstream(
            client
                .request(method.clone(), &url)
                .headers(headers.clone())
                .body(body.clone()),
            Some(CURSOR_RESPONSE_HEADERS_TIMEOUT),
        )
        .await
        {
            Ok(response) => response,
            Err(error) if is_transient_connect_error(&error) => {
                tracing::debug!(
                    %method,
                    path,
                    error = %crate::error::error_detail(&error),
                    "retrying transient Cursor buffered upstream connect failure once"
                );
                send_upstream(
                    client
                        .request(method.clone(), &url)
                        .headers(headers)
                        .body(body),
                    Some(CURSOR_RESPONSE_HEADERS_TIMEOUT),
                )
                .await?
            }
            Err(error) => return Err(error),
        };
        let status = upstream.status();
        let mut headers = upstream.headers().clone();
        remove_hop_by_hop_headers(&mut headers);
        let body = upstream.bytes().await?;
        Ok::<_, crate::Error>(BufferedResponse {
            status,
            headers,
            body,
        })
    }
    .await;
    let buffered = match result {
        Ok(buffered) => buffered,
        Err(error) => {
            tracing::warn!(
                %method,
                path,
                elapsed_ms = started.elapsed().as_millis(),
                error = %crate::error::error_detail(&error),
                "Cursor buffered upstream request failed"
            );
            return Err(error);
        }
    };
    let elapsed_ms = started.elapsed().as_millis();
    if !buffered.status.is_success() || elapsed_ms >= SLOW_UPSTREAM_THRESHOLD_MS {
        tracing::warn!(
            %method,
            path,
            status = %buffered.status,
            elapsed_ms,
            "forwarded Cursor buffered backend request"
        );
    }
    Ok(buffered)
}

fn is_transient_connect_error(error: &crate::Error) -> bool {
    matches!(error, crate::Error::Http(inner) if inner.is_connect())
}

fn is_long_lived_upstream_path(path: &str) -> bool {
    let path = path.split('?').next().unwrap_or(path);
    matches!(
        path,
        routes::BIDI_APPEND | routes::RUN_INFERENCE_SSE | routes::WRITE_GIT_COMMIT_MESSAGE
    )
}

fn response_headers_timeout(path: &str) -> Option<Duration> {
    (!is_long_lived_upstream_path(path)).then_some(CURSOR_RESPONSE_HEADERS_TIMEOUT)
}

async fn send_upstream(
    request: reqwest::RequestBuilder,
    header_timeout: Option<Duration>,
) -> Result<reqwest::Response> {
    let Some(header_timeout) = header_timeout else {
        return Ok(request.send().await?);
    };
    match tokio::time::timeout(header_timeout, request.send()).await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(error)) => Err(error.into()),
        Err(_) => Err(crate::Error::Provider(format!(
            "Cursor upstream timed out after {} seconds waiting for response headers",
            header_timeout.as_secs()
        ))),
    }
}

fn upstream_url(headers: &axum::http::HeaderMap, fallback: &str, path: &str) -> Result<String> {
    let Some(value) = headers.get(UPSTREAM_URL_HEADER) else {
        return Ok(format!("{fallback}{path}"));
    };
    let value = value
        .to_str()
        .map_err(|error| crate::Error::Protocol(format!("invalid upstream URL header: {error}")))?;
    let url = reqwest::Url::parse(value)
        .map_err(|error| crate::Error::Protocol(format!("invalid upstream URL: {error}")))?;
    let host = url.host_str().unwrap_or_default();
    if url.scheme() != "https" || !crate::local_app::proxy_host_allowed(host) {
        return Err(crate::Error::Protocol(
            "upstream URL must target a Cursor HTTPS host".into(),
        ));
    }
    Ok(url.into())
}

pub(crate) fn remove_hop_by_hop_headers(headers: &mut axum::http::HeaderMap) {
    let connection_headers = headers
        .get(header::CONNECTION)
        .and_then(|value| value.to_str().ok())
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    for name in connection_headers {
        headers.remove(name);
    }
    for name in [
        header::CONNECTION,
        header::PROXY_AUTHENTICATE,
        header::PROXY_AUTHORIZATION,
        header::TE,
        header::TRAILER,
        header::TRANSFER_ENCODING,
        header::UPGRADE,
    ] {
        headers.remove(name);
    }
    headers.remove("keep-alive");
    headers.remove("proxy-connection");
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{response_headers_timeout, send_upstream, CURSOR_RESPONSE_HEADERS_TIMEOUT};
    use crate::api::cursor::routes;

    #[test]
    fn long_lived_paths_skip_short_response_header_timeout() {
        assert_eq!(response_headers_timeout(routes::BIDI_APPEND), None);
        assert_eq!(
            response_headers_timeout(&format!("{}?foo=bar", routes::BIDI_APPEND)),
            None
        );
        assert_eq!(response_headers_timeout(routes::RUN_INFERENCE_SSE), None);
        assert_eq!(
            response_headers_timeout(routes::WRITE_GIT_COMMIT_MESSAGE),
            None
        );
        assert_eq!(
            response_headers_timeout(routes::GET_TEAMS),
            Some(CURSOR_RESPONSE_HEADERS_TIMEOUT)
        );
    }

    #[tokio::test]
    async fn header_wait_stops_when_the_upstream_never_replies() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let started = Instant::now();
        let error = send_upstream(
            reqwest::Client::new().get(format!("http://{address}/")),
            Some(Duration::from_millis(200)),
        )
        .await
        .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert!(error.to_string().contains("waiting for response headers"));
        assert!(!super::is_transient_connect_error(&error));
    }

    #[tokio::test]
    async fn connect_refused_error_is_classified_as_transient_connect_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let error = send_upstream(
            reqwest::Client::new().get(format!("http://{address}/")),
            Some(Duration::from_secs(2)),
        )
        .await
        .unwrap_err();
        assert!(super::is_transient_connect_error(&error), "{error}");
    }
}
