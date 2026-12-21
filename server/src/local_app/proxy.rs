//! Configures the local application proxy.
use std::{net::SocketAddr, sync::Arc};

use hudsucker::{
    certificate_authority::RcgenAuthority,
    hyper::{Request, Uri},
    rustls::crypto::aws_lc_rs,
    Body, HttpContext, HttpHandler, Proxy, RequestOrResponse,
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle};

use parking_lot::RwLock;

use crate::{
    api::cursor::proxy::UPSTREAM_URL_HEADER,
    cursor::{
        inference::{is_run_inference_path, RunInferenceService},
        services::tab::is_tab_path,
    },
    store::TabMode,
    Error, Result,
};

use super::{
    ca::LoadedCa,
    proxy_release::{self, ProxyRelease},
    settings,
};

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
                tab_mode,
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
    tab_mode: Arc<RwLock<TabMode>>,
    run_inference: Option<RunInferenceService>,
}

impl HttpHandler for CursorRelay {
    async fn handle_request(
        &mut self,
        _ctx: &HttpContext,
        mut request: Request<Body>,
    ) -> RequestOrResponse {
        let original = request.uri().clone();
        let host = original.host().unwrap_or_default();
        if is_cursor_host(host) && is_run_inference_path(original.path()) {
            if let Some(service) = &self.run_inference {
                return RequestOrResponse::Response(service.handle(request).await);
            }
        }
        let is_local_token = super::request_uses_local_cursor_token(request.headers());
        let locally_routed =
            should_route_locally(original.path(), *self.tab_mode.read(), is_local_token);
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
        }
        request.into()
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

pub fn is_cursor_host(host: &str) -> bool {
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    host.ends_with(".cursor.sh")
}

fn should_route_locally(path: &str, tab_mode: TabMode, is_local_token: bool) -> bool {
    crate::api::cursor::routes::is_local_path(path)
        || (is_local_token && crate::api::cursor::routes::is_local_token_only_path(path))
        || (is_tab_path(path) && tab_mode != TabMode::Direct)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_cli_transport_and_model_metadata_routes_stay_local() {
        for path in [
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
                should_route_locally(path, TabMode::Direct, true),
                "{path} must stay local for local-token sessions"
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
                !should_route_locally(path, TabMode::Direct, true),
                "{path} must pass through to preserve Cursor local_loop and server config"
            );
            assert!(
                !should_route_locally(path, TabMode::Direct, false),
                "{path} must pass through for real Cursor accounts"
            );
        }
    }
}
