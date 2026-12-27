//! Owns reusable outbound HTTP clients configured from persisted proxy settings.

use std::{
    net::IpAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use base64::{engine::general_purpose::STANDARD, Engine};
use hyper_util::client::proxy::matcher::{Intercept, Matcher};
use tokio::sync::RwLock;

use crate::{
    store::{ProxySettingsSecret, Store},
    Error, Result,
};

const LOCAL_NO_PROXY: &str = "localhost,127.0.0.0/8,::1";
const CURSOR_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const CURSOR_POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const CURSOR_TCP_KEEPALIVE: Duration = Duration::from_secs(30);
const SYSTEM_PROXY_CACHE_TTL: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpstreamProxyScheme {
    Http,
    Https,
    Socks5,
    Socks5h,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpstreamProxyAuth {
    None,
    Basic(String),
    UserPass { username: String, password: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpstreamProxy {
    pub scheme: UpstreamProxyScheme,
    pub host: String,
    pub port: u16,
    pub auth: UpstreamProxyAuth,
}

impl UpstreamProxy {
    pub fn display_addr(&self) -> String {
        let scheme = match self.scheme {
            UpstreamProxyScheme::Http => "http",
            UpstreamProxyScheme::Https => "https",
            UpstreamProxyScheme::Socks5 => "socks5",
            UpstreamProxyScheme::Socks5h => "socks5h",
        };
        format!("{scheme}://{}:{}", self.host, self.port)
    }
}

#[derive(Clone)]
pub struct NetworkClients {
    store: Store,
    cache: Arc<RwLock<ClientCache>>,
}

#[derive(Default)]
struct ClientCache {
    default: Option<reqwest::Client>,
    cursor: Option<reqwest::Client>,
    passthrough: Option<reqwest::Client>,
    passthrough_h2: Option<reqwest::Client>,
    provider: Option<(Duration, reqwest::Client)>,
    proxy_settings: Option<ProxySettingsSecret>,
    system_matcher: Option<(Instant, Arc<Matcher>)>,
}

impl NetworkClients {
    pub fn new(store: Store) -> Self {
        Self {
            store,
            cache: Arc::new(RwLock::new(ClientCache::default())),
        }
    }

    pub async fn default_client(&self) -> Result<reqwest::Client> {
        if let Some(client) = self.cache.read().await.default.clone() {
            return Ok(client);
        }
        let mut cache = self.cache.write().await;
        if let Some(client) = cache.default.clone() {
            return Ok(client);
        }
        let client = client_builder(&self.store).await?.build()?;
        cache.default = Some(client.clone());
        Ok(client)
    }

    pub async fn cursor_client(&self) -> Result<reqwest::Client> {
        if let Some(client) = self.cache.read().await.cursor.clone() {
            return Ok(client);
        }
        let mut cache = self.cache.write().await;
        if let Some(client) = cache.cursor.clone() {
            return Ok(client);
        }
        let client = cursor_client_builder(&self.store).await?.build()?;
        cache.cursor = Some(client.clone());
        Ok(client)
    }

    /// Transparent passthrough client for local MITM forwarding that preserves
    /// upstream `Content-Encoding` and `Content-Length` headers untouched while
    /// honoring custom `outbound_proxy` and OS system proxy settings.
    ///
    /// Uses HTTP/1.1 upstream (matching hudsucker's native passthrough behavior)
    /// so unrelated concurrent Cursor RPCs are not multiplexed onto a single
    /// HTTP/2 connection where one reset or Envoy disconnect kills every in-flight
    /// request simultaneously.
    pub async fn passthrough_client(&self) -> Result<reqwest::Client> {
        if let Some(client) = self.cache.read().await.passthrough.clone() {
            return Ok(client);
        }
        let mut cache = self.cache.write().await;
        if let Some(client) = cache.passthrough.clone() {
            return Ok(client);
        }
        let client = passthrough_client_builder(&self.store)
            .await?
            .http1_only()
            .build()?;
        cache.passthrough = Some(client.clone());
        Ok(client)
    }

    /// HTTP/2-capable transparent passthrough client for endpoints or protocols
    /// that require HTTP/2 (such as gRPC and `*.api5.cursor.sh`).
    pub async fn passthrough_h2_client(&self) -> Result<reqwest::Client> {
        if let Some(client) = self.cache.read().await.passthrough_h2.clone() {
            return Ok(client);
        }
        let mut cache = self.cache.write().await;
        if let Some(client) = cache.passthrough_h2.clone() {
            return Ok(client);
        }
        let client = passthrough_client_builder(&self.store).await?.build()?;
        cache.passthrough_h2 = Some(client.clone());
        Ok(client)
    }

    async fn system_proxy_matcher(&self) -> Arc<Matcher> {
        if let Some((captured_at, matcher)) = self.cache.read().await.system_matcher.as_ref() {
            if captured_at.elapsed() < SYSTEM_PROXY_CACHE_TTL {
                return Arc::clone(matcher);
            }
        }
        let matcher = match tokio::task::spawn_blocking(Matcher::from_system).await {
            Ok(matcher) => Arc::new(matcher),
            Err(_) => Arc::new(Matcher::from_env()),
        };
        let mut cache = self.cache.write().await;
        cache.system_matcher = Some((Instant::now(), Arc::clone(&matcher)));
        matcher
    }

    async fn proxy_settings_secret(&self) -> Result<ProxySettingsSecret> {
        if let Some(settings) = self.cache.read().await.proxy_settings.clone() {
            return Ok(settings);
        }
        let mut cache = self.cache.write().await;
        if let Some(settings) = cache.proxy_settings.clone() {
            return Ok(settings);
        }
        let settings = self.store.proxy_settings_secret().await?;
        cache.proxy_settings = Some(settings.clone());
        Ok(settings)
    }

    /// Resolves the upstream proxy to use when opening a raw TCP tunnel for
    /// `CONNECT <authority>`. Returns `Ok(None)` when the destination should be
    /// connected directly (loopback, `NO_PROXY`, no proxy configured, or when
    /// the resolved proxy points back to our own local proxy port).
    pub async fn connect_proxy_for(
        &self,
        authority: &str,
        local_proxy_port: u16,
    ) -> Result<Option<UpstreamProxy>> {
        let Some(target_uri) = connect_target_uri(authority) else {
            return Ok(None);
        };
        if target_uri.host().is_some_and(is_loopback_host) {
            return Ok(None);
        }
        let settings = self.proxy_settings_secret().await?;
        if settings.mode.is_custom() {
            return Ok(resolve_custom_connect_proxy(
                &settings,
                &target_uri,
                local_proxy_port,
            ));
        }
        let matcher = self.system_proxy_matcher().await;
        Ok(resolve_connect_proxy_from_matcher(
            &matcher,
            &target_uri,
            local_proxy_port,
        ))
    }

    pub async fn provider_client(&self, timeout: Duration) -> Result<reqwest::Client> {
        if let Some((_, client)) = self
            .cache
            .read()
            .await
            .provider
            .as_ref()
            .filter(|(cached_timeout, _)| *cached_timeout == timeout)
        {
            return Ok(client.clone());
        }
        let mut cache = self.cache.write().await;
        if let Some((_, client)) = cache
            .provider
            .as_ref()
            .filter(|(cached_timeout, _)| *cached_timeout == timeout)
        {
            return Ok(client.clone());
        }
        let client = client_builder(&self.store)
            .await?
            .timeout(timeout)
            .build()?;
        cache.provider = Some((timeout, client.clone()));
        Ok(client)
    }

    pub async fn invalidate(&self) {
        *self.cache.write().await = ClientCache::default();
    }
}

async fn client_builder(store: &Store) -> Result<reqwest::ClientBuilder> {
    let settings = store.proxy_settings_secret().await?;
    // Use the platform TLS stack for compatibility with provider gateways that
    // only offer legacy TLS 1.2 cipher suites unsupported by rustls.
    let mut builder = reqwest::Client::builder().use_native_tls();
    if settings.mode.is_custom() {
        builder = builder.proxy(custom_proxy(&settings)?);
    }
    Ok(builder)
}

async fn cursor_client_builder(store: &Store) -> Result<reqwest::ClientBuilder> {
    Ok(client_builder(store)
        .await?
        .connect_timeout(CURSOR_CONNECT_TIMEOUT)
        .pool_idle_timeout(CURSOR_POOL_IDLE_TIMEOUT)
        .tcp_keepalive(CURSOR_TCP_KEEPALIVE)
        .redirect(reqwest::redirect::Policy::none()))
}

async fn passthrough_client_builder(store: &Store) -> Result<reqwest::ClientBuilder> {
    Ok(cursor_client_builder(store)
        .await?
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd())
}

fn custom_proxy(settings: &ProxySettingsSecret) -> Result<reqwest::Proxy> {
    let mut proxy = reqwest::Proxy::all(&settings.address)?
        .no_proxy(reqwest::NoProxy::from_string(LOCAL_NO_PROXY));
    if settings.auth_enabled {
        proxy = proxy.basic_auth(&settings.username, &settings.password);
    }
    Ok(proxy)
}

pub fn reject_self_proxy(address: &str, local_proxy_port: u16) -> Result<()> {
    if local_proxy_port == 0 {
        return Ok(());
    }
    let url = url::Url::parse(address)
        .map_err(|error| Error::Config(format!("invalid proxy address: {error}")))?;
    if url.port_or_known_default() == Some(local_proxy_port)
        && url.host_str().is_some_and(is_loopback_host)
    {
        return Err(Error::Config(
            "proxy address cannot point to the Cursor BYOK local proxy".into(),
        ));
    }
    Ok(())
}

pub fn is_loopback_host(host: &str) -> bool {
    let trimmed = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.');
    if trimmed.eq_ignore_ascii_case("localhost") {
        return true;
    }
    trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

fn connect_target_uri(authority: &str) -> Option<axum::http::Uri> {
    format!("https://{authority}/").parse().ok()
}

fn resolve_custom_connect_proxy(
    settings: &ProxySettingsSecret,
    target_uri: &axum::http::Uri,
    local_proxy_port: u16,
) -> Option<UpstreamProxy> {
    let matcher = Matcher::builder()
        .all(&settings.address)
        .no(LOCAL_NO_PROXY)
        .build();
    let intercept = matcher.intercept(target_uri)?;
    let explicit_auth = settings
        .auth_enabled
        .then_some((settings.username.as_str(), settings.password.as_str()));
    intercept_to_upstream_proxy(&intercept, explicit_auth, local_proxy_port)
}

fn resolve_connect_proxy_from_matcher(
    matcher: &Matcher,
    target_uri: &axum::http::Uri,
    local_proxy_port: u16,
) -> Option<UpstreamProxy> {
    let intercept = matcher.intercept(target_uri)?;
    intercept_to_upstream_proxy(&intercept, None, local_proxy_port)
}

fn intercept_to_upstream_proxy(
    intercept: &Intercept,
    explicit_auth: Option<(&str, &str)>,
    local_proxy_port: u16,
) -> Option<UpstreamProxy> {
    let uri = intercept.uri();
    let scheme = match uri.scheme_str()? {
        "http" => UpstreamProxyScheme::Http,
        "https" => UpstreamProxyScheme::Https,
        "socks5" => UpstreamProxyScheme::Socks5,
        "socks5h" => UpstreamProxyScheme::Socks5h,
        _ => return None,
    };
    let host = uri.host()?.trim_start_matches('[').trim_end_matches(']');
    let default_port = match scheme {
        UpstreamProxyScheme::Http => 80,
        UpstreamProxyScheme::Https => 443,
        UpstreamProxyScheme::Socks5 | UpstreamProxyScheme::Socks5h => 1080,
    };
    let port = uri.port_u16().unwrap_or(default_port);
    if local_proxy_port != 0 && port == local_proxy_port && is_loopback_host(host) {
        return None;
    }
    let auth = match (scheme, explicit_auth) {
        (UpstreamProxyScheme::Http | UpstreamProxyScheme::Https, Some((user, pass))) => {
            UpstreamProxyAuth::Basic(format!(
                "Basic {}",
                STANDARD.encode(format!("{user}:{pass}"))
            ))
        }
        (UpstreamProxyScheme::Socks5 | UpstreamProxyScheme::Socks5h, Some((user, pass))) => {
            UpstreamProxyAuth::UserPass {
                username: user.to_owned(),
                password: pass.to_owned(),
            }
        }
        (UpstreamProxyScheme::Http | UpstreamProxyScheme::Https, None) => intercept
            .basic_auth()
            .and_then(|value| value.to_str().ok())
            .map_or(UpstreamProxyAuth::None, |value| {
                UpstreamProxyAuth::Basic(value.to_owned())
            }),
        (UpstreamProxyScheme::Socks5 | UpstreamProxyScheme::Socks5h, None) => intercept
            .raw_auth()
            .map_or(UpstreamProxyAuth::None, |(user, pass)| {
                UpstreamProxyAuth::UserPass {
                    username: user.to_owned(),
                    password: pass.to_owned(),
                }
            }),
    };
    Some(UpstreamProxy {
        scheme,
        host: host.to_owned(),
        port,
        auth,
    })
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::store::ProxyMode;

    fn custom_settings(address: String) -> ProxySettingsSecret {
        ProxySettingsSecret {
            mode: ProxyMode::Custom,
            address,
            auth_enabled: false,
            username: String::new(),
            password: String::new(),
        }
    }

    #[test]
    fn rejects_only_own_loopback_proxy_port() {
        for address in [
            "http://localhost:15721",
            "http://localhost.:15721",
            "http://127.0.0.2:15721",
            "http://[::1]:15721",
        ] {
            assert!(reject_self_proxy(address, 15721).is_err(), "{address}");
        }
        assert!(reject_self_proxy("http://127.0.0.1:7890", 15721).is_ok());
        assert!(reject_self_proxy("http://192.168.1.2:15721", 15721).is_ok());
        assert!(reject_self_proxy("http://127.0.0.1:15721", 0).is_ok());
    }

    #[tokio::test]
    async fn custom_proxy_bypasses_loopback_destinations() {
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = proxy_listener.local_addr().unwrap();
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_address = target_listener.local_addr().unwrap();
        let target = tokio::spawn(async move {
            let (mut socket, _) = target_listener.accept().await.unwrap();
            let mut request = [0_u8; 1024];
            let _ = socket.read(&mut request).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });
        let settings = custom_settings(format!("http://{proxy_address}"));
        let client = reqwest::Client::builder()
            .proxy(custom_proxy(&settings).unwrap())
            .build()
            .unwrap();

        let body = client
            .get(format!("http://{target_address}"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert_eq!(body, "ok");
        target.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), proxy_listener.accept())
                .await
                .is_err(),
            "loopback destination unexpectedly reached the configured proxy"
        );
    }

    #[test]
    fn connect_proxy_resolution_honors_custom_auth_no_proxy_and_self_guard() {
        let http_settings = ProxySettingsSecret {
            mode: ProxyMode::Custom,
            address: "http://127.0.0.1:7897".into(),
            auth_enabled: true,
            username: "alice".into(),
            password: "secret".into(),
        };
        let target = connect_target_uri("metrics.cursor.com:443").unwrap();
        let resolved = resolve_custom_connect_proxy(&http_settings, &target, 53944).unwrap();
        assert_eq!(resolved.scheme, UpstreamProxyScheme::Http);
        assert_eq!(resolved.host, "127.0.0.1");
        assert_eq!(resolved.port, 7897);
        assert_eq!(
            resolved.auth,
            UpstreamProxyAuth::Basic(format!("Basic {}", STANDARD.encode("alice:secret")))
        );

        // Self-proxy port is rejected to prevent tunnel loops.
        assert!(resolve_custom_connect_proxy(&http_settings, &target, 7897).is_none());

        // Loopback destinations bypass custom proxies.
        let local_target = connect_target_uri("127.0.0.1:8080").unwrap();
        assert!(resolve_custom_connect_proxy(&http_settings, &local_target, 53944).is_none());

        // SOCKS5 proxy preserves raw username/password auth.
        let socks_settings = ProxySettingsSecret {
            mode: ProxyMode::Custom,
            address: "socks5h://bob:pw@127.0.0.1:1080".into(),
            auth_enabled: false,
            username: String::new(),
            password: String::new(),
        };
        let resolved_socks =
            resolve_custom_connect_proxy(&socks_settings, &target, 53944).unwrap();
        assert_eq!(resolved_socks.scheme, UpstreamProxyScheme::Socks5h);
        assert_eq!(resolved_socks.port, 1080);
        assert_eq!(
            resolved_socks.auth,
            UpstreamProxyAuth::UserPass {
                username: "bob".into(),
                password: "pw".into(),
            }
        );

        // Matcher NO_PROXY bypass works for system/env matchers too.
        let matcher = Matcher::builder()
            .https("http://127.0.0.1:7897")
            .no("internal.example.com,10.0.0.0/8")
            .build();
        assert!(resolve_connect_proxy_from_matcher(
            &matcher,
            &connect_target_uri("sub.internal.example.com:443").unwrap(),
            53944
        )
        .is_none());
        assert!(resolve_connect_proxy_from_matcher(
            &matcher,
            &connect_target_uri("10.1.2.3:443").unwrap(),
            53944
        )
        .is_none());
        assert_eq!(
            resolve_connect_proxy_from_matcher(&matcher, &target, 53944)
                .unwrap()
                .port,
            7897
        );
    }
}
