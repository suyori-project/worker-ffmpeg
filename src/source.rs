//! Short-lived loopback relay. Keep credentials and signed input URLs out of
//! FFmpeg argv, forbid redirects, and cache aligned byte-range blocks across
//! probe, keyframe parsing, subtitles, and seek restarts.
use std::sync::Arc;
use std::time::Duration;

use reqwest::{Client, Url, redirect::Policy};
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;
use suyori_plugin_sdk::axum::{
    Router,
    extract::State,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header::*},
    response::Response,
    routing::get,
};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

use crate::{WorkerFfmpegConfig, probe_cache::ProbeCacheKey};

mod cache;
mod range;

use cache::BlockCache;

pub(crate) struct Upstream {
    url: Url,
    headers: HeaderMap,
}

impl Upstream {
    pub(crate) fn validate(
        source: &MediaStreamDescriptor,
        config: &WorkerFfmpegConfig,
    ) -> Result<Self, ConnectError> {
        let url = Url::parse(&source.stream_url)
            .ok()
            .filter(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
                    && !source
                        .stream_url
                        .chars()
                        .any(|c| c.is_control() || c == '\\')
                    && config.allows(url)
            })
            .ok_or_else(|| ConnectError::invalid_argument("invalid or disallowed media origin"))?;
        let mut headers = HeaderMap::new();
        for (name, value) in &source.required_headers {
            let key = HeaderName::try_from(name.as_str())
                .map_err(|_| ConnectError::invalid_argument("invalid source header"))?;
            if matches!(
                key.as_str(),
                "host"
                    | "connection"
                    | "content-length"
                    | "transfer-encoding"
                    | "range"
                    | "accept-encoding"
                    | "te"
                    | "upgrade"
                    | "expect"
                    | "trailer"
                    | "proxy-authorization"
                    | "proxy-connection"
                    | "keep-alive"
                    | "forwarded"
            ) || headers.contains_key(&key)
            {
                return Err(ConnectError::invalid_argument(
                    "disallowed or duplicate source header",
                ));
            }
            let mut value = HeaderValue::try_from(value.as_str())
                .map_err(|_| ConnectError::invalid_argument("invalid source header value"))?;
            value.set_sensitive(true);
            headers.insert(key, value);
        }
        Ok(Self { url, headers })
    }

    pub(crate) fn probe_cache_key(&self) -> ProbeCacheKey {
        let headers: Vec<(String, String)> = self
            .headers
            .iter()
            .filter_map(|(k, v)| Some((k.as_str().to_owned(), v.to_str().ok()?.to_owned())))
            .collect();
        ProbeCacheKey::compute(
            &self.url.origin().ascii_serialization(),
            self.url.path(),
            &headers,
        )
    }

    fn client() -> Result<Client, ConnectError> {
        let transport = suyori_plugin_sdk::default_tls_client_config()
            .map_err(|_| ConnectError::internal("TLS configuration failed"))?;
        Client::builder()
            .use_preconfigured_tls((*transport).clone())
            .no_proxy()
            .redirect(Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .read_timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| ConnectError::internal("cannot create upstream client"))
    }

    fn request(&self, client: &Client, method: Method) -> reqwest::RequestBuilder {
        client
            .request(method, self.url.clone())
            .headers(self.headers.clone())
            .header(ACCEPT_ENCODING, "identity")
    }

    pub(crate) async fn relay(self) -> Result<Relay, ConnectError> {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let cache = BlockCache::new(Self::client()?, self, shutdown_rx);
        let router = Router::new()
            .route("/input", get(proxy))
            .with_state(Arc::clone(&cache));
        Relay::bind_with_cache(router, Some((cache, shutdown_tx))).await
    }
}

impl Relay {
    async fn bind(router: Router) -> Result<Self, ConnectError> {
        Self::bind_with_cache(router, None).await
    }

    async fn bind_with_cache(
        router: Router,
        cache: Option<(Arc<BlockCache>, watch::Sender<bool>)>,
    ) -> Result<Self, ConnectError> {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .map_err(|_| ConnectError::unavailable("cannot bind input relay"))?;
        let port = listener
            .local_addr()
            .map_err(|_| ConnectError::unavailable("input relay unavailable"))?
            .port();
        let task = tokio::spawn(async move {
            let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
        });
        Ok(Relay { port, task, cache })
    }
}

pub(crate) struct Relay {
    pub port: u16,
    task: JoinHandle<()>,
    cache: Option<(Arc<BlockCache>, watch::Sender<bool>)>,
}
impl Drop for Relay {
    fn drop(&mut self) {
        if let Some((cache, shutdown_tx)) = self.cache.take() {
            let _ = shutdown_tx.send(true);
            cache.abort_prefetches();
        }
        self.task.abort();
    }
}

async fn proxy(
    State(cache): State<Arc<BlockCache>>,
    method: Method,
    request: HeaderMap,
) -> Result<Response, StatusCode> {
    cache.handle_request(method, request).await
}
