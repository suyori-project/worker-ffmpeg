//! Short-lived loopback relay. Keep credentials and signed input URLs out of
//! FFmpeg argv, forbid redirects, and preserve source range requests.
use std::sync::Arc;
use std::time::Duration;

use reqwest::{Client, Url, redirect::Policy};
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;
use suyori_plugin_sdk::axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header::*},
    response::Response,
    routing::get,
};
use tokio::{net::TcpListener, task::JoinHandle};

use crate::{WorkerFfmpegConfig, probe_cache::ProbeCacheKey};

mod range;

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
            .read_timeout(Duration::from_secs(20))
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
        let router = Router::new()
            .route("/input", get(proxy))
            .with_state(Arc::new((Self::client()?, self)));
        Relay::bind(router).await
    }
}

impl Relay {
    async fn bind(router: Router) -> Result<Self, ConnectError> {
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
        Ok(Relay { port, task })
    }
}

pub(crate) struct Relay {
    pub port: u16,
    task: JoinHandle<()>,
}
impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn proxy(
    State(state): State<Arc<(Client, Upstream)>>,
    method: Method,
    request: HeaderMap,
) -> Result<Response, StatusCode> {
    let (client, source) = state.as_ref();
    let mut upstream = source.request(client, method);
    if let Some(range) = request.get(RANGE) {
        upstream = upstream.header(RANGE, range);
    }
    let response = upstream.send().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    if !matches!(
        response.status(),
        StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE
    ) {
        return Err(StatusCode::BAD_GATEWAY);
    }
    let mut builder = Response::builder().status(response.status());
    for name in [CONTENT_TYPE, CONTENT_LENGTH, CONTENT_RANGE, ACCEPT_RANGES] {
        if let Some(value) = response.headers().get(&name) {
            builder = builder.header(name, value);
        }
    }
    builder
        .body(Body::from_stream(response.bytes_stream()))
        .map_err(|_| StatusCode::BAD_GATEWAY)
}
