//! Only a signed, live session can reach a known output file.
use std::path::PathBuf;
use std::time::{Duration, Instant};

use futures_util::stream;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use suyori_contracts::connectrpc::ConnectError;
use suyori_plugin_sdk::axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, Request, State},
    http::{HeaderValue, Method, StatusCode, header::*},
    response::{IntoResponse, Response},
    routing::get,
};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio::sync::watch;
use tokio::time::{sleep, timeout};
use tower_http::{
    cors::{Any, CorsLayer},
    services::ServeFile,
};
use tower_service::Service;

use crate::{WorkerFfmpegPlugin, progressive::OutputState, trickplay::Preview};

type Signature = Hmac<Sha256>;

const PROGRESSIVE_WAIT_LIMIT: Duration = Duration::from_secs(20);
const STREAM_CHUNK_SIZE: usize = 64 << 10;

enum AssetKind {
    Static,
    ProgressiveStream(watch::Receiver<OutputState>),
    PendingSubtitle(watch::Receiver<OutputState>),
    Preview(Preview),
}

impl WorkerFfmpegPlugin {
    fn sign(&self, id: &str) -> Result<Signature, ConnectError> {
        let mut tag = Signature::new_from_slice(&self.inner.key)
            .map_err(|_| ConnectError::internal("session signing unavailable"))?;
        tag.update(id.as_bytes());
        Ok(tag)
    }

    pub(crate) fn session_url(&self, id: &str) -> Result<String, ConnectError> {
        let tag = hex::encode(self.sign(id)?.finalize().into_bytes());
        Ok(format!(
            "{}/sessions/{id}/{tag}",
            self.inner.config.public_base_url.trim_end_matches('/')
        ))
    }

    async fn asset(
        &self,
        id: &str,
        tag: &str,
        filename: &str,
    ) -> Option<(PathBuf, &'static str, AssetKind, Instant)> {
        let signature = hex::decode(tag).ok()?;
        self.sign(id).ok()?.verify_slice(&signature).ok()?;
        let sessions = self.inner.sessions.lock().await;
        let session = sessions.get(id)?;
        if session.expires <= Instant::now() {
            return None;
        }
        let (mime, kind) = if let (Some(mime), Some(render)) =
            (Preview::mime(filename), session.preview.as_ref())
        {
            (mime, AssetKind::Preview(render.clone()))
        } else if let Some(mime) = session.pending_subtitle_mime(filename) {
            (
                mime,
                AssetKind::PendingSubtitle(session.output_state.clone()),
            )
        } else {
            let mime = session.content_type(filename)?;
            let kind = if session.is_progressive_stream(filename) {
                AssetKind::ProgressiveStream(session.output_state.clone())
            } else {
                AssetKind::Static
            };
            (mime, kind)
        };
        Some((
            session.dir.path().join(filename),
            mime,
            kind,
            session.expires,
        ))
    }

    pub(crate) fn media_router(&self) -> Router {
        Router::new()
            .route("/sessions/{id}/{signature}/{filename}", get(serve_asset))
            .layer(
                CorsLayer::new()
                    .allow_origin(Any)
                    .allow_methods([Method::GET, Method::HEAD])
                    .allow_headers([RANGE, IF_RANGE])
                    .expose_headers([ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, RETRY_AFTER]),
            )
            .with_state(self.clone())
    }
}

async fn serve_asset(
    State(worker): State<WorkerFfmpegPlugin>,
    Path((id, tag, file)): Path<(String, String, String)>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (path, mime, kind, expires) = worker
        .asset(&id, &tag, &file)
        .await
        .ok_or(StatusCode::NOT_FOUND)?;
    match kind {
        AssetKind::Preview(render) => {
            if !render.ready().await {
                return Ok(retry_later());
            }
            serve_static(path, mime, expires, request).await
        }
        AssetKind::PendingSubtitle(mut state) => {
            if !wait_for_completion(&mut state, expires).await {
                return Ok(retry_later());
            }
            let current = *state.borrow();
            match current {
                OutputState::Complete => serve_static(path, mime, expires, request).await,
                _ => Err(StatusCode::NOT_FOUND),
            }
        }
        AssetKind::ProgressiveStream(state) => {
            let current = *state.borrow();
            match current {
                OutputState::Complete => serve_static(path, mime, expires, request).await,
                OutputState::Failed => Err(StatusCode::NOT_FOUND),
                OutputState::Writing => {
                    serve_progressive(path, mime, expires, state, request).await
                }
            }
        }
        AssetKind::Static => serve_static(path, mime, expires, request).await,
    }
}

async fn serve_static(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    request: Request,
) -> Result<Response, StatusCode> {
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    let mut response = ServeFile::new(path)
        .call(request)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .into_response();
    apply_headers(response.headers_mut(), mime);
    Ok(response)
}

async fn serve_progressive(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    mut state: watch::Receiver<OutputState>,
    request: Request,
) -> Result<Response, StatusCode> {
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    if request.method() == Method::HEAD {
        // Use an unsized stream body so Hyper does not synthesize a misleading
        // `Content-Length: 0` while the progressive output is still growing.
        let mut response = Response::builder()
            .status(StatusCode::OK)
            .body(Body::from_stream(stream::empty::<
                Result<Bytes, std::io::Error>,
            >()))
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        apply_headers(response.headers_mut(), mime);
        return Ok(response);
    }
    if let Some(raw_range) = request.headers().get(RANGE).and_then(|v| v.to_str().ok()) {
        match parse_range(raw_range) {
            Some((0, None)) => {}
            Some((start, Some(end))) => {
                return serve_progressive_range(path, mime, expires, state, request, start, end)
                    .await;
            }
            Some((_, None)) => {
                if !wait_for_completion(&mut state, expires).await {
                    return Ok(retry_later());
                }
                let current = *state.borrow();
                return match current {
                    OutputState::Complete => serve_static(path, mime, expires, request).await,
                    _ => Err(StatusCode::NOT_FOUND),
                };
            }
            None => return Err(StatusCode::RANGE_NOT_SATISFIABLE),
        }
    }
    let file = File::open(&path).await.map_err(|_| StatusCode::NOT_FOUND)?;
    let chunks = stream::try_unfold(
        (file, state, expires, vec![0u8; STREAM_CHUNK_SIZE]),
        move |(mut file, mut state, expires, mut buf)| async move {
            loop {
                if Instant::now() >= expires {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "session expired",
                    ));
                }
                let n = file.read(&mut buf).await?;
                if n > 0 {
                    let chunk = Bytes::copy_from_slice(&buf[..n]);
                    return Ok(Some((chunk, (file, state, expires, buf))));
                }
                let current = *state.borrow();
                match current {
                    OutputState::Writing => {
                        let changed = timeout(Duration::from_millis(25), state.changed()).await;
                        if matches!(changed, Ok(Err(_))) {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::BrokenPipe,
                                "session ended before completion",
                            ));
                        }
                    }
                    OutputState::Complete => {
                        let tail = file.read(&mut buf).await?;
                        if tail > 0 {
                            let chunk = Bytes::copy_from_slice(&buf[..tail]);
                            return Ok(Some((chunk, (file, state, expires, buf))));
                        }
                        return Ok(None);
                    }
                    OutputState::Failed => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::BrokenPipe,
                            "transform aborted",
                        ));
                    }
                }
            }
        },
    );
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .body(Body::from_stream(chunks))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    apply_headers(response.headers_mut(), mime);
    Ok(response)
}

async fn serve_progressive_range(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    mut state: watch::Receiver<OutputState>,
    request: Request,
    start: u64,
    end: u64,
) -> Result<Response, StatusCode> {
    let len = end.saturating_sub(start).saturating_add(1);
    if len > 16 << 20 {
        return Err(StatusCode::RANGE_NOT_SATISFIABLE);
    }
    let deadline = expires.min(Instant::now() + PROGRESSIVE_WAIT_LIMIT);
    loop {
        let current = *state.borrow();
        match current {
            OutputState::Complete => return serve_static(path, mime, expires, request).await,
            OutputState::Failed => return Err(StatusCode::NOT_FOUND),
            OutputState::Writing => {}
        }
        if let Ok(meta) = tokio::fs::metadata(&path).await
            && meta.len() > end
        {
            let mut file = File::open(&path).await.map_err(|_| StatusCode::NOT_FOUND)?;
            file.seek(SeekFrom::Start(start))
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let mut bytes = vec![0u8; len as usize];
            file.read_exact(&mut bytes)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let range = HeaderValue::from_str(&format!("bytes {start}-{end}/*"))
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let mut response = Response::builder()
                .status(StatusCode::PARTIAL_CONTENT)
                .header(ACCEPT_RANGES, "bytes")
                .header(CONTENT_RANGE, range)
                .header(CONTENT_LENGTH, bytes.len())
                .body(Body::from(bytes))
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            apply_headers(response.headers_mut(), mime);
            return Ok(response);
        }
        if Instant::now() >= deadline {
            return Ok(retry_later());
        }
        let _ = timeout(Duration::from_millis(25), state.changed()).await;
        if state.has_changed().is_err() {
            return Err(StatusCode::NOT_FOUND);
        }
        sleep(Duration::from_millis(5)).await;
    }
}

async fn wait_for_completion(state: &mut watch::Receiver<OutputState>, expires: Instant) -> bool {
    let Some(remaining) = expires.checked_duration_since(Instant::now()) else {
        return false;
    };
    let limit = remaining.min(PROGRESSIVE_WAIT_LIMIT);
    matches!(
        timeout(limit, state.wait_for(|s| *s != OutputState::Writing)).await,
        Ok(Ok(_))
    )
}

fn parse_range(raw: &str) -> Option<(u64, Option<u64>)> {
    let spec = raw.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None;
    }
    let (start, end) = spec.split_once('-')?;
    let start: u64 = start.parse().ok()?;
    if end.is_empty() {
        return Some((start, None));
    }
    let end: u64 = end.parse().ok()?;
    (end >= start).then_some((start, Some(end)))
}

fn retry_later() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(RETRY_AFTER, "2"), (CACHE_CONTROL, "no-store")],
    )
        .into_response()
}

fn apply_headers(headers: &mut suyori_plugin_sdk::axum::http::HeaderMap, mime: &'static str) {
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(mime));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
}
