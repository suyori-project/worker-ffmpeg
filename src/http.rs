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

use crate::{
    WorkerFfmpegPlugin,
    progressive::OutputState,
    trickplay::{Preview, PreviewState},
};

type Signature = Hmac<Sha256>;

/// Upper bound on waiting for progressive media bytes, subtitles, or previews
/// before returning retryable `503 Service Unavailable`. Kept strictly below
/// `core`'s 30s progressive grant timeout and `media-relay`'s upstream timeout.
pub(crate) const PROGRESSIVE_WAIT_LIMIT: Duration = Duration::from_secs(8);
pub(crate) const RETRY_AFTER_SECS: &str = "1";
const STREAM_CHUNK_SIZE: usize = 64 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitOutcome {
    Ready(OutputState),
    StillWriting,
    Ended,
}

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
        AssetKind::Preview(render) => match render.ready(expires).await {
            PreviewState::Ready => serve_static(path, mime, expires, request).await,
            PreviewState::Pending => Ok(retry_later()),
            PreviewState::Failed => Err(StatusCode::NOT_FOUND),
        },
        AssetKind::PendingSubtitle(mut state) => {
            match wait_for_completion_within(&mut state, expires, PROGRESSIVE_WAIT_LIMIT).await {
                WaitOutcome::Ready(OutputState::Complete) => {
                    serve_static(path, mime, expires, request).await
                }
                WaitOutcome::Ready(_) | WaitOutcome::Ended => Err(StatusCode::NOT_FOUND),
                WaitOutcome::StillWriting => Ok(retry_later()),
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
                return serve_progressive_range_within(
                    path,
                    mime,
                    expires,
                    state,
                    request,
                    start,
                    end,
                    PROGRESSIVE_WAIT_LIMIT,
                )
                .await;
            }
            Some((_, None)) => {
                return match wait_for_completion_within(&mut state, expires, PROGRESSIVE_WAIT_LIMIT)
                    .await
                {
                    WaitOutcome::Ready(OutputState::Complete) => {
                        serve_static(path, mime, expires, request).await
                    }
                    WaitOutcome::Ready(_) | WaitOutcome::Ended => Err(StatusCode::NOT_FOUND),
                    WaitOutcome::StillWriting => Ok(retry_later()),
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

#[allow(clippy::too_many_arguments)]
async fn serve_progressive_range_within(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    mut state: watch::Receiver<OutputState>,
    request: Request,
    start: u64,
    end: u64,
    wait_limit: Duration,
) -> Result<Response, StatusCode> {
    let len = end.saturating_sub(start).saturating_add(1);
    if len > 16 << 20 {
        return Err(StatusCode::RANGE_NOT_SATISFIABLE);
    }
    let deadline = expires.min(Instant::now() + wait_limit);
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
        let now = Instant::now();
        if now >= expires {
            return Err(StatusCode::NOT_FOUND);
        }
        if now >= deadline {
            return Ok(retry_later());
        }
        let remaining = deadline.saturating_duration_since(now);
        let changed = timeout(remaining.min(Duration::from_millis(25)), state.changed()).await;
        if matches!(changed, Ok(Err(_))) {
            return Err(StatusCode::NOT_FOUND);
        }
        if !matches!(changed, Ok(Ok(()))) {
            sleep(Duration::from_millis(5).min(remaining)).await;
        }
    }
}

async fn wait_for_completion_within(
    state: &mut watch::Receiver<OutputState>,
    expires: Instant,
    wait_limit: Duration,
) -> WaitOutcome {
    let Some(remaining) = expires.checked_duration_since(Instant::now()) else {
        return WaitOutcome::Ended;
    };
    let limit = remaining.min(wait_limit);
    match timeout(limit, state.wait_for(|s| *s != OutputState::Writing)).await {
        Ok(Ok(value)) => WaitOutcome::Ready(*value),
        Ok(Err(_)) => WaitOutcome::Ended,
        Err(_) => {
            if Instant::now() >= expires {
                WaitOutcome::Ended
            } else {
                WaitOutcome::StillWriting
            }
        }
    }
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
        [(RETRY_AFTER, RETRY_AFTER_SECS), (CACHE_CONTROL, "no-store")],
    )
        .into_response()
}

fn apply_headers(headers: &mut suyori_plugin_sdk::axum::http::HeaderMap, mime: &'static str) {
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(mime));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_request() -> Request {
        Request::builder().body(Body::empty()).unwrap()
    }

    fn range_request(range: &str) -> Request {
        Request::builder()
            .header(RANGE, range)
            .body(Body::empty())
            .unwrap()
    }

    #[test]
    fn progressive_wait_limit_stays_below_relay_and_grant_timeouts() {
        assert_eq!(PROGRESSIVE_WAIT_LIMIT, Duration::from_secs(8));
        assert!(PROGRESSIVE_WAIT_LIMIT < Duration::from_secs(15));
        assert!(PROGRESSIVE_WAIT_LIMIT < Duration::from_secs(30));
        assert_eq!(RETRY_AFTER_SECS, "1");
    }

    #[tokio::test]
    async fn retry_later_sets_503_retry_after_1_no_store_and_empty_body() {
        let resp = retry_later();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers().get(RETRY_AFTER).unwrap(), "1");
        assert_eq!(resp.headers().get(CACHE_CONTROL).unwrap(), "no-store");
        let bytes = suyori_plugin_sdk::axum::body::to_bytes(resp.into_body(), 64)
            .await
            .unwrap();
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    async fn progressive_range_returns_retryable_503_then_206_then_static_range() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stream.mp4");
        tokio::fs::write(&path, b"01234").await.unwrap();
        let (tx, rx) = watch::channel(OutputState::Writing);
        let expires = Instant::now() + Duration::from_secs(10);

        // Requested bytes not yet flushed -> retryable 503 with Retry-After: 1.
        let waiting = serve_progressive_range_within(
            path.clone(),
            "video/mp4",
            expires,
            rx.clone(),
            empty_request(),
            4,
            9,
            Duration::from_millis(40),
        )
        .await
        .unwrap();
        assert_eq!(waiting.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(waiting.headers().get(RETRY_AFTER).unwrap(), "1");
        assert_eq!(waiting.headers().get(CACHE_CONTROL).unwrap(), "no-store");

        // Bytes arrive while still writing -> 206 with open total (`/*`).
        tokio::fs::write(&path, b"0123456789abcdef").await.unwrap();
        let live = serve_progressive_range_within(
            path.clone(),
            "video/mp4",
            expires,
            rx.clone(),
            empty_request(),
            4,
            9,
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        assert_eq!(live.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(live.headers().get(CONTENT_RANGE).unwrap(), "bytes 4-9/*");
        let body = suyori_plugin_sdk::axum::body::to_bytes(live.into_body(), 64)
            .await
            .unwrap();
        assert_eq!(&body[..], b"456789");

        // Session completes -> exact static 206 with known total length.
        tx.send(OutputState::Complete).unwrap();
        let done = serve_progressive_range_within(
            path,
            "video/mp4",
            expires,
            rx,
            range_request("bytes=4-9"),
            4,
            9,
            Duration::from_millis(100),
        )
        .await
        .unwrap();
        assert_eq!(done.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(done.headers().get(CONTENT_RANGE).unwrap(), "bytes 4-9/16");
    }

    #[tokio::test]
    async fn progressive_range_returns_404_when_failed_stopped_or_expired() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stream.mp4");
        tokio::fs::write(&path, b"01").await.unwrap();
        let (tx, rx) = watch::channel(OutputState::Writing);

        // Expired session returns 404 instead of 503 retry loop.
        assert_eq!(
            serve_progressive_range_within(
                path.clone(),
                "video/mp4",
                Instant::now() + Duration::from_millis(20),
                rx.clone(),
                empty_request(),
                0,
                10,
                Duration::from_secs(5),
            )
            .await
            .unwrap_err(),
            StatusCode::NOT_FOUND
        );

        // Dropped sender (stopped session) returns 404 immediately.
        drop(tx);
        assert_eq!(
            serve_progressive_range_within(
                path.clone(),
                "video/mp4",
                Instant::now() + Duration::from_secs(10),
                rx,
                empty_request(),
                0,
                10,
                Duration::from_secs(5),
            )
            .await
            .unwrap_err(),
            StatusCode::NOT_FOUND
        );

        // Explicit Failed state returns 404 immediately.
        let (_tx2, rx2) = watch::channel(OutputState::Failed);
        assert_eq!(
            serve_progressive_range_within(
                path,
                "video/mp4",
                Instant::now() + Duration::from_secs(10),
                rx2,
                empty_request(),
                0,
                10,
                Duration::from_secs(5),
            )
            .await
            .unwrap_err(),
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn wait_for_completion_distinguishes_timeout_ready_and_ended() {
        let (tx, mut rx) = watch::channel(OutputState::Writing);
        assert_eq!(
            wait_for_completion_within(
                &mut rx,
                Instant::now() + Duration::from_secs(10),
                Duration::from_millis(25),
            )
            .await,
            WaitOutcome::StillWriting
        );

        assert_eq!(
            wait_for_completion_within(
                &mut rx,
                Instant::now() + Duration::from_millis(20),
                Duration::from_secs(5),
            )
            .await,
            WaitOutcome::Ended
        );

        tx.send(OutputState::Complete).unwrap();
        assert_eq!(
            wait_for_completion_within(
                &mut rx,
                Instant::now() + Duration::from_secs(10),
                Duration::from_secs(5),
            )
            .await,
            WaitOutcome::Ready(OutputState::Complete)
        );

        let (tx2, mut rx2) = watch::channel(OutputState::Writing);
        drop(tx2);
        assert_eq!(
            wait_for_completion_within(
                &mut rx2,
                Instant::now() + Duration::from_secs(10),
                Duration::from_secs(5),
            )
            .await,
            WaitOutcome::Ended
        );
    }
}
