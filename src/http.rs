//! Only a signed, live session can reach a known output file.
mod progressive;
mod subtitles;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hmac::{Hmac, Mac};
use sha2::Sha256;
use suyori_contracts::connectrpc::ConnectError;
use suyori_plugin_sdk::axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header::*},
    response::{IntoResponse, Response},
    routing::get,
};
use tokio::sync::watch;
use tokio::time::timeout;
use tower_http::{
    cors::{Any, CorsLayer},
    services::ServeFile,
};
use tower_service::Service;

use crate::{
    WorkerFfmpegPlugin,
    hls::{HlsSession, HlsStreamKind, SegmentOutcome},
    progressive::OutputState,
    trickplay::{Preview, PreviewState},
};

use subtitles::{HEADER_SUBTITLE_COMPLETE, HEADER_SUBTITLE_PROGRESSIVE};

type Signature = Hmac<Sha256>;

/// Upper bound on waiting for progressive media bytes, HLS segments, subtitles,
/// or previews before returning retryable `503 Service Unavailable`.
pub(crate) const PROGRESSIVE_WAIT_LIMIT: Duration = Duration::from_secs(8);
pub(crate) const RETRY_AFTER_SECS: &str = "1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum WaitOutcome {
    Ready(OutputState),
    StillWriting,
    Ended,
}

enum AssetKind {
    Static,
    HlsPlaylist {
        bytes: Bytes,
        prewarm: Option<(Arc<HlsSession>, usize)>,
    },
    HlsAudioInit {
        hls: Arc<HlsSession>,
        track_idx: usize,
    },
    HlsSegment {
        hls: Arc<HlsSession>,
        kind: HlsStreamKind,
        index: usize,
    },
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
        let idle_timeout = Duration::from_secs(self.inner.config.idle_timeout_secs);
        let sessions = self.inner.sessions.lock().await;
        let session = sessions.get(id)?;
        if session.expires <= Instant::now() || session.idle_duration() >= idle_timeout {
            return None;
        }
        session.touch();
        let (mime, kind) = if let Some(playlist) = session.hls_playlist(filename) {
            (
                "application/vnd.apple.mpegurl",
                AssetKind::HlsPlaylist {
                    bytes: playlist.bytes,
                    prewarm: playlist.prewarm,
                },
            )
        } else if let Some((hls, track_idx)) = session.hls_audio_init(filename) {
            ("audio/mp4", AssetKind::HlsAudioInit { hls, track_idx })
        } else if let Some((hls, stream_kind, index)) = session.hls_segment(filename) {
            (
                stream_kind.segment_mime(),
                AssetKind::HlsSegment {
                    hls,
                    kind: stream_kind,
                    index,
                },
            )
        } else if let (Some(mime), Some(render)) =
            (Preview::mime(filename), session.preview.as_ref())
        {
            (mime, AssetKind::Preview(render.clone()))
        } else if let Some(mime) = session.pending_subtitle_mime(filename) {
            (
                mime,
                AssetKind::PendingSubtitle(session.subtitle_state.clone()),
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
                    .allow_headers([RANGE, IF_RANGE, IF_NONE_MATCH, HEADER_SUBTITLE_PROGRESSIVE])
                    .expose_headers([
                        ACCEPT_RANGES,
                        CONTENT_LENGTH,
                        CONTENT_RANGE,
                        ETAG,
                        RETRY_AFTER,
                        HEADER_SUBTITLE_COMPLETE,
                    ]),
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
        AssetKind::HlsPlaylist { bytes, prewarm } => {
            if request.method() == Method::GET
                && let Some((hls, track_idx)) = prewarm
            {
                hls.prewarm_audio_track(track_idx);
            }
            serve_memory(bytes, mime, expires, request)
        }
        AssetKind::HlsAudioInit { hls, track_idx } => {
            match hls.ensure_audio_init(track_idx, expires).await {
                SegmentOutcome::Ready(init_path) => {
                    serve_static(init_path, mime, expires, request).await
                }
                SegmentOutcome::RetryLater => Ok(retry_later()),
                SegmentOutcome::NotFound => Err(StatusCode::NOT_FOUND),
            }
        }
        AssetKind::HlsSegment { hls, kind, index } => {
            match hls.ensure_segment(kind, index, expires).await {
                SegmentOutcome::Ready(seg_path) => {
                    serve_static(seg_path, mime, expires, request).await
                }
                SegmentOutcome::RetryLater => Ok(retry_later()),
                SegmentOutcome::NotFound => Err(StatusCode::NOT_FOUND),
            }
        }
        AssetKind::Preview(render) => match render.ready(expires).await {
            PreviewState::Ready => serve_static(path, mime, expires, request).await,
            PreviewState::Pending => Ok(retry_later()),
            PreviewState::Failed => Err(StatusCode::NOT_FOUND),
        },
        AssetKind::PendingSubtitle(state) => {
            subtitles::serve_pending_subtitle(path, mime, expires, state, request).await
        }
        AssetKind::ProgressiveStream(state) => {
            let current = *state.borrow();
            match current {
                OutputState::Complete => serve_static(path, mime, expires, request).await,
                OutputState::Failed => Err(StatusCode::NOT_FOUND),
                OutputState::Writing => {
                    progressive::serve_progressive(path, mime, expires, state, request).await
                }
            }
        }
        AssetKind::Static => serve_static(path, mime, expires, request).await,
    }
}

fn serve_memory(
    bytes: Bytes,
    mime: &'static str,
    expires: Instant,
    request: Request,
) -> Result<Response, StatusCode> {
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    let len = bytes.len();
    let body = if request.method() == Method::HEAD {
        Body::empty()
    } else {
        Body::from(bytes)
    };
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_LENGTH, len)
        .body(body)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    apply_headers(response.headers_mut(), mime);
    Ok(response)
}

pub(super) async fn serve_static(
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

pub(super) async fn wait_for_completion_within(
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

pub(super) fn retry_later() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(RETRY_AFTER, RETRY_AFTER_SECS), (CACHE_CONTROL, "no-store")],
    )
        .into_response()
}

pub(super) fn apply_headers(headers: &mut HeaderMap, mime: &'static str) {
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(mime));
    apply_security_cache_headers(headers);
}

pub(super) fn apply_security_cache_headers(headers: &mut HeaderMap) {
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
}

#[cfg(test)]
mod subtitle_tests;
#[cfg(test)]
mod tests;
