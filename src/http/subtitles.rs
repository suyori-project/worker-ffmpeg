//! Progressive complete-line subtitle HTTP serving and completion signaling.
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use suyori_plugin_sdk::axum::{
    body::Body,
    extract::Request,
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header::*},
    response::Response,
};
use tokio::io::AsyncReadExt;
use tokio::sync::watch;
use tokio::time::timeout;

use super::{
    PROGRESSIVE_WAIT_LIMIT, WaitOutcome, apply_headers, retry_later, serve_static,
    wait_for_completion_within,
};
use crate::{
    assets::{MAX_SUBTITLE_BYTES, extract_progressive_snapshot, staged_path_for},
    progressive::OutputState,
};

/// Opt-in request header enabling progressive complete-line subtitle snapshots (`"1"`).
pub(crate) const HEADER_SUBTITLE_PROGRESSIVE: HeaderName =
    HeaderName::from_static("x-suyori-subtitle-progressive");
/// Response header indicating whether the returned subtitle file is complete (`"true"` / `"false"`).
pub(crate) const HEADER_SUBTITLE_COMPLETE: HeaderName =
    HeaderName::from_static("x-suyori-subtitle-complete");

const PROGRESSIVE_POLL_INTERVAL: Duration = Duration::from_millis(80);

pub(super) async fn serve_pending_subtitle(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    state: watch::Receiver<OutputState>,
    request: Request,
) -> Result<Response, StatusCode> {
    serve_pending_subtitle_within(path, mime, expires, state, request, PROGRESSIVE_WAIT_LIMIT).await
}

pub(super) async fn serve_pending_subtitle_within(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    mut state: watch::Receiver<OutputState>,
    request: Request,
    wait_limit: Duration,
) -> Result<Response, StatusCode> {
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    let current = *state.borrow();
    match current {
        OutputState::Complete => {
            return serve_complete_subtitle(path, mime, expires, request).await;
        }
        OutputState::Failed => return Err(StatusCode::NOT_FOUND),
        OutputState::Writing => {}
    }

    if !wants_progressive_subtitle(request.headers()) {
        return match wait_for_completion_within(&mut state, expires, wait_limit).await {
            WaitOutcome::Ready(OutputState::Complete) => {
                serve_complete_subtitle(path, mime, expires, request).await
            }
            WaitOutcome::Ready(_) | WaitOutcome::Ended => Err(StatusCode::NOT_FOUND),
            WaitOutcome::StillWriting => Ok(retry_later()),
        };
    }

    let deadline = expires.min(Instant::now() + wait_limit);
    let format = subtitle_format(&path, mime);
    let staged_path = staged_path_for(&path);
    loop {
        let current = *state.borrow();
        match current {
            OutputState::Complete => {
                return serve_complete_subtitle(path, mime, expires, request).await;
            }
            OutputState::Failed => return Err(StatusCode::NOT_FOUND),
            OutputState::Writing => {}
        }
        if let Some(snapshot) = read_progressive_snapshot(&staged_path, format).await {
            return build_progressive_response(snapshot, mime, expires, &request);
        }
        let now = Instant::now();
        if now >= expires {
            return Err(StatusCode::NOT_FOUND);
        }
        if now >= deadline {
            return Ok(retry_later());
        }
        let wait = deadline
            .saturating_duration_since(now)
            .min(PROGRESSIVE_POLL_INTERVAL);
        if matches!(timeout(wait, state.changed()).await, Ok(Err(_))) {
            let done = *state.borrow() == OutputState::Complete;
            if done {
                return serve_complete_subtitle(path, mime, expires, request).await;
            }
            return Err(StatusCode::NOT_FOUND);
        }
    }
}

fn wants_progressive_subtitle(headers: &HeaderMap) -> bool {
    headers
        .get(&HEADER_SUBTITLE_PROGRESSIVE)
        .is_some_and(|v| v.as_bytes() == b"1")
}

fn subtitle_format<'a>(path: &'a Path, mime: &str) -> &'a str {
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        return ext;
    }
    if mime.starts_with("text/vtt") {
        "vtt"
    } else {
        "ass"
    }
}

async fn read_progressive_snapshot(staged_path: &Path, format: &str) -> Option<Vec<u8>> {
    let file = tokio::fs::File::open(staged_path).await.ok()?;
    let mut buf = Vec::new();
    file.take(MAX_SUBTITLE_BYTES)
        .read_to_end(&mut buf)
        .await
        .ok()?;
    let len = extract_progressive_snapshot(&buf, format)?.len();
    buf.truncate(len);
    Some(buf)
}

async fn serve_complete_subtitle(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    request: Request,
) -> Result<Response, StatusCode> {
    let mut response = serve_static(path, mime, expires, request).await?;
    if response.status().is_success() {
        response
            .headers_mut()
            .insert(HEADER_SUBTITLE_COMPLETE, HeaderValue::from_static("true"));
    }
    Ok(response)
}

fn build_progressive_response(
    snapshot: Vec<u8>,
    mime: &'static str,
    expires: Instant,
    request: &Request,
) -> Result<Response, StatusCode> {
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    let len = snapshot.len();
    let body = if request.method() == Method::HEAD {
        Body::empty()
    } else {
        Body::from(snapshot)
    };
    let mut response = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_LENGTH, len)
        .body(body)
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    apply_headers(response.headers_mut(), mime);
    response
        .headers_mut()
        .insert(HEADER_SUBTITLE_COMPLETE, HeaderValue::from_static("false"));
    Ok(response)
}
