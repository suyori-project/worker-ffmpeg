//! Progressive complete-line subtitle HTTP serving and completion signaling.
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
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
    PROGRESSIVE_WAIT_LIMIT, WaitOutcome, apply_headers, apply_security_cache_headers, retry_later,
    serve_static, wait_for_completion_within,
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
    mut request: Request,
) -> Result<Response, StatusCode> {
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    let etag = compute_file_etag(&path).await?;
    let etag_value = HeaderValue::from_str(&etag).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if matches!(*request.method(), Method::GET | Method::HEAD)
        && if_none_match_matches(request.headers(), &etag)
    {
        return build_not_modified_response(&etag_value, true);
    }
    if request.headers().contains_key(IF_NONE_MATCH) {
        // RFC 9110 §13.1.3: ignore If-Modified-Since when If-None-Match is present.
        request.headers_mut().remove(IF_MODIFIED_SINCE);
    }
    let mut response = serve_static(path, mime, expires, request).await?;
    if response.status().is_success() {
        let headers = response.headers_mut();
        headers.insert(ETAG, etag_value);
        headers.insert(HEADER_SUBTITLE_COMPLETE, HeaderValue::from_static("true"));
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
    let etag = compute_bytes_etag("prog", &snapshot);
    let etag_value = HeaderValue::from_str(&etag).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    if matches!(*request.method(), Method::GET | Method::HEAD)
        && if_none_match_matches(request.headers(), &etag)
    {
        return build_not_modified_response(&etag_value, false);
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
    let headers = response.headers_mut();
    headers.insert(ETAG, etag_value);
    headers.insert(HEADER_SUBTITLE_COMPLETE, HeaderValue::from_static("false"));
    Ok(response)
}

fn build_not_modified_response(etag: &HeaderValue, complete: bool) -> Result<Response, StatusCode> {
    let mut response = Response::builder()
        .status(StatusCode::NOT_MODIFIED)
        .body(Body::empty())
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let headers = response.headers_mut();
    apply_security_cache_headers(headers);
    headers.insert(ETAG, etag.clone());
    headers.insert(
        HEADER_SUBTITLE_COMPLETE,
        HeaderValue::from_static(if complete { "true" } else { "false" }),
    );
    Ok(response)
}

fn format_etag(stage: &str, len: u64, digest: &[u8]) -> String {
    let short = digest.get(..16).unwrap_or(digest);
    format!("\"{stage}-{len}-{}\"", hex::encode(short))
}

fn compute_bytes_etag(stage: &str, bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    format_etag(stage, bytes.len() as u64, digest.as_slice())
}

async fn compute_file_etag(path: &Path) -> Result<String, StatusCode> {
    let mut file = tokio::fs::File::open(path).await.map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            StatusCode::NOT_FOUND
        } else {
            StatusCode::INTERNAL_SERVER_ERROR
        }
    })?;
    let mut hasher = Sha256::new();
    let mut len = 0u64;
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if n == 0 {
            break;
        }
        len = len.saturating_add(n as u64);
        hasher.update(&buf[..n]);
    }
    Ok(format_etag("final", len, hasher.finalize().as_slice()))
}

fn strip_weak_prefix(tag: &str) -> Option<&str> {
    let opaque = tag.strip_prefix("W/").unwrap_or(tag);
    (opaque.len() >= 2 && opaque.starts_with('"') && opaque.ends_with('"')).then_some(opaque)
}

fn if_none_match_matches(headers: &HeaderMap, current_etag: &str) -> bool {
    let Some(target) = strip_weak_prefix(current_etag) else {
        return false;
    };
    for value in headers.get_all(IF_NONE_MATCH) {
        let Ok(raw) = value.to_str() else {
            continue;
        };
        if raw.trim() == "*" {
            return true;
        }
        let mut in_quotes = false;
        let mut start = 0usize;
        for (idx, ch) in raw.char_indices() {
            match ch {
                '"' => in_quotes = !in_quotes,
                ',' if !in_quotes => {
                    if strip_weak_prefix(raw[start..idx].trim()) == Some(target) {
                        return true;
                    }
                    start = idx + 1;
                }
                _ => {}
            }
        }
        if !in_quotes && strip_weak_prefix(raw[start..].trim()) == Some(target) {
            return true;
        }
    }
    false
}
