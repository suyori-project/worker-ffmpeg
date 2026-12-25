//! Progressive HTTP streaming and live byte-range serving for growing outputs.
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use futures_util::stream;
use suyori_plugin_sdk::axum::{
    body::{Body, Bytes},
    extract::Request,
    http::{HeaderValue, Method, StatusCode, header::*},
    response::Response,
};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio::sync::watch;
use tokio::time::timeout;

use super::{PROGRESSIVE_WAIT_LIMIT, apply_headers, retry_later, serve_static};
use crate::progressive::OutputState;

const STREAM_CHUNK_SIZE: usize = 64 << 10;
const MAX_CLOSED_RANGE_BYTES: u64 = 16 << 20;
/// Maximum byte window served for a single open-ended `Range: bytes=<start>-`
/// request while the output file is still actively growing.
pub(super) const MAX_PROGRESSIVE_CHUNK: u64 = 4 << 20;

pub(super) async fn serve_progressive(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    state: watch::Receiver<OutputState>,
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
            .header(ACCEPT_RANGES, "bytes")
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
            Some((start, None)) => {
                return serve_progressive_open_range_within(
                    path,
                    mime,
                    expires,
                    state,
                    request,
                    start,
                    PROGRESSIVE_WAIT_LIMIT,
                )
                .await;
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
        .header(ACCEPT_RANGES, "bytes")
        .body(Body::from_stream(chunks))
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    apply_headers(response.headers_mut(), mime);
    Ok(response)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn serve_progressive_range_within(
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
    if len > MAX_CLOSED_RANGE_BYTES {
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
            return read_partial_response(&path, mime, start, end).await;
        }
        if let Some(response) = wait_step(&mut state, expires, deadline).await? {
            return Ok(response);
        }
    }
}

pub(super) async fn serve_progressive_open_range_within(
    path: PathBuf,
    mime: &'static str,
    expires: Instant,
    mut state: watch::Receiver<OutputState>,
    request: Request,
    start: u64,
    wait_limit: Duration,
) -> Result<Response, StatusCode> {
    let deadline = expires.min(Instant::now() + wait_limit);
    loop {
        let current = *state.borrow();
        match current {
            OutputState::Complete => return serve_static(path, mime, expires, request).await,
            OutputState::Failed => return Err(StatusCode::NOT_FOUND),
            OutputState::Writing => {}
        }
        if let Ok(meta) = tokio::fs::metadata(&path).await
            && meta.len() > start
        {
            let available_end = meta.len() - 1;
            let max_end = start.saturating_add(MAX_PROGRESSIVE_CHUNK - 1);
            let end = available_end.min(max_end);
            return read_partial_response(&path, mime, start, end).await;
        }
        if let Some(response) = wait_step(&mut state, expires, deadline).await? {
            return Ok(response);
        }
    }
}

async fn wait_step(
    state: &mut watch::Receiver<OutputState>,
    expires: Instant,
    deadline: Instant,
) -> Result<Option<Response>, StatusCode> {
    let now = Instant::now();
    if now >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    if now >= deadline {
        return Ok(Some(retry_later()));
    }
    let remaining = deadline.saturating_duration_since(now);
    let changed = timeout(remaining.min(Duration::from_millis(25)), state.changed()).await;
    if matches!(changed, Ok(Err(_))) {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(None)
}

async fn read_partial_response(
    path: &Path,
    mime: &'static str,
    start: u64,
    end: u64,
) -> Result<Response, StatusCode> {
    let len = end
        .checked_sub(start)
        .and_then(|diff| diff.checked_add(1))
        .and_then(|total| usize::try_from(total).ok())
        .ok_or(StatusCode::RANGE_NOT_SATISFIABLE)?;
    let mut file = File::open(path).await.map_err(|_| StatusCode::NOT_FOUND)?;
    file.seek(SeekFrom::Start(start))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let mut bytes = vec![0u8; len];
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
    Ok(response)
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
