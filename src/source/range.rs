//! Probe-only range access. All upstream I/O runs inside the caller's future,
//! so cancellation tears down the HTTP requests as well as the media process.
use futures_util::stream;
use reqwest::Client;
use suyori_contracts::connectrpc::ConnectError;
use suyori_plugin_sdk::axum::{
    Router,
    body::{Body, Bytes},
    extract::State,
    http::{HeaderMap, Method, StatusCode, header::*},
    response::Response,
    routing::get,
};
use tokio::sync::{mpsc, oneshot};

use super::{Relay, Upstream};
use crate::{WorkerFfmpegConfig, probe::Probe};

const MAX_BYTES: u64 = 64 << 20;
const MAX_REQUESTS: u32 = 128;
const MAX_CHUNK: u64 = 1 << 20;
/// Opening inspection range size (512 KiB) so size discovery and initial header
/// probing complete in a single upstream RTT without a separate `bytes=0-0` probe.
const INITIAL_INSPECT_CHUNK: u64 = 512 << 10;

// Socket read-ahead can otherwise drain a short clip before FFprobe exits.
// A short MKV can carry large fonts before its first packet. Leave at least
// one sixteenth unread, even when headers account for most of the input.
fn byte_limit(size: u64) -> u64 {
    MAX_BYTES.min(size - size.div_ceil(16))
}

fn initial_charge(size: u64, fetched_len: u64, opening_len: u64) -> u64 {
    let limit = byte_limit(size);
    if fetched_len >= size {
        return limit;
    }
    // Preserve at least 16 KiB of remaining range budget for the narrow edge
    // band where `size` is barely larger than `INITIAL_INSPECT_CHUNK`, so a
    // trailing MP4 `moov` box remains reachable.
    let reserve_floor = limit.saturating_sub(16 << 10);
    if fetched_len <= reserve_floor {
        fetched_len
    } else {
        opening_len.min(reserve_floor)
    }
}

struct Read {
    start: u64,
    end: u64,
    reply: oneshot::Sender<(Bytes, u64)>,
}

impl Upstream {
    pub(crate) async fn inspect(
        &self,
        cfg: &WorkerFfmpegConfig,
    ) -> Result<(Probe, u64), ConnectError> {
        let client = Self::client()?;
        // Discover real length and fetch the opening 512 KiB window in 1 RTT.
        let (size, fetched) = self.opening_chunk(&client).await?;
        // FFprobe starts format detection with 2 KiB. Preserve the proportional
        // opening slice for tail-MP4 detection and first-window truncation so
        // short clips still issue explicit HTTP seeks to trailing `moov`.
        let opening_len = ((size / 16).max(2 << 10)).min(fetched.len() as u64) as usize;
        let prefix = fetched.slice(..opening_len);
        let mut budget = Budget::with_initial(
            size,
            initial_charge(size, fetched.len() as u64, opening_len as u64),
        )?;
        // Matroska and WebM share a demuxer. Check the EBML DocType element.
        let webm = prefix.starts_with(b"\x1a\x45\xdf\xa3")
            && prefix[..prefix.len().min(128)]
                .windows(7)
                .any(|w| w == b"\x42\x82\x84webm");
        let tail_mp4 = unindexed_media_end(&prefix)
            .is_some_and(|next| next > prefix.len() as u64 && next <= size.saturating_sub(8));
        let mut opening = Some(if tail_mp4 { prefix } else { fetched.clone() });
        let mut budget_truncated = false;
        let (tx, mut reads) = mpsc::channel(1);
        let router = Router::new()
            .route("/input", get(read_range))
            .with_state((tx, size));
        let relay = Relay::bind(router).await?;
        let probe = Probe::inspect(cfg, relay.port, tail_mp4);
        tokio::pin!(probe);
        loop {
            tokio::select! {
                result = &mut probe => {
                    let mut probe = match result {
                        Ok(probe) => probe,
                        Err(_) if budget_truncated => {
                            return Err(ConnectError::resource_exhausted(
                                "probe range budget exhausted",
                            ));
                        }
                        Err(err) => return Err(err),
                    };
                    if webm {
                        probe.identify_webm();
                    }
                    return Ok((probe, size));
                }
                read = reads.recv() => {
                    let read = read.ok_or_else(|| ConnectError::unavailable("probe relay stopped"))?;
                    if read.reply.is_closed() {
                        continue;
                    }
                    if read.start == 0 && let Some(mut first) = opening.take() {
                        if read.end < first.len() as u64 {
                            first.truncate(read.end as usize + 1);
                        }
                        // End this response at one window for a leading mdat.
                        // Socket read-ahead must leave room for both seeks.
                        let remaining = if tail_mp4 || fetched.len() as u64 >= size {
                            0
                        } else {
                            budget.bytes
                        };
                        let _ = read.reply.send((first, remaining));
                        continue;
                    }
                    if read.start < fetched.len() as u64 {
                        if read.start > 0 {
                            if budget.requests == 0 {
                                return Err(ConnectError::resource_exhausted(
                                    "probe range budget exhausted",
                                ));
                            }
                            budget.requests -= 1;
                        }
                        let avail_end = read.end.min(fetched.len() as u64 - 1);
                        let body = fetched.slice(read.start as usize..=avail_end as usize);
                        let remaining = if avail_end >= read.end {
                            0
                        } else {
                            budget.bytes
                        };
                        let _ = read.reply.send((body, remaining));
                        continue;
                    }
                    let body = self.fetch(&client, &mut budget, read.start, read.end).await?;
                    if budget.bytes == 0 || budget.requests == 0 {
                        budget_truncated = true;
                    }
                    let _ = read.reply.send((body, budget.bytes));
                }
            }
        }
    }

    async fn opening_chunk(&self, client: &Client) -> Result<(u64, Bytes), ConnectError> {
        let req_end = INITIAL_INSPECT_CHUNK - 1;
        let response = self
            .request(client, Method::GET)
            .header(RANGE, format!("bytes=0-{req_end}"))
            .send()
            .await
            .map_err(|_| ConnectError::unavailable("media origin unavailable"))?;
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(ConnectError::failed_precondition(
                "inspection requires byte ranges",
            ));
        }
        let headers = response.headers();
        let (actual_end, total) = headers
            .get(CONTENT_RANGE)
            .and_then(|h| h.to_str().ok())
            .and_then(parse_opening_content_range)
            .filter(|&(end, total)| end <= req_end && end < total)
            .ok_or_else(|| ConnectError::data_loss("unexpected media range"))?;
        let expected_len = actual_end + 1;
        // Require fixed, unencoded bodies. Never collect arbitrary chunked data.
        if response.content_length() != Some(expected_len)
            || headers.contains_key(TRANSFER_ENCODING)
            || headers
                .get(CONTENT_ENCODING)
                .is_some_and(|h| h != "identity")
        {
            return Err(ConnectError::data_loss(
                "unexpected media range encoding or length",
            ));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|_| ConnectError::data_loss("truncated media range"))?;
        if bytes.len() as u64 != expected_len {
            return Err(ConnectError::data_loss("truncated media range"));
        }
        Ok((total, bytes))
    }

    async fn fetch(
        &self,
        client: &Client,
        budget: &mut Budget,
        start: u64,
        end: u64,
    ) -> Result<Bytes, ConnectError> {
        let end = budget.reserve(start, end)?;
        let (size, bytes) = self.chunk(client, start, end).await?;
        if size != budget.size {
            return Err(ConnectError::data_loss("source changed during inspection"));
        }
        Ok(bytes)
    }

    async fn chunk(
        &self,
        client: &Client,
        start: u64,
        end: u64,
    ) -> Result<(u64, Bytes), ConnectError> {
        let response = self
            .request(client, Method::GET)
            .header(RANGE, format!("bytes={start}-{end}"))
            .send()
            .await
            .map_err(|_| ConnectError::unavailable("media origin unavailable"))?;
        if response.status() != StatusCode::PARTIAL_CONTENT {
            return Err(ConnectError::failed_precondition(
                "inspection requires byte ranges",
            ));
        }
        let headers = response.headers();
        let total = headers
            .get(CONTENT_RANGE)
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.strip_prefix(&format!("bytes {start}-{end}/")))
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|&n| n > end)
            .ok_or_else(|| ConnectError::data_loss("unexpected media range"))?;
        // Require fixed, unencoded bodies. Never collect arbitrary chunked data.
        if response.content_length() != Some(end - start + 1)
            || headers.contains_key(TRANSFER_ENCODING)
            || headers
                .get(CONTENT_ENCODING)
                .is_some_and(|h| h != "identity")
        {
            return Err(ConnectError::data_loss(
                "unexpected media range encoding or length",
            ));
        }
        let bytes = response
            .bytes()
            .await
            .map_err(|_| ConnectError::data_loss("truncated media range"))?;
        if bytes.len() as u64 != end - start + 1 {
            return Err(ConnectError::data_loss("truncated media range"));
        }
        Ok((total, bytes))
    }
}

fn parse_opening_content_range(raw: &str) -> Option<(u64, u64)> {
    let rest = raw.trim().strip_prefix("bytes 0-")?;
    let (end_str, total_str) = rest.split_once('/')?;
    let end = end_str.parse::<u64>().ok()?;
    let total = total_str.parse::<u64>().ok()?;
    Some((end, total))
}

struct Budget {
    size: u64,
    bytes: u64,
    requests: u32,
}

impl Budget {
    fn with_initial(size: u64, initial_bytes: u64) -> Result<Self, ConnectError> {
        if size < 3 {
            return Err(ConnectError::failed_precondition("media is too short"));
        }
        Ok(Self {
            size,
            bytes: byte_limit(size).saturating_sub(initial_bytes),
            requests: MAX_REQUESTS - 1,
        })
    }

    #[cfg(test)]
    fn new(size: u64) -> Result<Self, ConnectError> {
        Self::with_initial(size, 1)
    }

    fn reserve(&mut self, start: u64, end: u64) -> Result<u64, ConnectError> {
        if self.requests == 0 || self.bytes == 0 {
            return Err(ConnectError::resource_exhausted(
                "probe range budget exhausted",
            ));
        }
        let last = end.min(self.size - 1);
        if start > last {
            return Err(ConnectError::failed_precondition("invalid media offset"));
        }
        // A short file need not be read to its end for a header scan.
        let window = (self.size / 16).clamp(16 << 10, MAX_CHUNK);
        let count = (last - start + 1).min(window).min(self.bytes);
        self.requests -= 1;
        self.bytes -= count;
        Ok(start + count - 1)
    }
}

async fn window(tx: &mpsc::Sender<Read>, start: u64, end: u64) -> std::io::Result<(Bytes, u64)> {
    let (reply, result) = oneshot::channel();
    tx.send(Read { start, end, reply })
        .await
        .map_err(|_| std::io::ErrorKind::Interrupted)?;
    Ok(result.await.map_err(|_| std::io::ErrorKind::Interrupted)?)
}

// Only walk complete top-level ISO BMFF box headers in the first window.
// Never scan packet data for a tag or infer the layout from the file name.
fn unindexed_media_end(prefix: &[u8]) -> Option<u64> {
    if prefix.get(4..8)? != b"ftyp" {
        return None;
    }
    let mut offset = 0;
    loop {
        let header = prefix.get(offset..)?;
        let kind = header.get(4..8)?;
        let length = match u32::from_be_bytes(*header.first_chunk()?) {
            1 => {
                let extended = u64::from_be_bytes(*header[8..].first_chunk()?);
                if extended < 16 {
                    return None;
                }
                extended
            }
            length @ 8.. => u64::from(length),
            _ => return None, // Includes size zero, which extends to EOF.
        };
        let end = (offset as u64).checked_add(length)?;
        match kind {
            b"moov" => return None,
            b"mdat" => return Some(end),
            _ => offset = usize::try_from(end).ok()?,
        }
    }
}

async fn read_range(
    State((tx, size)): State<(mpsc::Sender<Read>, u64)>,
    headers: HeaderMap,
) -> Result<Response, StatusCode> {
    let invalid = StatusCode::RANGE_NOT_SATISFIABLE;
    let (start, end) = headers
        .get(RANGE)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("bytes="))
        .and_then(|s| s.split_once('-'))
        .ok_or(invalid)?;
    let start: u64 = start.parse().map_err(|_| invalid)?;
    let end = if end.is_empty() {
        size - 1
    } else {
        end.parse::<u64>().map_err(|_| invalid)?.min(size - 1)
    };
    if end < start {
        return Err(invalid);
    }
    // Account for earlier seeks before promising a response length. MP4
    // commonly reads its index at the end, then seeks back to the first frame.
    let (first, remaining) = window(&tx, start, end)
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let end = end.min(start.saturating_add(first.len() as u64 - 1 + remaining));
    let chunks = stream::try_unfold(
        (tx, start, Some(first)),
        move |(tx, cursor, first)| async move {
            if cursor > end {
                return Ok::<_, std::io::Error>(None);
            }
            let bytes = match first {
                Some(bytes) => bytes,
                None => window(&tx, cursor, end).await?.0,
            };
            let next = cursor + bytes.len() as u64;
            Ok(Some((bytes, (tx, next, None))))
        },
    );
    Response::builder()
        .status(StatusCode::PARTIAL_CONTENT)
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_RANGE, format!("bytes {start}-{end}/{size}"))
        .header(CONTENT_LENGTH, end - start + 1)
        .body(Body::from_stream(chunks))
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::{Arc, Mutex};

    use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn media_offsets_follow_top_level_boxes_only() {
        let normal = b"\0\0\0\x0cftypisom\0\0\0\x0cfreemoov\0\0\x01\0mdat";
        assert_eq!(unindexed_media_end(normal), Some(24 + 256));
        let extended = b"\0\0\0\x0cftypisom\0\0\0\x01mdat\0\0\0\x01\0\0\0\0";
        assert_eq!(unindexed_media_end(extended), Some(12 + (1 << 32)));
        let fast = b"\0\0\0\x0cftypisom\0\0\0\x08moov\0\0\x01\0mdat";
        assert_eq!(unindexed_media_end(fast), None);
        assert_eq!(unindexed_media_end(b"\x1a\x45\xdf\xa3\0\0\x01\0mdat"), None);
    }

    #[test]
    fn invalid_box_sizes_cannot_loop_overflow_or_trigger_a_seek() {
        let ftyp = b"\0\0\0\x0cftypisom";
        for malformed in [
            &b"\0\0\0\0mdat"[..],
            b"\0\0\0\x07mdat",
            b"\0\0\x01\0mda",
            b"\0\0\0\x01mdat\0\0",
            b"\0\0\0\x01free\0\0\0\0\0\0\0\0",
            b"\0\0\0\x01mdat\xff\xff\xff\xff\xff\xff\xff\xff",
        ] {
            assert_eq!(unindexed_media_end(&[ftyp, malformed].concat()), None);
        }
    }

    #[test]
    fn repeated_seeks_are_charged_and_never_fetch_an_entire_file() {
        for size in [12345, MAX_BYTES, MAX_BYTES * 128, u64::MAX] {
            let mut budget = Budget::new(size).unwrap();
            let mut bytes = 1;
            while let Ok(end) = budget.reserve(0, size - 1) {
                assert!(end < MAX_CHUNK);
                bytes += end + 1;
            }
            assert_eq!(bytes, byte_limit(size));
            assert!(bytes <= size - size.div_ceil(16));
        }
        let mut budget = Budget::new(1 << 20).unwrap();
        for _ in 1..MAX_REQUESTS {
            assert_eq!(budget.reserve(33, 40).unwrap(), 40);
        }
        assert!(budget.reserve(0, 0).is_err());
    }

    #[test]
    fn large_font_header_mkv_fits_within_probe_range_budget() {
        // 500 MiB episode carrying 48 MiB of leading font attachments probes cleanly
        // in 1 MiB windows without exhausting MAX_BYTES (64 MiB) or MAX_REQUESTS (128).
        let episode_size = 500 << 20;
        let header_bytes = 48 << 20;
        let mut budget = Budget::with_initial(episode_size, INITIAL_INSPECT_CHUNK).unwrap();
        let mut cursor = INITIAL_INSPECT_CHUNK;
        let mut requests = 1u32;
        while cursor < header_bytes {
            let end = budget.reserve(cursor, episode_size - 1).unwrap();
            let got = end - cursor + 1;
            assert_eq!(got, MAX_CHUNK);
            cursor = end + 1;
            requests += 1;
        }
        assert!(cursor >= header_bytes);
        assert!(requests < MAX_REQUESTS);
    }

    #[tokio::test]
    async fn inspect_discovers_size_and_opening_prefix_in_one_request_without_zero_zero() {
        let temp = tempfile::tempdir().unwrap();
        let payload = [0x1a, 0x45, 0xdf, 0xa3]
            .into_iter()
            .chain(std::iter::repeat_n(0x33u8, 65_536))
            .collect::<Vec<_>>();
        let expected_size = payload.len() as u64;
        let seen_ranges: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let ranges_ref = Arc::clone(&seen_ranges);
        let payload_ref = Arc::new(payload);
        let router = Router::new().route(
            "/media/clip.mkv",
            get(move |headers: HeaderMap| {
                let ranges_ref = Arc::clone(&ranges_ref);
                let payload_ref = Arc::clone(&payload_ref);
                async move {
                    let raw = headers
                        .get(RANGE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_owned();
                    ranges_ref.lock().unwrap().push(raw.clone());
                    let total = payload_ref.len() as u64;
                    let spec = raw.strip_prefix("bytes=").unwrap();
                    let (s, e) = spec.split_once('-').unwrap();
                    let start: u64 = s.parse().unwrap();
                    let end = e.parse::<u64>().unwrap().min(total - 1);
                    let slice = payload_ref[start as usize..=end as usize].to_vec();
                    let len = slice.len();
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(ACCEPT_RANGES, "bytes")
                        .header(CONTENT_RANGE, format!("bytes {start}-{end}/{total}"))
                        .header(CONTENT_LENGTH, len)
                        .body(Body::from(slice))
                        .unwrap()
                }
            }),
        );
        let server = tokio::spawn(async move {
            let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
        });

        let shim = temp.path().join("ffprobe-shim");
        std::fs::write(
            &shim,
            r#"#!/usr/bin/env python3
import json, sys, urllib.request
url = sys.argv[-1]
req = urllib.request.Request(url, headers={"Range": "bytes=0-4095"})
with urllib.request.urlopen(req, timeout=5) as resp:
    assert resp.status == 206 and len(resp.read()) == 4096
# Second seek inside the already-fetched 512 KiB opening window must also hit zero upstream requests.
req2 = urllib.request.Request(url, headers={"Range": "bytes=32768-40959"})
with urllib.request.urlopen(req2, timeout=5) as resp:
    assert resp.status == 206 and len(resp.read()) == 8192
sys.stdout.write(json.dumps({
    "format": {"format_name": "matroska,webm", "duration": "10.0"},
    "streams": [
        {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 320, "height": 180, "pix_fmt": "yuv420p"},
        {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
    ],
}))
"#,
        )
        .unwrap();
        let mut perms = std::fs::metadata(&shim).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&shim, perms).unwrap();

        let origin = format!("http://{addr}");
        let cfg = WorkerFfmpegConfig {
            media_relay_origin: origin.clone(),
            ffprobe_bin: shim.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let desc = MediaStreamDescriptor {
            stream_url: format!("{origin}/media/clip.mkv"),
            ..Default::default()
        };
        let upstream = Upstream::validate(&desc, &cfg).unwrap();
        let (probe, size) = upstream.inspect(&cfg).await.unwrap();
        assert_eq!(size, expected_size);
        assert!(probe.video().is_ok());

        let ranges = seen_ranges.lock().unwrap().clone();
        assert_eq!(
            ranges,
            vec!["bytes=0-524287".to_owned()],
            "expected single 512 KiB opening request with no bytes=0-0 probe: {ranges:?}"
        );
        server.abort();
    }

    #[tokio::test]
    async fn inspect_handles_short_and_large_tail_indexed_mp4s_with_real_ffprobe() {
        use std::process::Command;

        let has_tools = Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_ok_and(|o| o.status.success())
            && Command::new("ffprobe")
                .arg("-version")
                .output()
                .is_ok_and(|o| o.status.success());
        if !has_tools {
            return;
        }
        let temp = tempfile::tempdir().unwrap();
        let short_mp4 = temp.path().join("short_tail.mp4");
        let out = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=duration=2:size=160x90:rate=12",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=2",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-c:a",
                "aac",
                short_mp4.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(out.status.success());
        let short_bytes = std::fs::read(&short_mp4).unwrap();
        assert!(short_bytes.len() < INITIAL_INSPECT_CHUNK as usize);

        // Build a > 512 KiB tail-indexed MP4 by inserting a 600 KiB `free` box
        // between `mdat` and trailing `moov` (sample offsets remain valid!).
        let moov_pos = short_bytes
            .windows(4)
            .position(|w| w == b"moov")
            .expect("tail moov")
            - 4;
        let free_pad_len = 600 * 1024usize;
        let mut free_box = Vec::with_capacity(free_pad_len);
        free_box.extend_from_slice(&(free_pad_len as u32).to_be_bytes());
        free_box.extend_from_slice(b"free");
        free_box.resize(free_pad_len, 0u8);
        let mut large_bytes = Vec::with_capacity(short_bytes.len() + free_pad_len);
        large_bytes.extend_from_slice(&short_bytes[..moov_pos]);
        large_bytes.extend_from_slice(&free_box);
        large_bytes.extend_from_slice(&short_bytes[moov_pos..]);
        assert!(large_bytes.len() > INITIAL_INSPECT_CHUNK as usize);

        for (name, bytes, expect_single_req) in
            [("short", short_bytes, true), ("large", large_bytes, false)]
        {
            let expected_size = bytes.len() as u64;
            let seen_ranges: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let addr = listener.local_addr().unwrap();
            let ranges_ref = Arc::clone(&seen_ranges);
            let payload_ref = Arc::new(bytes);
            let router = Router::new().route(
                "/media/tail.mp4",
                get(move |headers: HeaderMap| {
                    let ranges_ref = Arc::clone(&ranges_ref);
                    let payload_ref = Arc::clone(&payload_ref);
                    async move {
                        let raw = headers
                            .get(RANGE)
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_owned();
                        ranges_ref.lock().unwrap().push(raw.clone());
                        let total = payload_ref.len() as u64;
                        let spec = raw.strip_prefix("bytes=").unwrap();
                        let (s, e) = spec.split_once('-').unwrap();
                        let start: u64 = s.parse().unwrap();
                        let end = e.parse::<u64>().unwrap().min(total - 1);
                        let slice = payload_ref[start as usize..=end as usize].to_vec();
                        let len = slice.len();
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(ACCEPT_RANGES, "bytes")
                            .header(CONTENT_RANGE, format!("bytes {start}-{end}/{total}"))
                            .header(CONTENT_LENGTH, len)
                            .body(Body::from(slice))
                            .unwrap()
                    }
                }),
            );
            let server = tokio::spawn(async move {
                let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
            });

            let origin = format!("http://{addr}");
            let cfg = WorkerFfmpegConfig {
                media_relay_origin: origin.clone(),
                ..Default::default()
            };
            let desc = MediaStreamDescriptor {
                stream_url: format!("{origin}/media/tail.mp4"),
                ..Default::default()
            };
            let upstream = Upstream::validate(&desc, &cfg).unwrap();
            let (probe, size) = upstream.inspect(&cfg).await.unwrap();
            assert_eq!(size, expected_size, "{name}");
            assert_eq!(probe.video().unwrap().codec_name, "h264", "{name}");
            assert_eq!(probe.audio().unwrap().codec_name, "aac", "{name}");

            let ranges = seen_ranges.lock().unwrap().clone();
            assert_eq!(
                ranges.first().map(String::as_str),
                Some("bytes=0-524287"),
                "{name}: first request must be bytes=0-524287 (no bytes=0-0): {ranges:?}"
            );
            assert!(
                !ranges.iter().any(|r| r == "bytes=0-0"),
                "{name}: unexpected bytes=0-0 probe: {ranges:?}"
            );
            if expect_single_req {
                assert_eq!(
                    ranges.len(),
                    1,
                    "{name}: short tail-MP4 should inspect in 1 request: {ranges:?}"
                );
            } else {
                assert!(
                    ranges.len() >= 2,
                    "{name}: large tail-MP4 should seek to trailing moov: {ranges:?}"
                );
            }
            server.abort();
        }
    }
}
