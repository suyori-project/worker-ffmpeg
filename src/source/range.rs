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

// Socket read-ahead can otherwise drain a short clip before FFprobe exits.
// A short MKV can carry large fonts before its first packet. Leave at least
// one sixteenth unread, even when headers account for most of the input.
fn byte_limit(size: u64) -> u64 {
    MAX_BYTES.min(size - size.div_ceil(16))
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
        // Discover the real length even if the input descriptor has stale hints.
        let (size, _) = self.chunk(&client, 0, 0).await?;
        let mut budget = Budget::new(size)?;
        // Charge the same first window up front so we can choose the HTTP
        // seek behavior before FFprobe starts. Serve those bytes once below.
        // FFprobe starts format detection with 2 KiB. A larger fixed minimum
        // can leave the index of a short clip inside its forward read buffer.
        let opening_end = (size / 16).max(2 << 10) - 1;
        let prefix = self.fetch(&client, &mut budget, 0, opening_end).await?;
        // Matroska and WebM share a demuxer. Check the EBML DocType element.
        let webm = prefix.starts_with(b"\x1a\x45\xdf\xa3")
            && prefix[..prefix.len().min(128)]
                .windows(7)
                .any(|w| w == b"\x42\x82\x84webm");
        let tail_mp4 = unindexed_media_end(&prefix)
            .is_some_and(|next| next > prefix.len() as u64 && next <= size.saturating_sub(8));
        let mut opening = Some(prefix);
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
                    let mut probe = result?;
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
                        let remaining = if tail_mp4 { 0 } else { budget.bytes };
                        let _ = read.reply.send((first, remaining));
                        continue;
                    }
                    let body = self.fetch(&client, &mut budget, read.start, read.end).await?;
                    let _ = read.reply.send((body, budget.bytes));
                }
            }
        }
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
        Ok((total, bytes))
    }
}

struct Budget {
    size: u64,
    bytes: u64,
    requests: u32,
}

impl Budget {
    fn new(size: u64) -> Result<Self, ConnectError> {
        if size < 3 {
            return Err(ConnectError::failed_precondition("media is too short"));
        }
        // The length-discovery request has already consumed one byte.
        Ok(Self {
            size,
            bytes: byte_limit(size) - 1,
            requests: MAX_REQUESTS - 1,
        })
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
        let mut budget = Budget::new(episode_size).unwrap();
        let mut cursor = 0u64;
        let mut requests = 1u32;
        while cursor < header_bytes {
            let end = budget.reserve(cursor, episode_size - 1).unwrap();
            let got = end - cursor + 1;
            assert_eq!(got, MAX_CHUNK);
            cursor = end + 1;
            requests += 1;
        }
        assert_eq!(cursor, header_bytes);
        assert!(requests < MAX_REQUESTS);
    }
}
