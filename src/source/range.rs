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

const MAX_BYTES: u64 = 8 << 20;
const MAX_REQUESTS: u32 = 32;
const MAX_CHUNK: u64 = 512 << 10;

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
    pub(crate) async fn inspect(&self, cfg: &WorkerFfmpegConfig) -> Result<Probe, ConnectError> {
        let client = Self::client()?;
        // Discover the real length even if the input descriptor has stale hints.
        let (size, _) = self.chunk(&client, 0, 0).await?;
        let mut budget = Budget::new(size)?;
        let mut webm = false;
        let (tx, mut reads) = mpsc::channel(1);
        let router = Router::new()
            .route("/input", get(read_range))
            .with_state((tx, size));
        let relay = Relay::bind(router).await?;
        let probe = Probe::inspect(cfg, relay.port);
        tokio::pin!(probe);
        loop {
            tokio::select! {
                result = &mut probe => {
                    let mut probe = result?;
                    if webm {
                        probe.identify_webm();
                    }
                    return Ok(probe);
                }
                read = reads.recv() => {
                    let read = read.ok_or_else(|| ConnectError::unavailable("probe relay stopped"))?;
                    if read.reply.is_closed() {
                        continue;
                    }
                    let end = budget.reserve(read.start, read.end)?;
                    let (total, body) = self.chunk(&client, read.start, end).await?;
                    if total != size {
                        return Err(ConnectError::data_loss("source changed during inspection"));
                    }
                    if read.start == 0 {
                        // Matroska and WebM share an FFprobe demuxer. The EBML
                        // DocType element distinguishes a WebM file from MKV.
                        webm = body.starts_with(b"\x1a\x45\xdf\xa3")
                            && body[..body.len().min(128)].windows(7).any(|w| w == b"\x42\x82\x84webm");
                    }
                    let _ = read.reply.send((body, budget.bytes));
                }
            }
        }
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
    // FFprobe versions differ in whether they reconnect at a short response.
    // Present one continuous range, fetching each window only on demand.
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
}
