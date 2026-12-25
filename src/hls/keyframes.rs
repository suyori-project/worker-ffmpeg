//! Bounded HTTP Range container parser for Matroska EBML Cues and MP4 stss/stts.
mod mkv;
mod mp4;

use std::time::Duration;

use reqwest::{Client, StatusCode, header};
use tokio::time::timeout;

const OPENING_WINDOW: u64 = 64 << 10;
pub(super) const MAX_TOTAL_BYTES: u64 = 4 << 20;
const MAX_RANGE_REQUESTS: u32 = 12;
const PARSE_TIMEOUT: Duration = Duration::from_secs(3);

/// Attempt to extract video keyframe timestamps via bounded Range reads against
/// the session's loopback relay. Returns `None` on any unsupported/unindexed
/// layout or budget limit so callers fall back safely to a uniform grid.
pub(crate) async fn extract_keyframes_from_relay(relay_port: u16) -> Option<Vec<f64>> {
    timeout(PARSE_TIMEOUT, parse_from_relay(relay_port))
        .await
        .ok()
        .flatten()
}

pub(super) struct RangeReader {
    client: Client,
    url: String,
    remaining_bytes: u64,
    remaining_requests: u32,
    total_size: Option<u64>,
    full_file: Option<Vec<u8>>,
}

impl RangeReader {
    fn new(relay_port: u16) -> Option<Self> {
        let transport = suyori_plugin_sdk::default_tls_client_config().ok()?;
        let client = Client::builder()
            .use_preconfigured_tls((*transport).clone())
            .no_proxy()
            .timeout(PARSE_TIMEOUT)
            .build()
            .ok()?;
        Some(Self {
            client,
            url: format!("http://127.0.0.1:{relay_port}/input"),
            remaining_bytes: MAX_TOTAL_BYTES,
            remaining_requests: MAX_RANGE_REQUESTS,
            total_size: None,
            full_file: None,
        })
    }

    pub(super) async fn read(&mut self, start: u64, len: u64) -> Option<Vec<u8>> {
        if len == 0 {
            return Some(Vec::new());
        }
        if let Some(full) = &self.full_file {
            let s = usize::try_from(start).ok()?;
            if s >= full.len() {
                return None;
            }
            let e = s.saturating_add(usize::try_from(len).ok()?).min(full.len());
            return Some(full[s..e].to_vec());
        }
        if self.remaining_requests == 0 || len > self.remaining_bytes {
            return None;
        }
        let end = match self.total_size {
            Some(total) if start >= total => return None,
            Some(total) => start.saturating_add(len - 1).min(total - 1),
            None => start.saturating_add(len - 1),
        };
        let expected = end.checked_sub(start)?.checked_add(1)?;
        if expected > self.remaining_bytes {
            return None;
        }
        self.remaining_requests -= 1;
        self.remaining_bytes -= expected;

        let resp = self
            .client
            .get(&self.url)
            .header(header::RANGE, format!("bytes={start}-{end}"))
            .send()
            .await
            .ok()?;
        match resp.status() {
            StatusCode::PARTIAL_CONTENT => {
                if let Some(cr) = resp
                    .headers()
                    .get(header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    && let Some((_, total_str)) = cr.rsplit_once('/')
                    && let Ok(total) = total_str.parse::<u64>()
                {
                    self.total_size = Some(total);
                }
                let bytes = resp.bytes().await.ok()?;
                Some(bytes.to_vec())
            }
            StatusCode::OK if start == 0 => {
                if resp.content_length().is_some_and(|n| n > MAX_TOTAL_BYTES) {
                    return None;
                }
                let bytes = resp.bytes().await.ok()?;
                if bytes.len() as u64 > MAX_TOTAL_BYTES {
                    return None;
                }
                self.total_size = Some(bytes.len() as u64);
                let out = bytes[..bytes.len().min(len as usize)].to_vec();
                self.full_file = Some(bytes.to_vec());
                Some(out)
            }
            _ => None,
        }
    }
}

async fn parse_from_relay(relay_port: u16) -> Option<Vec<f64>> {
    let mut reader = RangeReader::new(relay_port)?;
    let opening = reader.read(0, OPENING_WINDOW).await?;
    if opening.len() < 12 {
        return None;
    }
    if opening.starts_with(&[0x1a, 0x45, 0xdf, 0xa3]) {
        mkv::parse_matroska(&mut reader, &opening).await
    } else if opening.get(4..8) == Some(b"ftyp") {
        mp4::parse_mp4(&mut reader, &opening).await
    } else {
        None
    }
}
