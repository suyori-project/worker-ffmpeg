//! Hybrid bounded head/tail block cache with singleflight coalescing for small
//! random-access reads and single-stream pass-through with passive head-cache
//! teeing for large or open-ended sequential reads.
//!
//! Keeps upstream URLs and credentials out of logs and responses, retries
//! transient upstream failures with bounded backoff honoring `Retry-After` and
//! relay shutdown, falls back transparently to pass-through when upstream does
//! not support HTTP byte ranges, and keeps head/tail container metadata blocks
//! pinned across seeks.
use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};
use std::time::Duration;

use futures_util::{Stream, StreamExt, stream};
use reqwest::Client;
use suyori_plugin_sdk::axum::{
    body::{Body, Bytes},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header::*},
    response::Response,
};
use tokio::sync::{Mutex as TokioMutex, Notify, Semaphore, watch};
use tokio::task::JoinSet;

use super::Upstream;

/// Aligned block size fetched and cached per upstream range read (512 KiB).
pub(crate) const BLOCK_SIZE: u64 = 512 * 1024;
/// Per-session block cache memory budget (64 MiB = 128 aligned blocks).
pub(crate) const MAX_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Leading blocks kept pinned ahead of middle blocks (first 16 MiB: EBML/SeekHead/Tracks/Fonts).
pub(crate) const HEAD_PIN_BLOCKS: u64 = 32;
/// Trailing blocks kept pinned ahead of middle blocks (last 2 MiB: Cues/moov).
pub(crate) const TAIL_PIN_BLOCKS: u64 = 4;
/// Upper bound for aligned block-cached bounded reads (2 MiB). Larger or
/// open-ended sequential reads stream continuously after any cached prefix.
pub(crate) const MAX_BLOCK_CACHED_RANGE_BYTES: u64 = 2 * 1024 * 1024;

const MAX_CONCURRENT_PREFETCHES: usize = 2;
const RECENT_BLOCK_WINDOW: usize = 8;
const MAX_SUBCHUNKS_PER_BLOCK: usize = 8;
const MAX_STREAM_CONTINUATIONS: usize = 64;

const MAX_TRANSIENT_RETRIES: usize = 2;
const RETRY_BACKOFF_MS: [u64; MAX_TRANSIENT_RETRIES] = [250, 750];
const MIN_RETRY_AFTER: Duration = Duration::from_millis(250);
const MAX_RETRY_AFTER: Duration = Duration::from_millis(2000);

type UpstreamByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>;

/// Tunable cache geometry (production uses `Default`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct CacheConfig {
    pub block_size: u64,
    pub max_cache_bytes: usize,
    pub head_pin_blocks: u64,
    pub tail_pin_blocks: u64,
    pub max_block_cached_range_bytes: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            block_size: BLOCK_SIZE,
            max_cache_bytes: MAX_CACHE_BYTES,
            head_pin_blocks: HEAD_PIN_BLOCKS,
            tail_pin_blocks: TAIL_PIN_BLOCKS,
            max_block_cached_range_bytes: MAX_BLOCK_CACHED_RANGE_BYTES,
        }
    }
}

#[derive(Clone)]
struct UpstreamMeta {
    total_size: u64,
    content_type: Option<HeaderValue>,
}

#[derive(Clone)]
enum RelayMode {
    Unknown,
    Cached(UpstreamMeta),
    PassThrough,
}

struct BlockEntry {
    data: Bytes,
    last_access: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FetchError {
    BadGateway,
    RangeUnsupported,
}

enum StreamOpenError {
    BadGateway,
    RangeUnsupported(reqwest::Response),
}

struct OpenedStream {
    stream: UpstreamByteStream,
    segment_end: u64,
}

struct StreamingIntent {
    is_range: bool,
    start: u64,
    explicit_end: Option<u64>,
}

struct Inflight {
    notify: Notify,
    result: StdMutex<Option<Result<Bytes, FetchError>>>,
}

impl Inflight {
    fn new() -> Self {
        Self {
            notify: Notify::new(),
            result: StdMutex::new(None),
        }
    }
}

struct CacheInner {
    mode: RelayMode,
    blocks: HashMap<u64, BlockEntry>,
    inflight: HashMap<u64, Arc<Inflight>>,
    current_bytes: usize,
    access_seq: u64,
    recent_blocks: VecDeque<u64>,
}

impl CacheInner {
    fn new() -> Self {
        Self {
            mode: RelayMode::Unknown,
            blocks: HashMap::new(),
            inflight: HashMap::new(),
            current_bytes: 0,
            access_seq: 0,
            recent_blocks: VecDeque::with_capacity(RECENT_BLOCK_WINDOW),
        }
    }
}

/// Ensures an aborted/cancelled leader always removes its singleflight slot
/// and wakes waiting followers so they can elect a new leader cleanly.
struct InflightGuard {
    inner: Arc<StdMutex<CacheInner>>,
    block_idx: u64,
    inflight: Arc<Inflight>,
    completed: bool,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if !self.completed {
            let mut state = lock_unpoisoned(&self.inner);
            if state
                .inflight
                .get(&self.block_idx)
                .is_some_and(|cur| Arc::ptr_eq(cur, &self.inflight))
            {
                state.inflight.remove(&self.block_idx);
            }
            drop(state);
            self.inflight.notify.notify_waiters();
        }
    }
}

/// Passively accumulates complete aligned blocks falling inside the pinned head
/// region (`0..head_pin_blocks * block_size`) while a single continuous upstream
/// response streams through, warming the head cache with zero extra requests.
struct HeadCacheTee {
    cache: Arc<BlockCache>,
    total_size: u64,
    total_blocks: u64,
    head_limit: u64,
    active_block: Option<u64>,
    expected_offset: u64,
    buf: Vec<u8>,
}

impl HeadCacheTee {
    fn new(cache: Arc<BlockCache>, total_size: u64) -> Self {
        let block_size = cache.config.block_size;
        let total_blocks = total_size.div_ceil(block_size);
        let head_limit = cache
            .config
            .head_pin_blocks
            .saturating_mul(block_size)
            .min(total_size);
        Self {
            cache,
            total_size,
            total_blocks,
            head_limit,
            active_block: None,
            expected_offset: 0,
            buf: Vec::new(),
        }
    }

    fn observe(&mut self, chunk_start: u64, chunk: &[u8]) {
        if chunk.is_empty() || chunk_start >= self.head_limit {
            return;
        }
        let block_size = self.cache.config.block_size;
        let chunk_end = chunk_start.saturating_add(chunk.len() as u64);
        let effective_end = chunk_end.min(self.head_limit);
        let interesting_len = (effective_end - chunk_start) as usize;
        let slice = &chunk[..interesting_len];

        let mut pos = chunk_start;
        let mut idx = 0usize;
        while idx < slice.len() {
            let block_idx = pos / block_size;
            let block_start = block_idx.saturating_mul(block_size);
            let block_len = self.total_size.saturating_sub(block_start).min(block_size) as usize;
            if block_len == 0 {
                break;
            }
            let block_end = block_start.saturating_add(block_len as u64);
            let avail_in_block = (block_end - pos) as usize;
            let take = avail_in_block.min(slice.len() - idx);

            if self.active_block == Some(block_idx) && self.expected_offset == pos {
                self.buf.extend_from_slice(&slice[idx..idx + take]);
                pos += take as u64;
                idx += take;
                self.expected_offset = pos;
                if self.buf.len() == block_len {
                    let completed = Bytes::from(std::mem::take(&mut self.buf));
                    self.active_block = None;
                    self.commit_block(block_idx, completed);
                }
                continue;
            }

            // Reset any stale partial accumulation before starting/skipping a new block.
            self.active_block = None;
            self.buf.clear();

            if pos == block_start {
                if self.is_already_cached(block_idx) {
                    pos += take as u64;
                    idx += take;
                    continue;
                }
                if take == block_len {
                    self.commit_block(block_idx, Bytes::copy_from_slice(&slice[idx..idx + take]));
                } else {
                    self.buf = Vec::with_capacity(block_len);
                    self.buf.extend_from_slice(&slice[idx..idx + take]);
                    self.active_block = Some(block_idx);
                    self.expected_offset = pos + take as u64;
                }
                pos += take as u64;
                idx += take;
            } else {
                // Stream started mid-block: skip to the next aligned block boundary
                // so partial blocks are never inserted into the cache.
                pos += take as u64;
                idx += take;
            }
        }
    }

    fn is_already_cached(&self, block_idx: u64) -> bool {
        lock_unpoisoned(&self.cache.inner)
            .blocks
            .contains_key(&block_idx)
    }

    fn commit_block(&self, block_idx: u64, data: Bytes) {
        let mut state = lock_unpoisoned(&self.cache.inner);
        if !state.blocks.contains_key(&block_idx) {
            insert_block(
                &mut state,
                block_idx,
                data,
                self.total_blocks,
                &self.cache.config,
            );
        }
    }
}

struct HybridStreamState {
    cache: Arc<BlockCache>,
    total_size: u64,
    prefix_chunks: VecDeque<Bytes>,
    cursor: u64,
    target_end: u64,
    active: Option<OpenedStream>,
    continuations: usize,
    tee: HeadCacheTee,
}

/// Per-relay hybrid aligned block cache + continuous pass-through stream.
pub(crate) struct BlockCache {
    client: Client,
    upstream: Upstream,
    config: CacheConfig,
    init_lock: TokioMutex<()>,
    inner: Arc<StdMutex<CacheInner>>,
    prefetch_permits: Arc<Semaphore>,
    prefetches: StdMutex<JoinSet<()>>,
    shutdown_rx: watch::Receiver<bool>,
}

impl BlockCache {
    pub(crate) fn new(
        client: Client,
        upstream: Upstream,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Arc<Self> {
        Self::with_config(client, upstream, CacheConfig::default(), shutdown_rx)
    }

    pub(crate) fn with_config(
        client: Client,
        upstream: Upstream,
        config: CacheConfig,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Arc<Self> {
        Arc::new(Self {
            client,
            upstream,
            config,
            init_lock: TokioMutex::new(()),
            inner: Arc::new(StdMutex::new(CacheInner::new())),
            prefetch_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_PREFETCHES)),
            prefetches: StdMutex::new(JoinSet::new()),
            shutdown_rx,
        })
    }

    /// Abort any active background prefetch tasks immediately on relay teardown.
    pub(crate) fn abort_prefetches(&self) {
        lock_unpoisoned(&self.prefetches).abort_all();
    }

    /// Serve an incoming loopback `GET` or `HEAD` request on `/input`.
    pub(crate) async fn handle_request(
        self: &Arc<Self>,
        method: Method,
        request_headers: HeaderMap,
    ) -> Result<Response, StatusCode> {
        if method != Method::GET && method != Method::HEAD {
            return Err(StatusCode::METHOD_NOT_ALLOWED);
        }
        let mode = lock_unpoisoned(&self.inner).mode.clone();
        match mode {
            RelayMode::PassThrough => self.passthrough(method, &request_headers).await,
            RelayMode::Cached(meta) => self.serve_cached(meta, method, &request_headers).await,
            RelayMode::Unknown => self.discover_and_serve(method, request_headers).await,
        }
    }

    async fn discover_and_serve(
        self: &Arc<Self>,
        method: Method,
        request_headers: HeaderMap,
    ) -> Result<Response, StatusCode> {
        let init_guard = self.init_lock.lock().await;
        let current = lock_unpoisoned(&self.inner).mode.clone();
        match current {
            RelayMode::PassThrough => {
                drop(init_guard);
                return self.passthrough(method, &request_headers).await;
            }
            RelayMode::Cached(meta) => {
                drop(init_guard);
                return self.serve_cached(meta, method, &request_headers).await;
            }
            RelayMode::Unknown => {}
        }

        if method == Method::HEAD {
            return self.discover_via_head(init_guard, &request_headers).await;
        }

        if let Some(intent) = parse_streaming_discovery_intent(
            &request_headers,
            self.config.max_block_cached_range_bytes,
        ) {
            return self
                .discover_streaming(init_guard, intent, &request_headers)
                .await;
        }

        let initial_block = initial_probe_block(&request_headers, self.config.block_size);
        self.discover_via_block(init_guard, initial_block, &request_headers)
            .await
    }

    async fn discover_streaming(
        self: &Arc<Self>,
        init_guard: tokio::sync::MutexGuard<'_, ()>,
        intent: StreamingIntent,
        request_headers: &HeaderMap,
    ) -> Result<Response, StatusCode> {
        let range_header = match intent.explicit_end {
            Some(end) => format!("bytes={}-{end}", intent.start),
            None => format!("bytes={}-", intent.start),
        };
        let resp = self
            .send_with_retry(Method::GET, Some(&range_header))
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;

        match resp.status() {
            StatusCode::OK => {
                lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                drop(init_guard);
                forward_upstream_response(resp, false)
            }
            StatusCode::RANGE_NOT_SATISFIABLE => {
                if let Some(total_size) = parse_content_range_unsatisfiable(resp.headers()) {
                    let meta = UpstreamMeta {
                        total_size,
                        content_type: None,
                    };
                    lock_unpoisoned(&self.inner).mode = RelayMode::Cached(meta.clone());
                    drop(init_guard);
                    if total_size == 0 && !intent.is_range {
                        return build_empty_ok(&meta);
                    }
                    return build_range_not_satisfiable(total_size);
                }
                if intent.start > 0 {
                    return self
                        .discover_via_block(init_guard, 0, request_headers)
                        .await;
                }
                lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                drop(init_guard);
                forward_upstream_response(resp, false)
            }
            StatusCode::PARTIAL_CONTENT => {
                if has_non_identity_encoding(resp.headers()) {
                    lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                    drop(init_guard);
                    return self.passthrough(Method::GET, request_headers).await;
                }
                let Some((s, e, total_size)) = parse_content_range_partial(resp.headers()) else {
                    lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                    drop(init_guard);
                    return self.passthrough(Method::GET, request_headers).await;
                };
                if total_size == 0 {
                    lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                    drop(init_guard);
                    return self.passthrough(Method::GET, request_headers).await;
                }
                let target_end = intent
                    .explicit_end
                    .map_or(total_size - 1, |end| end.min(total_size - 1));
                if s != intent.start
                    || e > target_end
                    || resp.content_length().is_some_and(|cl| cl != e - s + 1)
                {
                    lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                    drop(init_guard);
                    return self.passthrough(Method::GET, request_headers).await;
                }
                let meta = UpstreamMeta {
                    total_size,
                    content_type: resp.headers().get(CONTENT_TYPE).cloned(),
                };
                lock_unpoisoned(&self.inner).mode = RelayMode::Cached(meta.clone());
                drop(init_guard);

                let opened = OpenedStream {
                    stream: Box::pin(resp.bytes_stream()),
                    segment_end: e,
                };
                self.build_hybrid_response(
                    &meta,
                    intent.is_range,
                    intent.start,
                    target_end,
                    VecDeque::new(),
                    intent.start,
                    Some(opened),
                )
            }
            _ => Err(StatusCode::BAD_GATEWAY),
        }
    }

    async fn discover_via_block(
        self: &Arc<Self>,
        init_guard: tokio::sync::MutexGuard<'_, ()>,
        initial_block: u64,
        request_headers: &HeaderMap,
    ) -> Result<Response, StatusCode> {
        let outcome = self.probe_block_for_discovery(initial_block).await?;
        match outcome {
            DiscoveryOutcome::Cached { meta, block } => {
                let total_blocks = meta.total_size.div_ceil(self.config.block_size);
                {
                    let mut state = lock_unpoisoned(&self.inner);
                    state.mode = RelayMode::Cached(meta.clone());
                    if let Some((block_idx, bytes)) = block {
                        insert_block(&mut state, block_idx, bytes, total_blocks, &self.config);
                    }
                }
                drop(init_guard);
                self.serve_cached(meta, Method::GET, request_headers).await
            }
            DiscoveryOutcome::PassThrough(response) => {
                lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                drop(init_guard);
                match response {
                    Some(resp) => forward_upstream_response(resp, false),
                    None => self.passthrough(Method::GET, request_headers).await,
                }
            }
        }
    }

    async fn discover_via_head(
        self: &Arc<Self>,
        init_guard: tokio::sync::MutexGuard<'_, ()>,
        request_headers: &HeaderMap,
    ) -> Result<Response, StatusCode> {
        let resp = self
            .send_with_retry(Method::HEAD, None)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        if !matches!(
            resp.status(),
            StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE
        ) {
            return Err(StatusCode::BAD_GATEWAY);
        }
        if resp.status() == StatusCode::OK
            && accepts_byte_ranges(resp.headers())
            && !has_non_identity_encoding(resp.headers())
            && let Some(total_size) = parse_content_length(resp.headers())
        {
            let meta = UpstreamMeta {
                total_size,
                content_type: resp.headers().get(CONTENT_TYPE).cloned(),
            };
            lock_unpoisoned(&self.inner).mode = RelayMode::Cached(meta.clone());
            drop(init_guard);
            return self.serve_cached(meta, Method::HEAD, request_headers).await;
        }
        if resp.status() == StatusCode::OK {
            lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
        }
        drop(init_guard);
        forward_upstream_response(resp, true)
    }

    async fn probe_block_for_discovery(
        &self,
        initial_block: u64,
    ) -> Result<DiscoveryOutcome, StatusCode> {
        let mut block_idx = initial_block;
        for attempt in 0..2 {
            let b_start = block_idx.saturating_mul(self.config.block_size);
            let b_end = b_start.saturating_add(self.config.block_size - 1);
            let range_hdr = format!("bytes={b_start}-{b_end}");
            let resp = self
                .send_with_retry(Method::GET, Some(&range_hdr))
                .await
                .map_err(|_| StatusCode::BAD_GATEWAY)?;

            match resp.status() {
                StatusCode::OK => {
                    // Upstream ignored Range -> transparent pass-through without re-fetching.
                    return Ok(DiscoveryOutcome::PassThrough(Some(resp)));
                }
                StatusCode::RANGE_NOT_SATISFIABLE => {
                    if let Some(total_size) = parse_content_range_unsatisfiable(resp.headers()) {
                        return Ok(DiscoveryOutcome::Cached {
                            meta: UpstreamMeta {
                                total_size,
                                content_type: None,
                            },
                            block: None,
                        });
                    }
                    if block_idx > 0 && attempt == 0 {
                        block_idx = 0;
                        continue;
                    }
                    return Ok(DiscoveryOutcome::PassThrough(Some(resp)));
                }
                StatusCode::PARTIAL_CONTENT => {
                    if has_non_identity_encoding(resp.headers()) {
                        return Ok(DiscoveryOutcome::PassThrough(None));
                    }
                    let Some((s, e, total_size)) = parse_content_range_partial(resp.headers())
                    else {
                        return Ok(DiscoveryOutcome::PassThrough(None));
                    };
                    if s != b_start || e > b_end || total_size == 0 {
                        return Ok(DiscoveryOutcome::PassThrough(None));
                    }
                    let content_type = resp.headers().get(CONTENT_TYPE).cloned();
                    let expected_end = b_end.min(total_size - 1);
                    let first_len =
                        usize::try_from(e - s + 1).map_err(|_| StatusCode::BAD_GATEWAY)?;
                    let first_bytes = read_exact_bounded(resp, first_len)
                        .await
                        .map_err(|_| StatusCode::BAD_GATEWAY)?;
                    let full_block = if e == expected_end {
                        first_bytes
                    } else {
                        let expected_total = usize::try_from(expected_end - b_start + 1)
                            .map_err(|_| StatusCode::BAD_GATEWAY)?;
                        let mut buf = Vec::with_capacity(expected_total);
                        buf.extend_from_slice(&first_bytes);
                        self.fetch_remaining_subchunks(&mut buf, e + 1, expected_end, total_size)
                            .await
                            .map_err(|_| StatusCode::BAD_GATEWAY)?;
                        Bytes::from(buf)
                    };
                    return Ok(DiscoveryOutcome::Cached {
                        meta: UpstreamMeta {
                            total_size,
                            content_type,
                        },
                        block: Some((block_idx, full_block)),
                    });
                }
                _ => return Err(StatusCode::BAD_GATEWAY),
            }
        }
        Err(StatusCode::BAD_GATEWAY)
    }

    async fn serve_cached(
        self: &Arc<Self>,
        meta: UpstreamMeta,
        method: Method,
        request_headers: &HeaderMap,
    ) -> Result<Response, StatusCode> {
        let (is_range, start, end, is_open_ended) = match request_headers.get(RANGE) {
            None => {
                if meta.total_size == 0 {
                    return build_empty_ok(&meta);
                }
                (false, 0u64, meta.total_size - 1, true)
            }
            Some(raw) => {
                let Ok(spec) = raw.to_str() else {
                    return build_range_not_satisfiable(meta.total_size);
                };
                match parse_request_range(spec, meta.total_size) {
                    ParsedRange::Single(start, end, open_ended) => (true, start, end, open_ended),
                    ParsedRange::MultiRange => {
                        return self.passthrough(method, request_headers).await;
                    }
                    ParsedRange::Unsatisfiable => {
                        return build_range_not_satisfiable(meta.total_size);
                    }
                }
            }
        };

        let content_length = end - start + 1;
        if method == Method::HEAD {
            return build_headers_only(&meta, is_range, start, end, content_length);
        }

        // Large or open-ended sequential reads serve any contiguous cached
        // prefix directly from memory and then stream the remainder via ONE
        // continuous upstream connection (passively teeing head blocks).
        if is_open_ended || content_length > self.config.max_block_cached_range_bytes {
            return self
                .serve_hybrid_stream(meta, is_range, start, end, request_headers)
                .await;
        }

        // Bounded small reads (<= 2 MiB) use the aligned 512 KiB block cache
        // with singleflight coalescing and 1-block sequential read-ahead.
        let block_size = self.config.block_size;
        let first_block = start / block_size;
        let last_block = end / block_size;

        let first_data = match self.get_block(first_block, meta.total_size).await {
            Ok(bytes) => bytes,
            Err(FetchError::RangeUnsupported) => {
                self.downgrade_to_passthrough();
                return self.passthrough(method, request_headers).await;
            }
            Err(FetchError::BadGateway) => return Err(StatusCode::BAD_GATEWAY),
        };
        let first_chunk = slice_block(&first_data, first_block, block_size, start, end)
            .ok_or(StatusCode::BAD_GATEWAY)?;

        let builder = start_response_builder(&meta, is_range, start, end, content_length);
        if first_block == last_block {
            return builder
                .body(Body::from(first_chunk))
                .map_err(|_| StatusCode::BAD_GATEWAY);
        }

        let cache = Arc::clone(self);
        let total_size = meta.total_size;
        let body_stream = stream::try_unfold(
            (Some(first_chunk), first_block + 1),
            move |(pending_first, next_block)| {
                let cache = Arc::clone(&cache);
                async move {
                    if let Some(chunk) = pending_first {
                        return Ok::<_, std::io::Error>(Some((chunk, (None, next_block))));
                    }
                    if next_block > last_block {
                        return Ok(None);
                    }
                    let block = cache
                        .get_block(next_block, total_size)
                        .await
                        .map_err(|_| std::io::Error::other("upstream block fetch failed"))?;
                    let chunk = slice_block(&block, next_block, block_size, start, end)
                        .ok_or_else(|| std::io::Error::other("invalid block slice"))?;
                    Ok(Some((chunk, (None, next_block + 1))))
                }
            },
        );
        builder
            .body(Body::from_stream(body_stream))
            .map_err(|_| StatusCode::BAD_GATEWAY)
    }

    async fn serve_hybrid_stream(
        self: &Arc<Self>,
        meta: UpstreamMeta,
        is_range: bool,
        start: u64,
        end: u64,
        request_headers: &HeaderMap,
    ) -> Result<Response, StatusCode> {
        let block_size = self.config.block_size;
        let first_block = start / block_size;
        let last_block = end / block_size;

        let mut cached_blocks: Vec<(u64, Bytes)> = Vec::new();
        let mut next_block = first_block;
        {
            let mut guard = lock_unpoisoned(&self.inner);
            let state = &mut *guard;
            while next_block <= last_block {
                if let Some(entry) = state.blocks.get_mut(&next_block) {
                    state.access_seq = state.access_seq.saturating_add(1);
                    entry.last_access = state.access_seq;
                    cached_blocks.push((next_block, entry.data.clone()));
                    next_block += 1;
                } else {
                    break;
                }
            }
        }

        let mut prefix_chunks = VecDeque::with_capacity(cached_blocks.len());
        for (block_idx, data) in cached_blocks {
            let chunk = slice_block(&data, block_idx, block_size, start, end)
                .ok_or(StatusCode::BAD_GATEWAY)?;
            prefix_chunks.push_back(chunk);
        }

        // Entire requested range is already in memory -> zero upstream requests!
        if next_block > last_block {
            let content_length = end - start + 1;
            let builder = start_response_builder(&meta, is_range, start, end, content_length);
            if prefix_chunks.len() == 1
                && let Some(only) = prefix_chunks.pop_front()
            {
                return builder
                    .body(Body::from(only))
                    .map_err(|_| StatusCode::BAD_GATEWAY);
            }
            let body_stream = stream::iter(prefix_chunks.into_iter().map(Ok::<_, std::io::Error>));
            return builder
                .body(Body::from_stream(body_stream))
                .map_err(|_| StatusCode::BAD_GATEWAY);
        }

        let stream_start = if prefix_chunks.is_empty() {
            start
        } else {
            next_block.saturating_mul(block_size)
        };
        if stream_start > end {
            return Err(StatusCode::BAD_GATEWAY);
        }

        // When no cached prefix exists, open the upstream stream eagerly before
        // committing response headers so transient retries, 200-passthrough
        // downgrade, and 502 status errors are surfaced cleanly.
        // When a cached prefix exists, defer opening upstream until the client
        // actually consumes past the cached prefix so header-only readers
        // (e.g. seek restarts reading MKV headers/fonts) open zero upstream
        // connections.
        let initial_stream = if prefix_chunks.is_empty() {
            match self
                .open_upstream_range_stream(stream_start, end, meta.total_size)
                .await
            {
                Ok(opened) => Some(opened),
                Err(StreamOpenError::RangeUnsupported(resp)) => {
                    self.downgrade_to_passthrough();
                    if !is_range && start == 0 {
                        return forward_upstream_response(resp, false);
                    }
                    return self.passthrough(Method::GET, request_headers).await;
                }
                Err(StreamOpenError::BadGateway) => return Err(StatusCode::BAD_GATEWAY),
            }
        } else {
            None
        };

        self.build_hybrid_response(
            &meta,
            is_range,
            start,
            end,
            prefix_chunks,
            stream_start,
            initial_stream,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_hybrid_response(
        self: &Arc<Self>,
        meta: &UpstreamMeta,
        is_range: bool,
        start: u64,
        end: u64,
        prefix_chunks: VecDeque<Bytes>,
        stream_start: u64,
        initial_stream: Option<OpenedStream>,
    ) -> Result<Response, StatusCode> {
        let content_length = end - start + 1;
        let builder = start_response_builder(meta, is_range, start, end, content_length);
        let initial_state = HybridStreamState {
            cache: Arc::clone(self),
            total_size: meta.total_size,
            prefix_chunks,
            cursor: stream_start,
            target_end: end,
            active: initial_stream,
            continuations: 0,
            tee: HeadCacheTee::new(Arc::clone(self), meta.total_size),
        };
        let body_stream = stream::try_unfold(initial_state, |mut st| async move {
            if let Some(chunk) = st.prefix_chunks.pop_front() {
                return Ok::<_, std::io::Error>(Some((chunk, st)));
            }
            loop {
                if st.cursor > st.target_end {
                    return Ok(None);
                }
                if st.active.is_none() {
                    if *st.cache.shutdown_rx.borrow() {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::ConnectionAborted,
                            "relay shutting down",
                        ));
                    }
                    if st.continuations >= MAX_STREAM_CONTINUATIONS {
                        return Err(std::io::Error::other(
                            "upstream range continuation limit exceeded",
                        ));
                    }
                    st.continuations += 1;
                    let opened = match st
                        .cache
                        .open_upstream_range_stream(st.cursor, st.target_end, st.total_size)
                        .await
                    {
                        Ok(opened) => opened,
                        Err(StreamOpenError::RangeUnsupported(_)) => {
                            st.cache.downgrade_to_passthrough();
                            return Err(std::io::Error::other(
                                "upstream stopped supporting byte ranges",
                            ));
                        }
                        Err(StreamOpenError::BadGateway) => {
                            return Err(std::io::Error::other("upstream stream open failed"));
                        }
                    };
                    st.active = Some(opened);
                }
                let next_item = match st.active.as_mut() {
                    Some(active) => active.stream.next().await,
                    None => continue,
                };
                match next_item {
                    Some(Ok(chunk)) => {
                        if chunk.is_empty() {
                            continue;
                        }
                        let seg_end = match st.active.as_ref() {
                            Some(active) => active.segment_end,
                            None => continue,
                        };
                        let seg_remaining = seg_end.saturating_sub(st.cursor).saturating_add(1);
                        if chunk.len() as u64 > seg_remaining {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "upstream response exceeded content-range",
                            ));
                        }
                        st.tee.observe(st.cursor, &chunk);
                        st.cursor = st.cursor.saturating_add(chunk.len() as u64);
                        return Ok(Some((chunk, st)));
                    }
                    Some(Err(_)) => {
                        return Err(std::io::Error::other("upstream stream read error"));
                    }
                    None => {
                        let seg_end = st
                            .active
                            .take()
                            .map_or(st.cursor.saturating_sub(1), |a| a.segment_end);
                        if st.cursor <= seg_end {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                "upstream stream truncated",
                            ));
                        }
                    }
                }
            }
        });
        builder
            .body(Body::from_stream(body_stream))
            .map_err(|_| StatusCode::BAD_GATEWAY)
    }

    async fn open_upstream_range_stream(
        &self,
        start: u64,
        end: u64,
        total_size: u64,
    ) -> Result<OpenedStream, StreamOpenError> {
        let range_hdr = format!("bytes={start}-{end}");
        let resp = self
            .send_with_retry(Method::GET, Some(&range_hdr))
            .await
            .map_err(|_| StreamOpenError::BadGateway)?;

        match resp.status() {
            StatusCode::OK => return Err(StreamOpenError::RangeUnsupported(resp)),
            StatusCode::PARTIAL_CONTENT => {}
            _ => return Err(StreamOpenError::BadGateway),
        }
        if has_non_identity_encoding(resp.headers()) {
            return Err(StreamOpenError::BadGateway);
        }
        let (s, e, total) =
            parse_content_range_partial(resp.headers()).ok_or(StreamOpenError::BadGateway)?;
        if s != start
            || e > end
            || total != total_size
            || resp.content_length().is_some_and(|cl| cl != e - s + 1)
        {
            return Err(StreamOpenError::BadGateway);
        }
        Ok(OpenedStream {
            stream: Box::pin(resp.bytes_stream()),
            segment_end: e,
        })
    }

    async fn get_block(
        self: &Arc<Self>,
        block_idx: u64,
        total_size: u64,
    ) -> Result<Bytes, FetchError> {
        self.get_block_inner(block_idx, total_size, true).await
    }

    async fn get_block_inner(
        self: &Arc<Self>,
        block_idx: u64,
        total_size: u64,
        trigger_prefetch: bool,
    ) -> Result<Bytes, FetchError> {
        let total_blocks = total_size.div_ceil(self.config.block_size);
        if block_idx >= total_blocks {
            return Err(FetchError::BadGateway);
        }

        let should_prefetch_next = if trigger_prefetch {
            let mut state = lock_unpoisoned(&self.inner);
            let sequential = block_idx > 0 && state.recent_blocks.contains(&(block_idx - 1));
            record_recent(&mut state.recent_blocks, block_idx);
            sequential && block_idx + 1 < total_blocks
        } else {
            false
        };
        if should_prefetch_next {
            self.maybe_prefetch(block_idx + 1, total_size);
        }

        loop {
            enum Action {
                Hit(Bytes),
                Follow(Arc<Inflight>),
                Lead(Arc<Inflight>),
            }

            let action = {
                let mut guard = lock_unpoisoned(&self.inner);
                let state = &mut *guard;
                if let Some(entry) = state.blocks.get_mut(&block_idx) {
                    state.access_seq = state.access_seq.saturating_add(1);
                    entry.last_access = state.access_seq;
                    Action::Hit(entry.data.clone())
                } else if let Some(inflight) = state.inflight.get(&block_idx) {
                    Action::Follow(Arc::clone(inflight))
                } else {
                    let inflight = Arc::new(Inflight::new());
                    state.inflight.insert(block_idx, Arc::clone(&inflight));
                    Action::Lead(inflight)
                }
            };

            match action {
                Action::Hit(bytes) => return Ok(bytes),
                Action::Follow(inflight) => {
                    let notified = inflight.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if let Some(res) = lock_unpoisoned(&inflight.result).clone() {
                        return res;
                    }
                    notified.await;
                    if let Some(res) = lock_unpoisoned(&inflight.result).clone() {
                        return res;
                    }
                }
                Action::Lead(inflight) => {
                    let mut guard = InflightGuard {
                        inner: Arc::clone(&self.inner),
                        block_idx,
                        inflight: Arc::clone(&inflight),
                        completed: false,
                    };
                    let res = self.fetch_block_upstream(block_idx, total_size).await;
                    {
                        let mut state = lock_unpoisoned(&self.inner);
                        if let Ok(ref bytes) = res {
                            insert_block(
                                &mut state,
                                block_idx,
                                bytes.clone(),
                                total_blocks,
                                &self.config,
                            );
                        }
                        if state
                            .inflight
                            .get(&block_idx)
                            .is_some_and(|cur| Arc::ptr_eq(cur, &inflight))
                        {
                            state.inflight.remove(&block_idx);
                        }
                        *lock_unpoisoned(&inflight.result) = Some(res.clone());
                    }
                    guard.completed = true;
                    inflight.notify.notify_waiters();
                    return res;
                }
            }
        }
    }

    fn maybe_prefetch(self: &Arc<Self>, next_block: u64, total_size: u64) {
        if *self.shutdown_rx.borrow() {
            return;
        }
        {
            let state = lock_unpoisoned(&self.inner);
            if state.blocks.contains_key(&next_block) || state.inflight.contains_key(&next_block) {
                return;
            }
        }
        let Ok(permit) = self.prefetch_permits.clone().try_acquire_owned() else {
            return;
        };
        let cache = Arc::clone(self);
        let mut shutdown_rx = self.shutdown_rx.clone();
        let mut tasks = lock_unpoisoned(&self.prefetches);
        while tasks.try_join_next().is_some() {}
        tasks.spawn(async move {
            let _permit = permit;
            tokio::select! {
                _ = wait_shutdown(&mut shutdown_rx) => {}
                _ = cache.get_block_inner(next_block, total_size, false) => {}
            }
        });
    }

    async fn fetch_block_upstream(
        &self,
        block_idx: u64,
        total_size: u64,
    ) -> Result<Bytes, FetchError> {
        let b_start = block_idx
            .checked_mul(self.config.block_size)
            .ok_or(FetchError::BadGateway)?;
        if b_start >= total_size {
            return Err(FetchError::BadGateway);
        }
        let b_end = b_start
            .saturating_add(self.config.block_size - 1)
            .min(total_size - 1);
        let range_hdr = format!("bytes={b_start}-{b_end}");
        let mut shutdown_rx = self.shutdown_rx.clone();

        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            if *shutdown_rx.borrow() {
                return Err(FetchError::BadGateway);
            }
            let next_backoff = RETRY_BACKOFF_MS
                .get(attempt)
                .copied()
                .map(Duration::from_millis);
            let req = self
                .upstream
                .request(&self.client, Method::GET)
                .header(RANGE, &range_hdr);
            let outcome = tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => return Err(FetchError::BadGateway),
                res = req.send() => res,
            };
            let retry_delay = match outcome {
                Ok(resp) => match resp.status() {
                    StatusCode::OK => return Err(FetchError::RangeUnsupported),
                    StatusCode::PARTIAL_CONTENT => {
                        if has_non_identity_encoding(resp.headers()) {
                            return Err(FetchError::BadGateway);
                        }
                        let Some((s, e, total)) = parse_content_range_partial(resp.headers())
                        else {
                            return Err(FetchError::BadGateway);
                        };
                        if s != b_start || e > b_end || total != total_size {
                            return Err(FetchError::BadGateway);
                        }
                        let first_len =
                            usize::try_from(e - s + 1).map_err(|_| FetchError::BadGateway)?;
                        match read_exact_bounded(resp, first_len).await {
                            Ok(first) => {
                                if e == b_end {
                                    return Ok(first);
                                }
                                let expected_total = usize::try_from(b_end - b_start + 1)
                                    .map_err(|_| FetchError::BadGateway)?;
                                let mut buf = Vec::with_capacity(expected_total);
                                buf.extend_from_slice(&first);
                                self.fetch_remaining_subchunks(&mut buf, e + 1, b_end, total_size)
                                    .await?;
                                return Ok(Bytes::from(buf));
                            }
                            Err(_) => match next_backoff {
                                Some(delay) => delay,
                                None => return Err(FetchError::BadGateway),
                            },
                        }
                    }
                    status if is_transient_status(status) => match next_backoff {
                        Some(default_delay) => {
                            parse_retry_after_delay(resp.headers(), default_delay)
                        }
                        None => return Err(FetchError::BadGateway),
                    },
                    _ => return Err(FetchError::BadGateway),
                },
                Err(_) => match next_backoff {
                    Some(default_delay) => default_delay,
                    None => return Err(FetchError::BadGateway),
                },
            };

            tracing::warn!(
                attempt = attempt + 1,
                max_attempts = MAX_TRANSIENT_RETRIES + 1,
                delay_ms = retry_delay.as_millis() as u64,
                "retrying transient upstream block fetch"
            );
            tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => return Err(FetchError::BadGateway),
                _ = tokio::time::sleep(retry_delay) => {}
            }
        }
        Err(FetchError::BadGateway)
    }

    async fn fetch_remaining_subchunks(
        &self,
        buf: &mut Vec<u8>,
        mut cursor: u64,
        b_end: u64,
        total_size: u64,
    ) -> Result<(), FetchError> {
        for _ in 0..MAX_SUBCHUNKS_PER_BLOCK {
            if cursor > b_end {
                return Ok(());
            }
            let range_hdr = format!("bytes={cursor}-{b_end}");
            let resp = self
                .send_with_retry(Method::GET, Some(&range_hdr))
                .await
                .map_err(|_| FetchError::BadGateway)?;
            if resp.status() != StatusCode::PARTIAL_CONTENT
                || has_non_identity_encoding(resp.headers())
            {
                return Err(FetchError::BadGateway);
            }
            let (s, e, total) =
                parse_content_range_partial(resp.headers()).ok_or(FetchError::BadGateway)?;
            if s != cursor || e > b_end || total != total_size {
                return Err(FetchError::BadGateway);
            }
            let chunk_len = usize::try_from(e - s + 1).map_err(|_| FetchError::BadGateway)?;
            let chunk = read_exact_bounded(resp, chunk_len).await?;
            buf.extend_from_slice(&chunk);
            cursor = e + 1;
        }
        if cursor > b_end {
            Ok(())
        } else {
            Err(FetchError::BadGateway)
        }
    }

    async fn send_with_retry(
        &self,
        method: Method,
        range: Option<&str>,
    ) -> Result<reqwest::Response, ()> {
        let mut shutdown_rx = self.shutdown_rx.clone();
        for attempt in 0..=MAX_TRANSIENT_RETRIES {
            if *shutdown_rx.borrow() {
                return Err(());
            }
            let next_backoff = RETRY_BACKOFF_MS
                .get(attempt)
                .copied()
                .map(Duration::from_millis);
            let mut req = self.upstream.request(&self.client, method.clone());
            if let Some(r) = range {
                req = req.header(RANGE, r);
            }
            let outcome = tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => return Err(()),
                res = req.send() => res,
            };
            let retry_delay = match outcome {
                Ok(resp) if !is_transient_status(resp.status()) => return Ok(resp),
                Ok(resp) => match next_backoff {
                    Some(default_delay) => parse_retry_after_delay(resp.headers(), default_delay),
                    None => return Ok(resp),
                },
                Err(_) => match next_backoff {
                    Some(default_delay) => default_delay,
                    None => return Err(()),
                },
            };
            tracing::warn!(
                attempt = attempt + 1,
                max_attempts = MAX_TRANSIENT_RETRIES + 1,
                delay_ms = retry_delay.as_millis() as u64,
                "retrying transient upstream relay request"
            );
            tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => return Err(()),
                _ = tokio::time::sleep(retry_delay) => {}
            }
        }
        Err(())
    }

    fn downgrade_to_passthrough(&self) {
        let mut state = lock_unpoisoned(&self.inner);
        state.mode = RelayMode::PassThrough;
        state.blocks.clear();
        state.current_bytes = 0;
    }

    async fn passthrough(
        &self,
        method: Method,
        request_headers: &HeaderMap,
    ) -> Result<Response, StatusCode> {
        let range = request_headers.get(RANGE).and_then(|v| v.to_str().ok());
        let response = self
            .send_with_retry(method.clone(), range)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        if !matches!(
            response.status(),
            StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE
        ) {
            return Err(StatusCode::BAD_GATEWAY);
        }
        forward_upstream_response(response, method == Method::HEAD)
    }

    #[cfg(test)]
    pub(crate) fn cached_block_indices(&self) -> Vec<u64> {
        let mut keys: Vec<u64> = lock_unpoisoned(&self.inner)
            .blocks
            .keys()
            .copied()
            .collect();
        keys.sort_unstable();
        keys
    }

    #[cfg(test)]
    pub(crate) fn cached_bytes(&self) -> usize {
        lock_unpoisoned(&self.inner).current_bytes
    }
}

enum DiscoveryOutcome {
    Cached {
        meta: UpstreamMeta,
        block: Option<(u64, Bytes)>,
    },
    PassThrough(Option<reqwest::Response>),
}

enum ParsedRange {
    /// `(start, end, is_open_ended)`.
    Single(u64, u64, bool),
    MultiRange,
    Unsatisfiable,
}

fn is_transient_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::TOO_MANY_REQUESTS
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::GATEWAY_TIMEOUT
    )
}

fn parse_retry_after_delay(headers: &HeaderMap, default_delay: Duration) -> Duration {
    headers
        .get(RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|secs| Duration::from_secs(secs).clamp(MIN_RETRY_AFTER, MAX_RETRY_AFTER))
        .unwrap_or(default_delay)
}

fn parse_streaming_discovery_intent(
    headers: &HeaderMap,
    max_block_cached_range_bytes: u64,
) -> Option<StreamingIntent> {
    let Some(raw) = headers.get(RANGE) else {
        return Some(StreamingIntent {
            is_range: false,
            start: 0,
            explicit_end: None,
        });
    };
    let trimmed = raw.to_str().ok()?.trim();
    let (unit, spec) = trimmed.split_once('=')?;
    if !unit.trim().eq_ignore_ascii_case("bytes") {
        return None;
    }
    let spec = spec.trim();
    if spec.contains(',') {
        return None;
    }
    let (start_str, end_str) = spec.split_once('-')?;
    let start_str = start_str.trim();
    let end_str = end_str.trim();
    if start_str.is_empty() {
        return None;
    }
    let start = start_str.parse::<u64>().ok()?;
    if end_str.is_empty() {
        return Some(StreamingIntent {
            is_range: true,
            start,
            explicit_end: None,
        });
    }
    let end = end_str.parse::<u64>().ok()?;
    if end < start {
        return None;
    }
    let len = end.saturating_sub(start).saturating_add(1);
    if len > max_block_cached_range_bytes {
        Some(StreamingIntent {
            is_range: true,
            start,
            explicit_end: Some(end),
        })
    } else {
        None
    }
}

fn lock_unpoisoned<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|err| err.into_inner())
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

fn record_recent(recent: &mut VecDeque<u64>, block_idx: u64) {
    if recent.back() == Some(&block_idx) {
        return;
    }
    if recent.len() >= RECENT_BLOCK_WINDOW {
        recent.pop_front();
    }
    recent.push_back(block_idx);
}

fn is_pinned(block_idx: u64, total_blocks: u64, config: &CacheConfig) -> bool {
    block_idx < config.head_pin_blocks
        || block_idx >= total_blocks.saturating_sub(config.tail_pin_blocks)
}

fn insert_block(
    state: &mut CacheInner,
    block_idx: u64,
    data: Bytes,
    total_blocks: u64,
    config: &CacheConfig,
) {
    let data_len = data.len();
    if data_len > config.max_cache_bytes {
        return;
    }
    if let Some(old) = state.blocks.remove(&block_idx) {
        state.current_bytes = state.current_bytes.saturating_sub(old.data.len());
    }
    while state.current_bytes.saturating_add(data_len) > config.max_cache_bytes
        && !state.blocks.is_empty()
    {
        // Evict least-recently-used unpinned middle blocks first; only evict
        // oldest pinned head/tail blocks if pinned blocks alone exceed budget.
        let victim = state
            .blocks
            .iter()
            .filter(|&(&idx, _)| !is_pinned(idx, total_blocks, config))
            .min_by_key(|(_, entry)| entry.last_access)
            .map(|(&idx, _)| idx)
            .or_else(|| {
                state
                    .blocks
                    .iter()
                    .min_by_key(|(_, entry)| entry.last_access)
                    .map(|(&idx, _)| idx)
            });
        let Some(victim_idx) = victim else {
            break;
        };
        if let Some(removed) = state.blocks.remove(&victim_idx) {
            state.current_bytes = state.current_bytes.saturating_sub(removed.data.len());
        }
    }
    state.access_seq = state.access_seq.saturating_add(1);
    let seq = state.access_seq;
    state.current_bytes = state.current_bytes.saturating_add(data_len);
    state.blocks.insert(
        block_idx,
        BlockEntry {
            data,
            last_access: seq,
        },
    );
}

fn slice_block(
    block: &Bytes,
    block_idx: u64,
    block_size: u64,
    req_start: u64,
    req_end: u64,
) -> Option<Bytes> {
    let block_base = block_idx.checked_mul(block_size)?;
    let block_len = block.len() as u64;
    if block_len == 0 {
        return None;
    }
    let block_last = block_base.checked_add(block_len - 1)?;
    let lo = req_start.max(block_base).checked_sub(block_base)?;
    let hi = req_end
        .min(block_last)
        .checked_sub(block_base)?
        .checked_add(1)?;
    let lo_usize = usize::try_from(lo).ok()?;
    let hi_usize = usize::try_from(hi).ok()?;
    if lo_usize >= hi_usize || hi_usize > block.len() {
        return None;
    }
    Some(block.slice(lo_usize..hi_usize))
}

fn initial_probe_block(headers: &HeaderMap, block_size: u64) -> u64 {
    let Some(raw) = headers.get(RANGE).and_then(|v| v.to_str().ok()) else {
        return 0;
    };
    let trimmed = raw.trim();
    let Some((unit, spec)) = trimmed.split_once('=') else {
        return 0;
    };
    if !unit.trim().eq_ignore_ascii_case("bytes") || spec.contains(',') {
        return 0;
    }
    let Some((start_str, _end_str)) = spec.trim().split_once('-') else {
        return 0;
    };
    if start_str.is_empty() {
        return 0;
    }
    start_str
        .trim()
        .parse::<u64>()
        .ok()
        .map_or(0, |start| start / block_size)
}

fn parse_request_range(raw: &str, total_size: u64) -> ParsedRange {
    let trimmed = raw.trim();
    let Some((unit, spec)) = trimmed.split_once('=') else {
        return ParsedRange::Unsatisfiable;
    };
    if !unit.trim().eq_ignore_ascii_case("bytes") {
        return ParsedRange::Unsatisfiable;
    }
    let spec = spec.trim();
    if spec.contains(',') {
        return ParsedRange::MultiRange;
    }
    let Some((start_str, end_str)) = spec.split_once('-') else {
        return ParsedRange::Unsatisfiable;
    };
    let start_str = start_str.trim();
    let end_str = end_str.trim();
    if total_size == 0 {
        return ParsedRange::Unsatisfiable;
    }
    if start_str.is_empty() {
        let Ok(suffix) = end_str.parse::<u64>() else {
            return ParsedRange::Unsatisfiable;
        };
        if suffix == 0 {
            return ParsedRange::Unsatisfiable;
        }
        let start = total_size.saturating_sub(suffix);
        return ParsedRange::Single(start, total_size - 1, false);
    }
    let Ok(start) = start_str.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if start >= total_size {
        return ParsedRange::Unsatisfiable;
    }
    if end_str.is_empty() {
        return ParsedRange::Single(start, total_size - 1, true);
    }
    let Ok(end) = end_str.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if start > end {
        return ParsedRange::Unsatisfiable;
    }
    ParsedRange::Single(start, end.min(total_size - 1), false)
}

fn parse_content_range_partial(headers: &HeaderMap) -> Option<(u64, u64, u64)> {
    let raw = headers.get(CONTENT_RANGE)?.to_str().ok()?.trim();
    let rest = raw.strip_prefix("bytes ")?;
    let (range_part, total_part) = rest.split_once('/')?;
    let (start_part, end_part) = range_part.split_once('-')?;
    let start = start_part.parse::<u64>().ok()?;
    let end = end_part.parse::<u64>().ok()?;
    let total = total_part.parse::<u64>().ok()?;
    (start <= end && end < total).then_some((start, end, total))
}

fn parse_content_range_unsatisfiable(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(CONTENT_RANGE)?.to_str().ok()?.trim();
    let total = raw.strip_prefix("bytes */")?.parse::<u64>().ok()?;
    Some(total)
}

fn parse_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .trim()
        .parse()
        .ok()
}

fn accepts_byte_ranges(headers: &HeaderMap) -> bool {
    headers
        .get(ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("bytes"))
        })
}

fn has_non_identity_encoding(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().eq_ignore_ascii_case("identity"))
}

async fn read_exact_bounded(
    response: reqwest::Response,
    expected: usize,
) -> Result<Bytes, FetchError> {
    if let Some(cl) = response.content_length()
        && cl != expected as u64
    {
        return Err(FetchError::BadGateway);
    }
    let mut stream = response.bytes_stream();
    let mut first: Option<Bytes> = None;
    let mut combined: Option<Vec<u8>> = None;
    let mut total = 0usize;

    while let Some(item) = stream.next().await {
        let chunk = item.map_err(|_| FetchError::BadGateway)?;
        if chunk.is_empty() {
            continue;
        }
        total = total
            .checked_add(chunk.len())
            .ok_or(FetchError::BadGateway)?;
        if total > expected {
            return Err(FetchError::BadGateway);
        }
        if let Some(buf) = combined.as_mut() {
            buf.extend_from_slice(&chunk);
        } else if let Some(prev) = first.take() {
            let mut buf = Vec::with_capacity(expected);
            buf.extend_from_slice(&prev);
            buf.extend_from_slice(&chunk);
            combined = Some(buf);
        } else {
            first = Some(chunk);
        }
    }

    if total != expected {
        return Err(FetchError::BadGateway);
    }
    if let Some(buf) = combined {
        Ok(Bytes::from(buf))
    } else if let Some(single) = first {
        Ok(single)
    } else if expected == 0 {
        Ok(Bytes::new())
    } else {
        Err(FetchError::BadGateway)
    }
}

fn start_response_builder(
    meta: &UpstreamMeta,
    is_range: bool,
    start: u64,
    end: u64,
    content_length: u64,
) -> suyori_plugin_sdk::axum::http::response::Builder {
    let mut builder = Response::builder()
        .status(if is_range {
            StatusCode::PARTIAL_CONTENT
        } else {
            StatusCode::OK
        })
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_LENGTH, content_length);
    if is_range {
        builder = builder.header(
            CONTENT_RANGE,
            format!("bytes {start}-{end}/{}", meta.total_size),
        );
    }
    if let Some(ct) = &meta.content_type {
        builder = builder.header(CONTENT_TYPE, ct);
    }
    builder
}

fn build_headers_only(
    meta: &UpstreamMeta,
    is_range: bool,
    start: u64,
    end: u64,
    content_length: u64,
) -> Result<Response, StatusCode> {
    start_response_builder(meta, is_range, start, end, content_length)
        .body(Body::empty())
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

fn build_empty_ok(meta: &UpstreamMeta) -> Result<Response, StatusCode> {
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_LENGTH, 0);
    if let Some(ct) = &meta.content_type {
        builder = builder.header(CONTENT_TYPE, ct);
    }
    builder
        .body(Body::empty())
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

fn build_range_not_satisfiable(total_size: u64) -> Result<Response, StatusCode> {
    Response::builder()
        .status(StatusCode::RANGE_NOT_SATISFIABLE)
        .header(CONTENT_RANGE, format!("bytes */{total_size}"))
        .header(CONTENT_LENGTH, 0)
        .body(Body::empty())
        .map_err(|_| StatusCode::BAD_GATEWAY)
}

fn forward_upstream_response(
    response: reqwest::Response,
    empty_body: bool,
) -> Result<Response, StatusCode> {
    let mut builder = Response::builder().status(response.status());
    for name in [CONTENT_TYPE, CONTENT_LENGTH, CONTENT_RANGE, ACCEPT_RANGES] {
        if let Some(value) = response.headers().get(&name) {
            builder = builder.header(name, value);
        }
    }
    let body = if empty_body {
        Body::empty()
    } else {
        Body::from_stream(response.bytes_stream())
    };
    builder.body(body).map_err(|_| StatusCode::BAD_GATEWAY)
}

#[cfg(test)]
mod tests;
