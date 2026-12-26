//! Bounded in-memory aligned block cache with singleflight coalescing and
//! 1-block sequential read-ahead for the session loopback relay.
//!
//! Keeps upstream URLs and credentials out of logs and responses, falls back
//! transparently to streaming pass-through when upstream does not support HTTP
//! byte ranges, and prioritizes keeping head/tail container metadata blocks
//! pinned across seeks.
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard};

use futures_util::{StreamExt, stream};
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
/// Leading blocks kept pinned ahead of middle blocks (first 8 MiB: EBML/SeekHead/Tracks/Attachments).
pub(crate) const HEAD_PIN_BLOCKS: u64 = 16;
/// Trailing blocks kept pinned ahead of middle blocks (last 2 MiB: Cues/moov).
pub(crate) const TAIL_PIN_BLOCKS: u64 = 4;

const MAX_CONCURRENT_PREFETCHES: usize = 2;
const RECENT_BLOCK_WINDOW: usize = 8;
const MAX_SUBCHUNKS_PER_BLOCK: usize = 8;

/// Tunable cache geometry (production uses `Default`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct CacheConfig {
    pub block_size: u64,
    pub max_cache_bytes: usize,
    pub head_pin_blocks: u64,
    pub tail_pin_blocks: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            block_size: BLOCK_SIZE,
            max_cache_bytes: MAX_CACHE_BYTES,
            head_pin_blocks: HEAD_PIN_BLOCKS,
            tail_pin_blocks: TAIL_PIN_BLOCKS,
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

/// Per-relay bounded aligned block cache with singleflight coalescing and
/// best-effort 1-block sequential read-ahead.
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

        // Probe the aligned block needed by this first GET so discovery and the
        // first block read complete in a single upstream RTT.
        let initial_block = initial_probe_block(&request_headers, self.config.block_size);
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
                self.serve_cached(meta, method, &request_headers).await
            }
            DiscoveryOutcome::PassThrough(response) => {
                lock_unpoisoned(&self.inner).mode = RelayMode::PassThrough;
                drop(init_guard);
                match response {
                    Some(resp) => forward_upstream_response(resp, false),
                    None => self.passthrough(method, &request_headers).await,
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
            .upstream
            .request(&self.client, Method::HEAD)
            .send()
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
            let resp = self
                .upstream
                .request(&self.client, Method::GET)
                .header(RANGE, format!("bytes={b_start}-{b_end}"))
                .send()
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
        let (is_range, range) = match request_headers.get(RANGE) {
            None => {
                if meta.total_size == 0 {
                    return build_empty_ok(&meta);
                }
                (false, (0u64, meta.total_size - 1))
            }
            Some(raw) => {
                let Ok(spec) = raw.to_str() else {
                    return build_range_not_satisfiable(meta.total_size);
                };
                match parse_request_range(spec, meta.total_size) {
                    ParsedRange::Single(start, end) => (true, (start, end)),
                    ParsedRange::MultiRange => {
                        return self.passthrough(method, request_headers).await;
                    }
                    ParsedRange::Unsatisfiable => {
                        return build_range_not_satisfiable(meta.total_size);
                    }
                }
            }
        };

        let (start, end) = range;
        let content_length = end - start + 1;
        if method == Method::HEAD {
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
            return builder
                .body(Body::empty())
                .map_err(|_| StatusCode::BAD_GATEWAY);
        }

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
        let resp = self
            .upstream
            .request(&self.client, Method::GET)
            .header(RANGE, format!("bytes={b_start}-{b_end}"))
            .send()
            .await
            .map_err(|_| FetchError::BadGateway)?;

        match resp.status() {
            StatusCode::OK => return Err(FetchError::RangeUnsupported),
            StatusCode::PARTIAL_CONTENT => {}
            _ => return Err(FetchError::BadGateway),
        }
        if has_non_identity_encoding(resp.headers()) {
            return Err(FetchError::BadGateway);
        }
        let (s, e, total) =
            parse_content_range_partial(resp.headers()).ok_or(FetchError::BadGateway)?;
        if s != b_start || e > b_end || total != total_size {
            return Err(FetchError::BadGateway);
        }
        let first_len = usize::try_from(e - s + 1).map_err(|_| FetchError::BadGateway)?;
        let first = read_exact_bounded(resp, first_len).await?;
        if e == b_end {
            return Ok(first);
        }
        let expected_total =
            usize::try_from(b_end - b_start + 1).map_err(|_| FetchError::BadGateway)?;
        let mut buf = Vec::with_capacity(expected_total);
        buf.extend_from_slice(&first);
        self.fetch_remaining_subchunks(&mut buf, e + 1, b_end, total_size)
            .await?;
        Ok(Bytes::from(buf))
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
            let resp = self
                .upstream
                .request(&self.client, Method::GET)
                .header(RANGE, format!("bytes={cursor}-{b_end}"))
                .send()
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
        let mut upstream = self.upstream.request(&self.client, method.clone());
        if let Some(range) = request_headers.get(RANGE) {
            upstream = upstream.header(RANGE, range);
        }
        let response = upstream.send().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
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
    Single(u64, u64),
    MultiRange,
    Unsatisfiable,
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
        return ParsedRange::Single(start, total_size - 1);
    }
    let Ok(start) = start_str.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if start >= total_size {
        return ParsedRange::Unsatisfiable;
    }
    if end_str.is_empty() {
        return ParsedRange::Single(start, total_size - 1);
    }
    let Ok(end) = end_str.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if start > end {
        return ParsedRange::Unsatisfiable;
    }
    ParsedRange::Single(start, end.min(total_size - 1))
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
