use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;
use suyori_plugin_sdk::axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap, Method, StatusCode, header},
    response::Response,
    routing::get,
};
use tokio::net::TcpListener;
use tokio::sync::{Notify, watch};

use crate::{
    WorkerFfmpegConfig,
    source::{Relay, Upstream},
};

use super::*;

struct MockOriginState {
    payload: Vec<u8>,
    supports_ranges: bool,
    advertise_ranges_on_head: bool,
    delay: Duration,
    requests: AtomicUsize,
    get_requests: AtomicUsize,
    head_requests: AtomicUsize,
    block_gate: Option<Arc<Notify>>,
    gate_started: Option<Arc<Notify>>,
}

async fn start_mock_origin(state: Arc<MockOriginState>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new()
        .route(
            "/media/ep.mkv",
            get(
                |State(st): State<Arc<MockOriginState>>,
                 method: Method,
                 headers: HeaderMap| async move {
                    st.requests.fetch_add(1, Ordering::SeqCst);
                    if method == Method::HEAD {
                        st.head_requests.fetch_add(1, Ordering::SeqCst);
                        let mut b = Response::builder()
                            .status(StatusCode::OK)
                            .header(header::CONTENT_TYPE, "video/x-matroska")
                            .header(header::CONTENT_LENGTH, st.payload.len());
                        if st.supports_ranges || st.advertise_ranges_on_head {
                            b = b.header(header::ACCEPT_RANGES, "bytes");
                        }
                        return b.body(Body::empty()).unwrap();
                    }
                    st.get_requests.fetch_add(1, Ordering::SeqCst);
                    if !st.delay.is_zero() {
                        tokio::time::sleep(st.delay).await;
                    }
                    if let Some(started) = &st.gate_started {
                        started.notify_waiters();
                    }
                    if let Some(gate) = &st.block_gate {
                        gate.notified().await;
                    }
                    let total = st.payload.len() as u64;
                    if st.supports_ranges
                        && let Some(raw) =
                            headers.get(header::RANGE).and_then(|v| v.to_str().ok())
                    {
                        match parse_request_range(raw, total) {
                            ParsedRange::Single(start, end, _) => {
                                let slice = st.payload[start as usize..=end as usize].to_vec();
                                let len = slice.len();
                                return Response::builder()
                                    .status(StatusCode::PARTIAL_CONTENT)
                                    .header(header::CONTENT_TYPE, "video/x-matroska")
                                    .header(header::ACCEPT_RANGES, "bytes")
                                    .header(
                                        header::CONTENT_RANGE,
                                        format!("bytes {start}-{end}/{total}"),
                                    )
                                    .header(header::CONTENT_LENGTH, len)
                                    .body(Body::from(slice))
                                    .unwrap();
                            }
                            ParsedRange::Unsatisfiable => {
                                return Response::builder()
                                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                                    .body(Body::empty())
                                    .unwrap();
                            }
                            ParsedRange::MultiRange => {}
                        }
                    }
                    let mut b = Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "video/x-matroska")
                        .header(header::CONTENT_LENGTH, total);
                    if st.supports_ranges || st.advertise_ranges_on_head {
                        b = b.header(header::ACCEPT_RANGES, "bytes");
                    }
                    b.body(Body::from(st.payload.clone())).unwrap()
                },
            ),
        )
        .with_state(state);
    let handle = tokio::spawn(async move {
        let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

fn deterministic_payload(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| ((i.wrapping_mul(31) ^ (i >> 8).wrapping_mul(17)) & 0xff) as u8)
        .collect()
}

fn test_http_client() -> reqwest::Client {
    let tls = suyori_plugin_sdk::default_tls_client_config().unwrap();
    reqwest::Client::builder()
        .use_preconfigured_tls((*tls).clone())
        .no_proxy()
        .build()
        .unwrap()
}

async fn start_relay_with_config(origin: &str, config: CacheConfig) -> (Relay, Arc<BlockCache>) {
    let cfg = WorkerFfmpegConfig {
        media_relay_origin: origin.to_owned(),
        ..Default::default()
    };
    let desc = MediaStreamDescriptor {
        stream_url: format!("{origin}/media/ep.mkv"),
        ..Default::default()
    };
    let upstream = Upstream::validate(&desc, &cfg).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let cache = BlockCache::with_config(Upstream::client().unwrap(), upstream, config, shutdown_rx);
    let router = Router::new()
        .route(
            "/input",
            get(
                |State(cache): State<Arc<BlockCache>>, method: Method, req: HeaderMap| async move {
                    cache.handle_request(method, req).await
                },
            ),
        )
        .with_state(Arc::clone(&cache));
    let relay = Relay::bind_with_cache(router, Some((Arc::clone(&cache), shutdown_tx)))
        .await
        .unwrap();
    (relay, cache)
}

#[tokio::test]
async fn repeated_head_and_tail_reads_hit_upstream_only_once_per_block() {
    // 10 blocks of 4 KiB = 40 KiB; simulates Probe -> extract_keyframes -> start_initial -> seeks.
    let block_size = 4096u64;
    let payload = deterministic_payload((block_size * 10) as usize);
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, _cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 8) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    // 1. Probe reads head block 0 and tail block 9.
    let r1 = client
        .get(&url)
        .header(header::RANGE, "bytes=0-1023")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        r1.headers().get(header::CONTENT_RANGE).unwrap(),
        &format!("bytes 0-1023/{}", payload.len())
    );
    assert_eq!(r1.bytes().await.unwrap().as_ref(), &payload[..1024]);

    let tail_start = payload.len() - 512;
    let tail_end = payload.len() - 1;
    let r2 = client
        .get(&url)
        .header(header::RANGE, format!("bytes={tail_start}-{tail_end}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(r2.bytes().await.unwrap().as_ref(), &payload[tail_start..]);
    assert_eq!(origin_state.requests.load(Ordering::SeqCst), 2);

    // 2. Repeated reads across extract_keyframes, start_initial, subtitle_pass1, and seeks
    //    must hit the warm block cache with ZERO additional upstream requests!
    for (s, e) in [
        (0, 63),
        (100, 2047),
        (2048, 4095),
        (tail_start, tail_end),
        (payload.len() - 128, tail_end),
    ] {
        let resp = client
            .get(&url)
            .header(header::RANGE, format!("bytes={s}-{e}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).unwrap(),
            "video/x-matroska"
        );
        assert_eq!(resp.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");
        assert_eq!(resp.bytes().await.unwrap().as_ref(), &payload[s..=e]);
    }
    // Suffix range and HEAD must also be answered entirely from cache.
    let suffix = client
        .get(&url)
        .header(header::RANGE, "bytes=-256")
        .send()
        .await
        .unwrap();
    assert_eq!(suffix.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        suffix.headers().get(header::CONTENT_RANGE).unwrap(),
        &format!(
            "bytes {}-{}/{}",
            payload.len() - 256,
            payload.len() - 1,
            payload.len()
        )
    );
    assert_eq!(
        suffix.bytes().await.unwrap().as_ref(),
        &payload[payload.len() - 256..]
    );

    let head = client.head(&url).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(
        head.headers().get(header::CONTENT_LENGTH).unwrap(),
        &payload.len().to_string()
    );
    assert_eq!(head.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");

    let oob = client
        .get(&url)
        .header(header::RANGE, format!("bytes={}-", payload.len()))
        .send()
        .await
        .unwrap();
    assert_eq!(oob.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        oob.headers().get(header::CONTENT_RANGE).unwrap(),
        &format!("bytes */{}", payload.len())
    );

    assert_eq!(
        origin_state.requests.load(Ordering::SeqCst),
        2,
        "expected exactly 2 upstream fetches (block 0 + tail block 9)"
    );

    drop(relay);
    origin_task.abort();
}

#[tokio::test]
async fn concurrent_requests_for_same_block_coalesce_via_singleflight() {
    let block_size = 4096u64;
    let payload = deterministic_payload((block_size * 6) as usize);
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::from_millis(80),
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, _cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 8) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    // Warm metadata via HEAD so concurrent GETs hit the block-level singleflight path directly.
    let head = client.head(&url).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(origin_state.head_requests.load(Ordering::SeqCst), 1);
    assert_eq!(origin_state.get_requests.load(Ordering::SeqCst), 0);

    // Launch 8 concurrent readers requesting overlapping ranges inside block 3.
    let block3_start = (block_size * 3) as usize;
    let mut handles = Vec::new();
    for i in 0..8usize {
        let c = client.clone();
        let u = url.clone();
        let s = block3_start + i * 256;
        let e = s + 511;
        handles.push(tokio::spawn(async move {
            let resp = c
                .get(&u)
                .header(header::RANGE, format!("bytes={s}-{e}"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            (s, e, resp.bytes().await.unwrap())
        }));
    }
    for handle in handles {
        let (s, e, body) = handle.await.unwrap();
        assert_eq!(body.as_ref(), &payload[s..=e]);
    }
    assert_eq!(
        origin_state.get_requests.load(Ordering::SeqCst),
        1,
        "expected exactly 1 upstream GET across 8 concurrent readers of block 3"
    );

    // Also test cold-start concurrency (before metadata discovery) on a fresh relay!
    let cold_origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::from_millis(60),
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (cold_origin, cold_task) = start_mock_origin(Arc::clone(&cold_origin_state)).await;
    let (cold_relay, _) = start_relay_with_config(
        &cold_origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 8) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let cold_url = format!("http://127.0.0.1:{}/input", cold_relay.port);
    let mut cold_handles = Vec::new();
    for i in 0..6usize {
        let c = client.clone();
        let u = cold_url.clone();
        let s = i * 128;
        let e = s + 255;
        cold_handles.push(tokio::spawn(async move {
            let resp = c
                .get(&u)
                .header(header::RANGE, format!("bytes={s}-{e}"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            (s, e, resp.bytes().await.unwrap())
        }));
    }
    for h in cold_handles {
        let (s, e, body) = h.await.unwrap();
        assert_eq!(body.as_ref(), &payload[s..=e]);
    }
    assert_eq!(
        cold_origin_state.requests.load(Ordering::SeqCst),
        1,
        "expected exactly 1 upstream request on cold-start concurrent readers"
    );

    drop(cold_relay);
    cold_task.abort();
    drop(relay);
    origin_task.abort();
}

#[tokio::test]
async fn open_ended_range_streams_cached_prefix_then_single_upstream_stream_with_head_tee() {
    let block_size = 4096u64;
    // Non-block-aligned length: 5 full blocks + 1234 trailing bytes = 21714 bytes.
    let total_len = (block_size * 5 + 1234) as usize;
    let payload = deterministic_payload(total_len);
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 16) as usize,
            head_pin_blocks: 3,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 2,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    // Pre-warm block 1 only (small bounded read).
    let warm1 = client
        .get(&url)
        .header(header::RANGE, "bytes=4096-4111")
        .send()
        .await
        .unwrap();
    assert_eq!(warm1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(warm1.bytes().await.unwrap().as_ref(), &payload[4096..4112]);
    assert_eq!(origin_state.requests.load(Ordering::SeqCst), 1);

    // Open-ended read starting mid-block 1 through EOF:
    // - Serves block 1 from cached prefix, then opens ONE single continuous
    //   upstream stream for bytes=8192-21713 (NOT 4 separate block fetches!).
    // - Passively tees aligned head block 2 into cache as bytes flow past!
    let start = 5000usize;
    let resp = client
        .get(&url)
        .header(header::RANGE, format!("bytes={start}-"))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");
    assert_eq!(
        resp.headers().get(header::CONTENT_RANGE).unwrap(),
        &format!("bytes {start}-{}/{}", total_len - 1, total_len)
    );
    assert_eq!(
        resp.headers().get(header::CONTENT_LENGTH).unwrap(),
        &(total_len - start).to_string()
    );
    let streamed = resp.bytes().await.unwrap();
    assert_eq!(streamed.as_ref(), &payload[start..]);
    assert_eq!(
        origin_state.requests.load(Ordering::SeqCst),
        2,
        "expected 1 warm block fetch + 1 continuous upstream stream"
    );
    assert!(
        cache.cached_block_indices().contains(&2),
        "head block 2 should have been passively teed into cache: {:?}",
        cache.cached_block_indices()
    );

    // Full GET without Range header (block 0 is uncached -> 1 continuous stream
    // that also passively tees block 0 into head cache).
    let full = client.get(&url).send().await.unwrap();
    assert_eq!(full.status(), StatusCode::OK);
    assert_eq!(
        full.headers().get(header::CONTENT_LENGTH).unwrap(),
        &total_len.to_string()
    );
    assert_eq!(full.bytes().await.unwrap().as_ref(), &payload[..]);
    assert_eq!(origin_state.requests.load(Ordering::SeqCst), 3);
    assert!(
        cache.cached_block_indices().contains(&0),
        "head block 0 should have been passively teed into cache"
    );

    // Subsequent bounded read across head blocks 0..2 must hit memory with 0 upstream requests!
    let head_check = client
        .get(&url)
        .header(header::RANGE, "bytes=0-8000")
        .send()
        .await
        .unwrap();
    assert_eq!(head_check.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(head_check.bytes().await.unwrap().as_ref(), &payload[..8001]);
    assert_eq!(origin_state.requests.load(Ordering::SeqCst), 3);

    drop(relay);
    origin_task.abort();
}

#[tokio::test]
async fn non_range_200_upstream_falls_back_transparently_to_passthrough() {
    let payload = deterministic_payload(10_000);
    // Case 1: plain 200 OK upstream without range support.
    let state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: false,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&state)).await;
    let (relay, _cache) = start_relay_with_config(&origin, CacheConfig::default()).await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    let r1 = client
        .get(&url)
        .header(header::RANGE, "bytes=0-100")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::OK);
    assert_eq!(r1.bytes().await.unwrap().as_ref(), &payload[..]);
    assert_eq!(state.requests.load(Ordering::SeqCst), 1);

    let r2 = client.get(&url).send().await.unwrap();
    assert_eq!(r2.status(), StatusCode::OK);
    assert_eq!(r2.bytes().await.unwrap().as_ref(), &payload[..]);
    assert_eq!(state.requests.load(Ordering::SeqCst), 2);
    drop(relay);
    origin_task.abort();

    // Case 2: upstream advertises Accept-Ranges: bytes on HEAD, then ignores Range on GET.
    let lying_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: false,
        advertise_ranges_on_head: true,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (lying_origin, lying_task) = start_mock_origin(Arc::clone(&lying_state)).await;
    let (lying_relay, _) = start_relay_with_config(&lying_origin, CacheConfig::default()).await;
    let lying_url = format!("http://127.0.0.1:{}/input", lying_relay.port);

    let h = client.head(&lying_url).send().await.unwrap();
    assert_eq!(h.status(), StatusCode::OK);
    let g = client
        .get(&lying_url)
        .header(header::RANGE, "bytes=0-127")
        .send()
        .await
        .unwrap();
    assert_eq!(g.status(), StatusCode::OK);
    assert_eq!(g.bytes().await.unwrap().as_ref(), &payload[..]);
    drop(lying_relay);
    lying_task.abort();
}

#[tokio::test]
async fn eviction_preserves_pinned_head_and_tail_blocks_before_middle_blocks() {
    let block_size = 4096u64;
    // 12 blocks total: head pinned = [0, 1], tail pinned = [10, 11], middle = [2..=9].
    // Budget = 6 blocks (24 KiB): fits 4 pinned + 2 middle blocks.
    let total_blocks = 12u64;
    let payload = deterministic_payload((block_size * total_blocks) as usize);
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 6) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 2,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    let read_block = |idx: u64| {
        let c = client.clone();
        let u = url.clone();
        async move {
            let s = idx * block_size;
            let e = s + 63;
            let resp = c
                .get(&u)
                .header(header::RANGE, format!("bytes={s}-{e}"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
            let _ = resp.bytes().await.unwrap();
        }
    };

    // Populate pinned head (0, 1) and tail (10, 11).
    for idx in [0, 10, 1, 11] {
        read_block(idx).await;
    }
    // Wait briefly in case block 1 triggered prefetch of block 2 (non-sequential order above avoids it).
    // Now read non-sequential middle blocks 3, 5, 7, 9 -> exceeds 6-block budget!
    for idx in [3, 5, 7, 9] {
        read_block(idx).await;
    }

    assert!(cache.cached_bytes() <= (block_size * 6) as usize);
    let cached = cache.cached_block_indices();
    assert_eq!(cached.len(), 6, "cached blocks: {cached:?}");
    // All 4 pinned blocks [0, 1, 10, 11] MUST remain cached; only oldest middle blocks (3, 5) evicted!
    for pinned in [0, 1, 10, 11] {
        assert!(
            cached.contains(&pinned),
            "pinned block {pinned} was evicted! cached={cached:?}"
        );
    }
    assert!(cached.contains(&7) && cached.contains(&9), "{cached:?}");
    assert!(!cached.contains(&3) && !cached.contains(&5), "{cached:?}");

    // Re-reading head 0 and tail 11 must hit cache with 0 upstream requests!
    let before = origin_state.requests.load(Ordering::SeqCst);
    read_block(0).await;
    read_block(11).await;
    assert_eq!(origin_state.requests.load(Ordering::SeqCst), before);

    drop(relay);
    origin_task.abort();
}

#[tokio::test]
async fn eviction_handles_budget_smaller_than_pinned_set_cleanly() {
    let config = CacheConfig {
        block_size: 1024,
        max_cache_bytes: 2048,
        head_pin_blocks: 4,
        tail_pin_blocks: 2,
        max_block_cached_range_bytes: 4096,
    };
    let mut state = CacheInner::new();
    for idx in [0u64, 1, 2, 9] {
        insert_block(
            &mut state,
            idx,
            Bytes::from(vec![idx as u8; 1024]),
            10,
            &config,
        );
        assert!(state.current_bytes <= config.max_cache_bytes);
    }
    assert_eq!(state.blocks.len(), 2);
    assert!(state.blocks.contains_key(&2) && state.blocks.contains_key(&9));
}

#[tokio::test]
async fn sequential_read_ahead_prefetches_next_block_and_cancels_on_relay_drop() {
    let block_size = 4096u64;
    let payload = deterministic_payload((block_size * 6) as usize);
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 16) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    // Reading block 0 then block 1 triggers sequential 1-block prefetch of block 2!
    let _ = client
        .get(&url)
        .header(header::RANGE, "bytes=0-127")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(!cache.cached_block_indices().contains(&1));

    let _ = client
        .get(&url)
        .header(header::RANGE, "bytes=4096-4223")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();

    // Poll briefly until background prefetch of block 2 lands in cache.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !cache.cached_block_indices().contains(&2) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        cache.cached_block_indices().contains(&2),
        "expected block 2 to be prefetched: {:?}",
        cache.cached_block_indices()
    );
    // Prefetch must NOT cascade past 1 block ahead.
    assert!(!cache.cached_block_indices().contains(&3));

    drop(relay);
    origin_task.abort();

    // Verify a blocked background prefetch is cancelled promptly when Relay drops.
    let gate_started = Arc::new(Notify::new());
    let block_gate = Arc::new(Notify::new());
    let slow_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: Some(Arc::clone(&block_gate)),
        gate_started: Some(Arc::clone(&gate_started)),
    });
    let (slow_origin, slow_task) = start_mock_origin(Arc::clone(&slow_state)).await;
    let (slow_relay, slow_cache) = start_relay_with_config(
        &slow_origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 16) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let slow_url = format!("http://127.0.0.1:{}/input", slow_relay.port);
    // Warm metadata via HEAD (not gated), then read block 0 & block 1 by releasing gate,
    // and let prefetch of block 2 hang on the gate before dropping Relay.
    let _ = client.head(&slow_url).send().await.unwrap();
    let c0 = client.clone();
    let u0 = slow_url.clone();
    let req0 = tokio::spawn(async move {
        c0.get(&u0)
            .header(header::RANGE, "bytes=0-15")
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    });
    gate_started.notified().await;
    block_gate.notify_waiters();
    assert_eq!(req0.await.unwrap().as_ref(), &payload[..16]);

    let c1 = client.clone();
    let u1 = slow_url.clone();
    let req1 = tokio::spawn(async move {
        c1.get(&u1)
            .header(header::RANGE, "bytes=4096-4111")
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
    });
    gate_started.notified().await;
    block_gate.notify_waiters();
    assert_eq!(req1.await.unwrap().as_ref(), &payload[4096..4112]);

    // Give prefetch for block 2 a moment to enter the origin gate, then drop Relay.
    tokio::time::sleep(Duration::from_millis(30)).await;
    drop(slow_relay);
    tokio::time::sleep(Duration::from_millis(30)).await;
    // Dropping Relay cancels the background prefetch and clears its singleflight slot.
    assert!(
        lock_unpoisoned(&slow_cache.inner).inflight.is_empty(),
        "in-flight singleflight slot leaked after Relay drop"
    );
    slow_task.abort();
}

#[tokio::test]
async fn singleflight_follower_recovers_when_leader_is_cancelled() {
    let block_size = 4096u64;
    let payload = deterministic_payload((block_size * 4) as usize);
    let gate_started = Arc::new(Notify::new());
    let block_gate = Arc::new(Notify::new());
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: Some(Arc::clone(&block_gate)),
        gate_started: Some(Arc::clone(&gate_started)),
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size,
            max_cache_bytes: (block_size * 8) as usize,
            head_pin_blocks: 2,
            tail_pin_blocks: 1,
            max_block_cached_range_bytes: block_size * 4,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);
    let _ = client.head(&url).send().await.unwrap();

    // Leader starts fetching block 2 directly and blocks at origin gate.
    let total = payload.len() as u64;
    let c_leader = Arc::clone(&cache);
    let leader = tokio::spawn(async move { c_leader.get_block(2, total).await });
    gate_started.notified().await;

    // Follower joins the same in-flight block 2.
    let c_follower = Arc::clone(&cache);
    let follower = tokio::spawn(async move { c_follower.get_block(2, total).await });
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Cancel leader -> InflightGuard wakes follower -> follower becomes leader -> succeeds!
    leader.abort();
    let _ = leader.await;
    gate_started.notified().await;
    block_gate.notify_waiters();

    let got = follower.await.unwrap().unwrap();
    assert_eq!(got.as_ref(), &payload[8192..12288]);
    assert!(lock_unpoisoned(&cache.inner).inflight.is_empty());

    drop(relay);
    origin_task.abort();
}

#[test]
fn range_parser_handles_single_open_suffix_and_invalid_ranges() {
    assert!(matches!(
        parse_request_range("bytes=0-99", 1000),
        ParsedRange::Single(0, 99, false)
    ));
    assert!(matches!(
        parse_request_range("bytes=500-9999", 1000),
        ParsedRange::Single(500, 999, false)
    ));
    assert!(matches!(
        parse_request_range("bytes=250-", 1000),
        ParsedRange::Single(250, 999, true)
    ));
    assert!(matches!(
        parse_request_range("bytes=-100", 1000),
        ParsedRange::Single(900, 999, false)
    ));
    assert!(matches!(
        parse_request_range("bytes=-5000", 1000),
        ParsedRange::Single(0, 999, false)
    ));
    assert!(matches!(
        parse_request_range("bytes=0-10, 20-30", 1000),
        ParsedRange::MultiRange
    ));
    for bad in [
        "bytes=-0",
        "bytes=1000-",
        "bytes=1000-1000",
        "bytes=500-100",
        "items=0-10",
        "bytes=abc-def",
        "bytes=",
    ] {
        assert!(
            matches!(parse_request_range(bad, 1000), ParsedRange::Unsatisfiable),
            "expected Unsatisfiable for {bad:?}"
        );
    }
    assert!(matches!(
        parse_request_range("bytes=0-0", 0),
        ParsedRange::Unsatisfiable
    ));
}

#[tokio::test]
async fn large_open_ended_read_over_2mib_uses_one_upstream_stream_and_warms_head_cache() {
    // 10 MiB payload with default 512 KiB block size (> 2 MiB threshold, 20 blocks total).
    // Pin first 16 blocks (8 MiB, exceeding Linux's loopback TCP send buffer) so
    // an open-ended seek restart reading only the leading header closes before
    // exhausting the cached prefix.
    let total_len = 10 * 1024 * 1024usize;
    let payload = deterministic_payload(total_len);
    let origin_state = Arc::new(MockOriginState {
        payload: payload.clone(),
        supports_ranges: true,
        advertise_ranges_on_head: false,
        delay: Duration::ZERO,
        requests: AtomicUsize::new(0),
        get_requests: AtomicUsize::new(0),
        head_requests: AtomicUsize::new(0),
        block_gate: None,
        gate_started: None,
    });
    let (origin, origin_task) = start_mock_origin(Arc::clone(&origin_state)).await;
    let (relay, cache) = start_relay_with_config(
        &origin,
        CacheConfig {
            block_size: BLOCK_SIZE,
            max_cache_bytes: MAX_CACHE_BYTES,
            head_pin_blocks: 16,
            tail_pin_blocks: TAIL_PIN_BLOCKS,
            max_block_cached_range_bytes: MAX_BLOCK_CACHED_RANGE_BYTES,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    // Cold open-ended `Range: bytes=0-` across 10 MiB MUST make exactly ONE upstream HTTP request!
    let r1 = client
        .get(&url)
        .header(header::RANGE, "bytes=0-")
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        r1.headers().get(header::CONTENT_RANGE).unwrap(),
        &format!("bytes 0-{}/{total_len}", total_len - 1)
    );
    let body = r1.bytes().await.unwrap();
    assert_eq!(body.len(), total_len);
    assert_eq!(body.as_ref(), &payload[..]);
    assert_eq!(
        origin_state.requests.load(Ordering::SeqCst),
        1,
        "expected exactly 1 continuous upstream request for 10 MiB open-ended read"
    );

    // Passive head-cache tee warmed blocks 0..16 (8 MiB) and did NOT cache blocks 16..20.
    assert_eq!(cache.cached_block_indices(), (0..16).collect::<Vec<u64>>());

    // Subsequent bounded header read AND open-ended reader that stops inside the
    // cached 8 MiB head prefix (simulating seek restart reading MKV headers/fonts)
    // MUST hit memory with ZERO additional upstream requests!
    let header_read = client
        .get(&url)
        .header(header::RANGE, "bytes=0-1048575")
        .send()
        .await
        .unwrap();
    assert_eq!(header_read.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        header_read.bytes().await.unwrap().as_ref(),
        &payload[..1_048_576]
    );
    assert_eq!(origin_state.requests.load(Ordering::SeqCst), 1);

    // Seek restart opening `Range: bytes=0-` and reading only the first chunk before closing.
    let mut seek_head = client
        .get(&url)
        .header(header::RANGE, "bytes=0-")
        .send()
        .await
        .unwrap();
    assert_eq!(seek_head.status(), StatusCode::PARTIAL_CONTENT);
    let first_chunk = seek_head.chunk().await.unwrap().unwrap();
    assert!(!first_chunk.is_empty());
    drop(seek_head);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        origin_state.requests.load(Ordering::SeqCst),
        1,
        "head-only open-ended reader must not open an upstream stream while within cached prefix"
    );

    // Default production config pins 32 head blocks (16 MiB).
    assert_eq!(CacheConfig::default().head_pin_blocks, 32);

    drop(relay);
    origin_task.abort();
}

#[tokio::test]
async fn transient_upstream_429_502_503_retries_recover_for_both_block_and_stream_reads() {
    use std::collections::VecDeque as StdVecDeque;
    use std::sync::Mutex as SyncMutex;

    struct FlakyState {
        payload: Vec<u8>,
        failures: SyncMutex<StdVecDeque<(StatusCode, Option<&'static str>)>>,
        attempts: AtomicUsize,
    }

    let payload = deterministic_payload(3 * 1024 * 1024);
    let flaky = Arc::new(FlakyState {
        payload: payload.clone(),
        failures: SyncMutex::new(StdVecDeque::from([
            // First two attempts of cold open-ended stream fail with 429 + Retry-After and 502.
            (StatusCode::TOO_MANY_REQUESTS, Some("0")),
            (StatusCode::BAD_GATEWAY, None),
        ])),
        attempts: AtomicUsize::new(0),
    });

    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let st_ref = Arc::clone(&flaky);
    let router = Router::new().route(
        "/media/ep.mkv",
        get(move |headers: HeaderMap| {
            let st = Arc::clone(&st_ref);
            async move {
                st.attempts.fetch_add(1, Ordering::SeqCst);
                if let Some((status, retry_after)) = st.failures.lock().unwrap().pop_front() {
                    let mut b = Response::builder().status(status);
                    if let Some(ra) = retry_after {
                        b = b.header(header::RETRY_AFTER, ra);
                    }
                    return b.body(Body::empty()).unwrap();
                }
                let total = st.payload.len() as u64;
                let raw = headers
                    .get(header::RANGE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap();
                match parse_request_range(raw, total) {
                    ParsedRange::Single(start, end, _) => {
                        let slice = st.payload[start as usize..=end as usize].to_vec();
                        let len = slice.len();
                        Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{total}"),
                            )
                            .header(header::CONTENT_LENGTH, len)
                            .body(Body::from(slice))
                            .unwrap()
                    }
                    _ => Response::builder()
                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                        .body(Body::empty())
                        .unwrap(),
                }
            }
        }),
    );
    let server = tokio::spawn(async move {
        let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
    });

    let (relay, _cache) = start_relay_with_config(
        &format!("http://{addr}"),
        CacheConfig {
            block_size: BLOCK_SIZE,
            max_cache_bytes: MAX_CACHE_BYTES,
            head_pin_blocks: 2,
            tail_pin_blocks: 2,
            max_block_cached_range_bytes: MAX_BLOCK_CACHED_RANGE_BYTES,
        },
    )
    .await;
    let client = test_http_client();
    let url = format!("http://127.0.0.1:{}/input", relay.port);

    // 1. Streaming open recovers after 429 + 502 on attempt #3!
    let stream_resp = client
        .get(&url)
        .header(header::RANGE, "bytes=0-")
        .send()
        .await
        .unwrap();
    assert_eq!(stream_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(stream_resp.bytes().await.unwrap().as_ref(), &payload[..]);
    assert_eq!(flaky.attempts.load(Ordering::SeqCst), 3);

    // 2. Bounded small block fetch on uncached tail recovers after 503 + 504 on attempt #3!
    {
        let mut q = flaky.failures.lock().unwrap();
        q.push_back((StatusCode::SERVICE_UNAVAILABLE, None));
        q.push_back((StatusCode::GATEWAY_TIMEOUT, None));
    }
    let tail_start = payload.len() - 1024;
    let tail_end = payload.len() - 1;
    let block_resp = client
        .get(&url)
        .header(header::RANGE, format!("bytes={tail_start}-{tail_end}"))
        .send()
        .await
        .unwrap();
    assert_eq!(block_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        block_resp.bytes().await.unwrap().as_ref(),
        &payload[tail_start..]
    );
    assert_eq!(flaky.attempts.load(Ordering::SeqCst), 6);

    // Retry-After clamping bounds check.
    let mut h_low = HeaderMap::new();
    h_low.insert(header::RETRY_AFTER, HeaderValue::from_static("0"));
    assert_eq!(
        parse_retry_after_delay(&h_low, Duration::from_millis(500)),
        Duration::from_millis(250)
    );
    let mut h_mid = HeaderMap::new();
    h_mid.insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    assert_eq!(
        parse_retry_after_delay(&h_mid, Duration::from_millis(250)),
        Duration::from_millis(1000)
    );
    let mut h_high = HeaderMap::new();
    h_high.insert(header::RETRY_AFTER, HeaderValue::from_static("60"));
    assert_eq!(
        parse_retry_after_delay(&h_high, Duration::from_millis(250)),
        Duration::from_millis(2000)
    );

    drop(relay);
    server.abort();
}

#[tokio::test]
async fn transient_retry_backoff_aborts_promptly_on_relay_shutdown() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new().route(
        "/media/ep.mkv",
        get(|| async {
            Response::builder()
                .status(StatusCode::TOO_MANY_REQUESTS)
                .header(header::RETRY_AFTER, "2")
                .body(Body::empty())
                .unwrap()
        }),
    );
    let server = tokio::spawn(async move {
        let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
    });

    let cfg = WorkerFfmpegConfig {
        media_relay_origin: format!("http://{addr}"),
        ..Default::default()
    };
    let desc = MediaStreamDescriptor {
        stream_url: format!("http://{addr}/media/ep.mkv"),
        ..Default::default()
    };
    let upstream = Upstream::validate(&desc, &cfg).unwrap();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let cache = BlockCache::with_config(
        Upstream::client().unwrap(),
        upstream,
        CacheConfig::default(),
        shutdown_rx,
    );

    let started = tokio::time::Instant::now();
    let c = Arc::clone(&cache);
    let req = tokio::spawn(async move { c.handle_request(Method::GET, HeaderMap::new()).await });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = shutdown_tx.send(true);

    let res = req.await.unwrap();
    assert_eq!(res.unwrap_err(), StatusCode::BAD_GATEWAY);
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "retry backoff hung past shutdown signal: {:?}",
        started.elapsed()
    );
    server.abort();
}
