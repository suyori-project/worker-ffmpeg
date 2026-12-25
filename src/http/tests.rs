use futures_util::StreamExt;
use suyori_plugin_sdk::axum::body::Body;
use tokio::io::AsyncWriteExt;

use super::progressive::{
    MAX_PROGRESSIVE_CHUNK, serve_progressive, serve_progressive_open_range_within,
    serve_progressive_range_within,
};
use super::*;

fn empty_request() -> Request {
    Request::builder().body(Body::empty()).unwrap()
}

fn range_request(range: &str) -> Request {
    Request::builder()
        .header(RANGE, range)
        .body(Body::empty())
        .unwrap()
}

#[test]
fn progressive_wait_limit_stays_below_relay_and_grant_timeouts() {
    assert_eq!(PROGRESSIVE_WAIT_LIMIT, Duration::from_secs(8));
    assert!(PROGRESSIVE_WAIT_LIMIT < Duration::from_secs(15));
    assert!(PROGRESSIVE_WAIT_LIMIT < Duration::from_secs(30));
    assert_eq!(RETRY_AFTER_SECS, "1");
}

#[tokio::test]
async fn retry_later_sets_503_retry_after_1_no_store_and_empty_body() {
    let resp = retry_later();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(resp.headers().get(RETRY_AFTER).unwrap(), "1");
    assert_eq!(resp.headers().get(CACHE_CONTROL).unwrap(), "no-store");
    let bytes = suyori_plugin_sdk::axum::body::to_bytes(resp.into_body(), 64)
        .await
        .unwrap();
    assert!(bytes.is_empty());
}

#[tokio::test]
async fn progressive_range_returns_retryable_503_then_206_then_static_range() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream.mp4");
    tokio::fs::write(&path, b"01234").await.unwrap();
    let (tx, rx) = watch::channel(OutputState::Writing);
    let expires = Instant::now() + Duration::from_secs(10);

    // Requested bytes not yet flushed -> retryable 503 with Retry-After: 1.
    let waiting = serve_progressive_range_within(
        path.clone(),
        "video/mp4",
        expires,
        rx.clone(),
        empty_request(),
        4,
        9,
        Duration::from_millis(40),
    )
    .await
    .unwrap();
    assert_eq!(waiting.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(waiting.headers().get(RETRY_AFTER).unwrap(), "1");
    assert_eq!(waiting.headers().get(CACHE_CONTROL).unwrap(), "no-store");

    // Bytes arrive while still writing -> 206 with open total (`/*`).
    tokio::fs::write(&path, b"0123456789abcdef").await.unwrap();
    let live = serve_progressive_range_within(
        path.clone(),
        "video/mp4",
        expires,
        rx.clone(),
        empty_request(),
        4,
        9,
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(live.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(live.headers().get(CONTENT_RANGE).unwrap(), "bytes 4-9/*");
    let body = suyori_plugin_sdk::axum::body::to_bytes(live.into_body(), 64)
        .await
        .unwrap();
    assert_eq!(&body[..], b"456789");

    // Session completes -> exact static 206 with known total length.
    tx.send(OutputState::Complete).unwrap();
    let done = serve_progressive_range_within(
        path,
        "video/mp4",
        expires,
        rx,
        range_request("bytes=4-9"),
        4,
        9,
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(done.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(done.headers().get(CONTENT_RANGE).unwrap(), "bytes 4-9/16");
}

#[tokio::test]
async fn open_range_streams_immediately_when_bytes_exist_and_waits_when_past_frontier() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream.mp4");
    tokio::fs::write(&path, b"0123456789abcdef").await.unwrap();
    let (tx, rx) = watch::channel(OutputState::Writing);
    let expires = Instant::now() + Duration::from_secs(10);

    // start > 0 within written frontier returns 206 immediately while still Writing.
    let started = Instant::now();
    let live = serve_progressive(
        path.clone(),
        "video/mp4",
        expires,
        rx.clone(),
        range_request("bytes=6-"),
    )
    .await
    .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1));
    assert_eq!(live.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(live.headers().get(ACCEPT_RANGES).unwrap(), "bytes");
    assert_eq!(live.headers().get(CONTENT_RANGE).unwrap(), "bytes 6-15/*");
    assert_eq!(live.headers().get(CONTENT_LENGTH).unwrap(), "10");
    assert_eq!(live.headers().get(CONTENT_TYPE).unwrap(), "video/mp4");
    let body = suyori_plugin_sdk::axum::body::to_bytes(live.into_body(), 64)
        .await
        .unwrap();
    assert_eq!(&body[..], b"6789abcdef");

    // start >= file_len waits briefly until bytes are appended, then serves 206.
    let writer_path = path.clone();
    let writer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let mut f = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&writer_path)
            .await
            .unwrap();
        f.write_all(b"ghijkl").await.unwrap();
        f.flush().await.unwrap();
    });
    let waited = serve_progressive_open_range_within(
        path.clone(),
        "video/mp4",
        expires,
        rx.clone(),
        range_request("bytes=16-"),
        16,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    writer.await.unwrap();
    assert_eq!(waited.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        waited.headers().get(CONTENT_RANGE).unwrap(),
        "bytes 16-21/*"
    );
    assert_eq!(waited.headers().get(CONTENT_LENGTH).unwrap(), "6");
    let body = suyori_plugin_sdk::axum::body::to_bytes(waited.into_body(), 64)
        .await
        .unwrap();
    assert_eq!(&body[..], b"ghijkl");

    // Genuine seek beyond written frontier returns 503 Retry-After: 1 after wait_limit.
    let far = serve_progressive_open_range_within(
        path.clone(),
        "video/mp4",
        expires,
        rx.clone(),
        range_request("bytes=1000-"),
        1000,
        Duration::from_millis(40),
    )
    .await
    .unwrap();
    assert_eq!(far.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(far.headers().get(RETRY_AFTER).unwrap(), "1");
    assert_eq!(far.headers().get(CACHE_CONTROL).unwrap(), "no-store");

    // Once complete, valid open range delegates to ServeFile with exact total length...
    tx.send(OutputState::Complete).unwrap();
    let done = serve_progressive_open_range_within(
        path.clone(),
        "video/mp4",
        expires,
        rx.clone(),
        range_request("bytes=16-"),
        16,
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(done.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(done.headers().get(CONTENT_RANGE).unwrap(), "bytes 16-21/22");

    // ...and out-of-bounds open range returns 416 Range Not Satisfiable.
    let oob = serve_progressive_open_range_within(
        path,
        "video/mp4",
        expires,
        rx,
        range_request("bytes=22-"),
        22,
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    assert_eq!(oob.status(), StatusCode::RANGE_NOT_SATISFIABLE);
}

#[tokio::test]
async fn open_range_caps_single_progressive_chunk_at_max_progressive_chunk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("big.mp4");
    let total = (MAX_PROGRESSIVE_CHUNK as usize) + 8192;
    tokio::fs::write(&path, vec![0xab; total]).await.unwrap();
    let (_tx, rx) = watch::channel(OutputState::Writing);
    let expires = Instant::now() + Duration::from_secs(10);

    let start = 1024u64;
    let resp = serve_progressive_open_range_within(
        path,
        "video/mp4",
        expires,
        rx,
        range_request("bytes=1024-"),
        start,
        Duration::from_millis(100),
    )
    .await
    .unwrap();
    let expected_end = start + MAX_PROGRESSIVE_CHUNK - 1;
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers().get(CONTENT_RANGE).unwrap(),
        &format!("bytes {start}-{expected_end}/*")
    );
    assert_eq!(
        resp.headers().get(CONTENT_LENGTH).unwrap(),
        &MAX_PROGRESSIVE_CHUNK.to_string()
    );
    let body = suyori_plugin_sdk::axum::body::to_bytes(
        resp.into_body(),
        (MAX_PROGRESSIVE_CHUNK as usize) + 16,
    )
    .await
    .unwrap();
    assert_eq!(body.len(), MAX_PROGRESSIVE_CHUNK as usize);
}

#[tokio::test]
async fn range_bytes_zero_open_streams_progressively_without_waiting_for_completion() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream.mp4");
    tokio::fs::write(&path, b"hello ").await.unwrap();
    let (tx, rx) = watch::channel(OutputState::Writing);
    let expires = Instant::now() + Duration::from_secs(10);

    let resp = serve_progressive(
        path.clone(),
        "video/mp4",
        expires,
        rx,
        range_request("bytes=0-"),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get(ACCEPT_RANGES).unwrap(), "bytes");
    assert_eq!(resp.headers().get(CONTENT_TYPE).unwrap(), "video/mp4");

    let mut data_stream = resp.into_body().into_data_stream();
    // First chunk must arrive immediately while still Writing.
    let first = tokio::time::timeout(Duration::from_millis(200), data_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(&first[..], b"hello ");

    // Append more bytes and finish; stream yields tail and closes cleanly.
    let mut f = tokio::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .await
        .unwrap();
    f.write_all(b"world").await.unwrap();
    f.flush().await.unwrap();
    tx.send(OutputState::Complete).unwrap();

    let mut rest = Vec::new();
    while let Some(chunk) = data_stream.next().await {
        rest.extend_from_slice(&chunk.unwrap());
    }
    assert_eq!(&rest[..], b"world");
}

#[tokio::test]
async fn progressive_ranges_return_404_when_failed_stopped_or_expired() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream.mp4");
    tokio::fs::write(&path, b"01").await.unwrap();
    let (tx, rx) = watch::channel(OutputState::Writing);

    // Expired session returns 404 instead of 503 retry loop (both closed and open).
    assert_eq!(
        serve_progressive_range_within(
            path.clone(),
            "video/mp4",
            Instant::now() + Duration::from_millis(20),
            rx.clone(),
            empty_request(),
            0,
            10,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        serve_progressive_open_range_within(
            path.clone(),
            "video/mp4",
            Instant::now() + Duration::from_millis(20),
            rx.clone(),
            range_request("bytes=10-"),
            10,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
        StatusCode::NOT_FOUND
    );

    // Dropped sender (stopped session) returns 404 immediately.
    drop(tx);
    assert_eq!(
        serve_progressive_range_within(
            path.clone(),
            "video/mp4",
            Instant::now() + Duration::from_secs(10),
            rx.clone(),
            empty_request(),
            0,
            10,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        serve_progressive_open_range_within(
            path.clone(),
            "video/mp4",
            Instant::now() + Duration::from_secs(10),
            rx,
            range_request("bytes=10-"),
            10,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
        StatusCode::NOT_FOUND
    );

    // Explicit Failed state returns 404 immediately.
    let (_tx2, rx2) = watch::channel(OutputState::Failed);
    assert_eq!(
        serve_progressive_range_within(
            path.clone(),
            "video/mp4",
            Instant::now() + Duration::from_secs(10),
            rx2.clone(),
            empty_request(),
            0,
            10,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        serve_progressive_open_range_within(
            path,
            "video/mp4",
            Instant::now() + Duration::from_secs(10),
            rx2,
            range_request("bytes=10-"),
            10,
            Duration::from_secs(5),
        )
        .await
        .unwrap_err(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn wait_for_completion_distinguishes_timeout_ready_dropped_ready_and_ended() {
    let (tx, mut rx) = watch::channel(OutputState::Writing);
    assert_eq!(
        wait_for_completion_within(
            &mut rx,
            Instant::now() + Duration::from_secs(10),
            Duration::from_millis(25),
        )
        .await,
        WaitOutcome::StillWriting
    );

    assert_eq!(
        wait_for_completion_within(
            &mut rx,
            Instant::now() + Duration::from_millis(20),
            Duration::from_secs(5),
        )
        .await,
        WaitOutcome::Ended
    );

    tx.send(OutputState::Complete).unwrap();
    // Even after the sender drops, a Complete state stays Ready for subsequent requests.
    drop(tx);
    assert_eq!(
        wait_for_completion_within(
            &mut rx,
            Instant::now() + Duration::from_secs(10),
            Duration::from_secs(5),
        )
        .await,
        WaitOutcome::Ready(OutputState::Complete)
    );

    let (tx2, mut rx2) = watch::channel(OutputState::Writing);
    drop(tx2);
    assert_eq!(
        wait_for_completion_within(
            &mut rx2,
            Instant::now() + Duration::from_secs(10),
            Duration::from_secs(5),
        )
        .await,
        WaitOutcome::Ended
    );
}
