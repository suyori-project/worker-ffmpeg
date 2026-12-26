use suyori_plugin_sdk::axum::body::Body;
use tower_service::Service;

use super::subtitles::{
    HEADER_SUBTITLE_COMPLETE, HEADER_SUBTITLE_PROGRESSIVE, serve_pending_subtitle_within,
};
use super::*;

fn sub_request(progressive: Option<&str>) -> Request {
    let mut builder = Request::builder().method(Method::GET);
    if let Some(val) = progressive {
        builder = builder.header(&HEADER_SUBTITLE_PROGRESSIVE, val);
    }
    builder.body(Body::empty()).unwrap()
}

#[tokio::test]
async fn progressive_subtitle_serves_complete_lines_while_writing_and_true_on_complete() {
    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("track-2.ass");
    let staged_path = dir.path().join("track-2.ass.part");
    let (tx, rx) = watch::channel(OutputState::Writing);
    let expires = Instant::now() + Duration::from_secs(10);

    // Header with bare [Events] + Format (zero Dialogue lines) -> 503 Retry-After: 1.
    tokio::fs::write(
        &staged_path,
        b"[Script Info]\nTitle: Pending\n[Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
    )
    .await
    .unwrap();
    let waiting = serve_pending_subtitle_within(
        final_path.clone(),
        "text/x-ssa; charset=utf-8",
        expires,
        rx.clone(),
        sub_request(Some("1")),
        Duration::from_millis(120),
    )
    .await
    .unwrap();
    assert_eq!(waiting.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(waiting.headers().get(RETRY_AFTER).unwrap(), "1");

    // Flush [Events] + Format + one full Dialogue + one truncated Dialogue.
    let partial_staged = concat!(
        "[Script Info]\nTitle: Live\n[Events]\n",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
        "Dialogue: 0,0:00:18.00,0:00:20.00,Default,,0,0,0,,Resume cue\n",
        "Dialogue: 0,0:00:22.00,0:00:24",
    );
    tokio::fs::write(&staged_path, partial_staged)
        .await
        .unwrap();

    // Progressive client immediately gets 200 OK + Complete: false with truncated line stripped.
    let live = serve_pending_subtitle_within(
        final_path.clone(),
        "text/x-ssa; charset=utf-8",
        expires,
        rx.clone(),
        sub_request(Some("1")),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    assert_eq!(
        live.headers().get(&HEADER_SUBTITLE_COMPLETE).unwrap(),
        "false"
    );
    assert_eq!(
        live.headers().get(CACHE_CONTROL).unwrap(),
        "private, no-store"
    );
    assert_eq!(
        live.headers().get(CONTENT_TYPE).unwrap(),
        "text/x-ssa; charset=utf-8"
    );
    let expected_prefix = concat!(
        "[Script Info]\nTitle: Live\n[Events]\n",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
        "Dialogue: 0,0:00:18.00,0:00:20.00,Default,,0,0,0,,Resume cue\n",
    );
    assert_eq!(
        live.headers().get(CONTENT_LENGTH).unwrap(),
        &expected_prefix.len().to_string()
    );
    let body = suyori_plugin_sdk::axum::body::to_bytes(live.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(&body[..], expected_prefix.as_bytes());

    // Non-progressive client (no header or non-"1") still waits and returns 503 while Writing.
    for hdr in [None, Some("0"), Some("true")] {
        let non_prog = serve_pending_subtitle_within(
            final_path.clone(),
            "text/x-ssa; charset=utf-8",
            expires,
            rx.clone(),
            sub_request(hdr),
            Duration::from_millis(60),
        )
        .await
        .unwrap();
        assert_eq!(non_prog.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(non_prog.headers().get(RETRY_AFTER).unwrap(), "1");
    }

    // Publish final merged file, transition to Complete, and drop sender.
    let final_ass =
        format!("{expected_prefix}Dialogue: 0,0:00:22.00,0:00:24.00,Default,,0,0,0,,Final cue\n");
    tokio::fs::write(&final_path, &final_ass).await.unwrap();
    let _ = tokio::fs::remove_file(&staged_path).await;
    tx.send(OutputState::Complete).unwrap();
    drop(tx);

    // Both progressive and non-progressive clients receive full file + Complete: true.
    for hdr in [None, Some("1")] {
        let done = serve_pending_subtitle_within(
            final_path.clone(),
            "text/x-ssa; charset=utf-8",
            expires,
            rx.clone(),
            sub_request(hdr),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(done.status(), StatusCode::OK);
        assert_eq!(
            done.headers().get(&HEADER_SUBTITLE_COMPLETE).unwrap(),
            "true"
        );
        let body = suyori_plugin_sdk::axum::body::to_bytes(done.into_body(), 4096)
            .await
            .unwrap();
        assert_eq!(&body[..], final_ass.as_bytes());
    }
}

#[tokio::test]
async fn cors_allows_progressive_request_header_and_exposes_complete_header() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = crate::WorkerFfmpegConfig {
        media_relay_origin: "http://127.0.0.1:8080".into(),
        work_dir: dir.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let mut router = worker.media_router();

    let preflight = Request::builder()
        .method(Method::OPTIONS)
        .uri("/sessions/id/00/track-2.ass")
        .header(ORIGIN, "https://player.example")
        .header(ACCESS_CONTROL_REQUEST_METHOD, "GET")
        .header(
            ACCESS_CONTROL_REQUEST_HEADERS,
            "x-suyori-subtitle-progressive",
        )
        .body(Body::empty())
        .unwrap();
    let resp = router.call(preflight).await.unwrap();
    let allowed = resp
        .headers()
        .get(ACCESS_CONTROL_ALLOW_HEADERS)
        .unwrap()
        .to_str()
        .unwrap()
        .to_ascii_lowercase();
    assert!(
        allowed.contains("x-suyori-subtitle-progressive"),
        "{allowed}"
    );

    let get_req = Request::builder()
        .method(Method::GET)
        .uri("/sessions/id/00/track-2.ass")
        .header(ORIGIN, "https://player.example")
        .body(Body::empty())
        .unwrap();
    let resp = router.call(get_req).await.unwrap();
    let exposed = resp
        .headers()
        .get(ACCESS_CONTROL_EXPOSE_HEADERS)
        .unwrap()
        .to_str()
        .unwrap()
        .to_ascii_lowercase();
    assert!(exposed.contains("x-suyori-subtitle-complete"), "{exposed}");
}
