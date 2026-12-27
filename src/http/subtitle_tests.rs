use suyori_plugin_sdk::axum::body::Body;
use tower_service::Service;

use super::subtitles::{
    HEADER_SUBTITLE_COMPLETE, HEADER_SUBTITLE_PROGRESSIVE, serve_pending_subtitle_within,
};
use super::*;

fn sub_request(progressive: Option<&str>) -> Request {
    sub_request_with(Method::GET, progressive, None)
}

fn sub_request_with(
    method: Method,
    progressive: Option<&str>,
    if_none_match: Option<&str>,
) -> Request {
    let mut builder = Request::builder().method(method);
    if let Some(val) = progressive {
        builder = builder.header(&HEADER_SUBTITLE_PROGRESSIVE, val);
    }
    if let Some(inm) = if_none_match {
        builder = builder.header(IF_NONE_MATCH, inm);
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
async fn progressive_and_complete_subtitles_support_etag_and_if_none_match() {
    let dir = tempfile::tempdir().unwrap();
    let final_path = dir.path().join("track-2.ass");
    let staged_path = dir.path().join("track-2.ass.part");
    let (tx, rx) = watch::channel(OutputState::Writing);
    let expires = Instant::now() + Duration::from_secs(10);

    let header = concat!(
        "[Script Info]\nTitle: Live\n[Events]\n",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
    );
    let cue1 = "Dialogue: 0,0:00:01.00,0:00:03.00,Default,,0,0,0,,First cue\n";
    let cue2 = "Dialogue: 0,0:00:04.00,0:00:06.00,Default,,0,0,0,,Second cue\n";

    // Stage header + cue1 + truncated trailing line while Writing.
    tokio::fs::write(&staged_path, format!("{header}{cue1}Dialogue: 0,0:00:04"))
        .await
        .unwrap();

    // Progressive 200 includes ETag + Complete: false.
    let resp1 = serve_pending_subtitle_within(
        final_path.clone(),
        "text/x-ssa; charset=utf-8",
        expires,
        rx.clone(),
        sub_request_with(Method::GET, Some("1"), None),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(resp1.status(), StatusCode::OK);
    assert_eq!(
        resp1.headers().get(&HEADER_SUBTITLE_COMPLETE).unwrap(),
        "false"
    );
    let etag1 = resp1
        .headers()
        .get(ETAG)
        .expect("progressive 200 must emit ETag")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(
        etag1.starts_with("\"prog-") && etag1.ends_with('"'),
        "{etag1}"
    );
    let body1 = suyori_plugin_sdk::axum::body::to_bytes(resp1.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(&body1[..], format!("{header}{cue1}").as_bytes());

    // Matching If-None-Match (exact, weak W/, comma-separated list, HEAD) returns 304 + empty body.
    for (method, inm) in [
        (Method::GET, etag1.clone()),
        (Method::HEAD, etag1.clone()),
        (Method::GET, format!("W/{etag1}")),
        (Method::GET, format!("\"other\", W/{etag1}, \"third\"")),
        (Method::GET, "\"a,b\", ".to_owned() + &etag1),
    ] {
        let not_mod = serve_pending_subtitle_within(
            final_path.clone(),
            "text/x-ssa; charset=utf-8",
            expires,
            rx.clone(),
            sub_request_with(method, Some("1"), Some(&inm)),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(not_mod.status(), StatusCode::NOT_MODIFIED, "inm={inm}");
        assert_eq!(not_mod.headers().get(ETAG).unwrap(), etag1.as_str());
        assert_eq!(
            not_mod.headers().get(&HEADER_SUBTITLE_COMPLETE).unwrap(),
            "false"
        );
        assert_eq!(
            not_mod.headers().get(CACHE_CONTROL).unwrap(),
            "private, no-store"
        );
        assert_eq!(
            not_mod.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(
            not_mod.headers().get(REFERRER_POLICY).unwrap(),
            "no-referrer"
        );
        let body = suyori_plugin_sdk::axum::body::to_bytes(not_mod.into_body(), 64)
            .await
            .unwrap();
        assert!(body.is_empty());
    }

    // Append cue2 -> same If-None-Match now returns 200 OK with updated body and new ETag.
    let two_cues = format!("{header}{cue1}{cue2}");
    tokio::fs::write(&staged_path, &two_cues).await.unwrap();
    let resp2 = serve_pending_subtitle_within(
        final_path.clone(),
        "text/x-ssa; charset=utf-8",
        expires,
        rx.clone(),
        sub_request_with(Method::GET, Some("1"), Some(&etag1)),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(resp2.status(), StatusCode::OK);
    assert_eq!(
        resp2.headers().get(&HEADER_SUBTITLE_COMPLETE).unwrap(),
        "false"
    );
    let etag2 = resp2
        .headers()
        .get(ETAG)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert_ne!(etag2, etag1);
    let body2 = suyori_plugin_sdk::axum::body::to_bytes(resp2.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(&body2[..], two_cues.as_bytes());

    // Publish exact same bytes as Complete -> old prog-* ETag MUST NOT return 304,
    // even if a client also sends a future If-Modified-Since header (RFC 9110 §13.1.3).
    tokio::fs::write(&final_path, &two_cues).await.unwrap();
    let _ = tokio::fs::remove_file(&staged_path).await;
    tx.send(OutputState::Complete).unwrap();
    drop(tx);

    let req_with_ims = Request::builder()
        .method(Method::GET)
        .header(&HEADER_SUBTITLE_PROGRESSIVE, "1")
        .header(IF_NONE_MATCH, &etag2)
        .header(IF_MODIFIED_SINCE, "Wed, 21 Oct 2099 07:28:00 GMT")
        .body(Body::empty())
        .unwrap();
    let complete_200 = serve_pending_subtitle_within(
        final_path.clone(),
        "text/x-ssa; charset=utf-8",
        expires,
        rx.clone(),
        req_with_ims,
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(complete_200.status(), StatusCode::OK);
    assert_eq!(
        complete_200
            .headers()
            .get(&HEADER_SUBTITLE_COMPLETE)
            .unwrap(),
        "true"
    );
    let etag_final = complete_200
        .headers()
        .get(ETAG)
        .expect("complete 200 must emit ETag")
        .to_str()
        .unwrap()
        .to_owned();
    assert!(
        etag_final.starts_with("\"final-") && etag_final.ends_with('"'),
        "{etag_final}"
    );
    assert_ne!(etag_final, etag2);
    let final_body = suyori_plugin_sdk::axum::body::to_bytes(complete_200.into_body(), 4096)
        .await
        .unwrap();
    assert_eq!(&final_body[..], two_cues.as_bytes());

    // Matching If-None-Match on Complete returns 304 + Complete: true + ETag + security headers.
    for (method, inm) in [
        (Method::GET, etag_final.clone()),
        (Method::HEAD, etag_final.clone()),
        (Method::GET, format!("W/{etag_final}")),
        (Method::GET, format!("\"stale\", {etag_final}")),
        (Method::GET, "*".into()),
    ] {
        let complete_304 = serve_pending_subtitle_within(
            final_path.clone(),
            "text/x-ssa; charset=utf-8",
            expires,
            rx.clone(),
            sub_request_with(method, Some("1"), Some(&inm)),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(complete_304.status(), StatusCode::NOT_MODIFIED, "inm={inm}");
        assert_eq!(
            complete_304.headers().get(ETAG).unwrap(),
            etag_final.as_str()
        );
        assert_eq!(
            complete_304
                .headers()
                .get(&HEADER_SUBTITLE_COMPLETE)
                .unwrap(),
            "true"
        );
        assert_eq!(
            complete_304.headers().get(CACHE_CONTROL).unwrap(),
            "private, no-store"
        );
        assert_eq!(
            complete_304.headers().get(X_CONTENT_TYPE_OPTIONS).unwrap(),
            "nosniff"
        );
        assert_eq!(
            complete_304.headers().get(REFERRER_POLICY).unwrap(),
            "no-referrer"
        );
        let body = suyori_plugin_sdk::axum::body::to_bytes(complete_304.into_body(), 64)
            .await
            .unwrap();
        assert!(body.is_empty());
    }

    // Mismatched If-None-Match (and invalid lowercase w/) returns 200 OK.
    for bad in ["\"wrong\"", &format!("w/{etag_final}")] {
        let mismatch = serve_pending_subtitle_within(
            final_path.clone(),
            "text/x-ssa; charset=utf-8",
            expires,
            rx.clone(),
            sub_request_with(Method::GET, None, Some(bad)),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert_eq!(mismatch.status(), StatusCode::OK, "bad={bad}");
        assert_eq!(mismatch.headers().get(ETAG).unwrap(), etag_final.as_str());
        assert_eq!(
            mismatch.headers().get(&HEADER_SUBTITLE_COMPLETE).unwrap(),
            "true"
        );
    }
}

#[tokio::test]
async fn cors_allows_progressive_and_if_none_match_and_exposes_complete_and_etag() {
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
            "x-suyori-subtitle-progressive, if-none-match",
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
    assert!(allowed.contains("if-none-match"), "{allowed}");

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
    assert!(exposed.contains("etag"), "{exposed}");
}
