//! End-to-end integration tests for progressive ASS/VTT subtitle serving,
//! resume-anchored Pass 1 + Pass 2 backfill merging, and clean cancellation.
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::Uri;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{ConnectRpcService, Protocol};
use suyori_contracts::suyori::common::v1::{ClientCapabilities, DeliveryMode, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, PlaybackTransformPluginServiceClient, StartTransformSessionRequest,
    StopTransformSessionRequest, TransformPolicyLimits,
};
use suyori_plugin_sdk::axum::{
    Router,
    body::Body,
    extract::{Path as AxumPath, State},
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::get,
};
use suyori_worker_ffmpeg::{WorkerFfmpegConfig, WorkerFfmpegPlugin};
use tokio::net::TcpListener;

fn test_client(
    router: suyori_contracts::connectrpc::Router,
) -> PlaybackTransformPluginServiceClient<
    ServiceTransport<ConnectRpcService<suyori_contracts::connectrpc::Router>>,
> {
    let transport = ServiceTransport::new(ConnectRpcService::new(router));
    let base_uri: Uri = "http://localhost".parse().expect("valid synthetic URI");
    let config = ClientConfig::new(base_uri).with_protocol(Protocol::Connect);
    PlaybackTransformPluginServiceClient::new(transport, config)
}

fn http_client() -> reqwest::Client {
    let tls = suyori_plugin_sdk::default_tls_client_config().unwrap();
    reqwest::Client::builder()
        .use_preconfigured_tls((*tls).clone())
        .no_proxy()
        .build()
        .unwrap()
}

fn has_real_ffmpeg() -> bool {
    StdCommand::new("ffmpeg")
        .arg("-version")
        .output()
        .is_ok_and(|o| o.status.success())
        && StdCommand::new("ffprobe")
            .arg("-version")
            .output()
            .is_ok_and(|o| o.status.success())
}

fn write_exec(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

async fn start_file_server(root: Arc<PathBuf>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new()
        .route(
            "/media/{name}",
            get(
                move |State(dir): State<Arc<PathBuf>>,
                      AxumPath(name): AxumPath<String>,
                      headers: HeaderMap| async move {
                    let Ok(bytes) = tokio::fs::read(dir.join(name)).await else {
                        return Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(Body::empty())
                            .unwrap();
                    };
                    let total = bytes.len() as u64;
                    if let Some(range) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
                        && let Some(spec) = range.strip_prefix("bytes=")
                        && let Some((s, e)) = spec.split_once('-')
                    {
                        let start: u64 = s.parse().unwrap_or(0);
                        let end = if e.is_empty() {
                            total - 1
                        } else {
                            e.parse::<u64>().unwrap_or(total - 1).min(total - 1)
                        };
                        let slice = bytes[start as usize..=end as usize].to_vec();
                        let len = slice.len();
                        return Response::builder()
                            .status(StatusCode::PARTIAL_CONTENT)
                            .header(header::ACCEPT_RANGES, "bytes")
                            .header(
                                header::CONTENT_RANGE,
                                format!("bytes {start}-{end}/{total}"),
                            )
                            .header(header::CONTENT_LENGTH, len)
                            .body(Body::from(slice))
                            .unwrap();
                    }
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::ACCEPT_RANGES, "bytes")
                        .header(header::CONTENT_LENGTH, total)
                        .body(Body::from(bytes))
                        .unwrap()
                },
            ),
        )
        .with_state(root);
    let handle = tokio::spawn(async move {
        let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

async fn start_worker_http(worker: &WorkerFfmpegPlugin) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = worker.router();
    let handle = tokio::spawn(async move {
        let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
    });
    (format!("http://{addr}"), handle)
}

fn generate_40s_mkv(dir: &Path) -> PathBuf {
    let ass = dir.join("source.ass");
    let mut ass_lines = vec![
        "[Script Info]".to_owned(),
        "ScriptType: v4.00+".to_owned(),
        "PlayResX: 320".to_owned(),
        "PlayResY: 180".to_owned(),
        String::new(),
        "[V4+ Styles]".to_owned(),
        "Format: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding".to_owned(),
        "Style: Default,Arial,18,&H00FFFFFF,&H000000FF,&H00000000,&H00000000,0,0,0,0,100,100,0,0,1,2,2,2,10,10,10,1".to_owned(),
        String::new(),
        "[Events]".to_owned(),
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text".to_owned(),
    ];
    let mut vtt_lines = vec!["WEBVTT".to_owned(), String::new()];
    for sec in (0..40).step_by(2) {
        ass_lines.push(format!(
            "Dialogue: 0,0:00:{sec:02}.00,0:00:{:02}.50,Default,,0,0,0,,Cue at {sec}s",
            sec + 1
        ));
        vtt_lines.push(format!("00:00:{sec:02}.000 --> 00:00:{:02}.500", sec + 1));
        vtt_lines.push(format!("VTT cue at {sec}s"));
        vtt_lines.push(String::new());
    }
    std::fs::write(&ass, format!("{}\n", ass_lines.join("\n"))).unwrap();
    let vtt = dir.join("source.vtt");
    std::fs::write(&vtt, vtt_lines.join("\n")).unwrap();

    let mkv = dir.join("episode.mkv");
    let status = StdCommand::new("ffmpeg")
        .args([
            "-nostdin",
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=duration=40:size=160x90:rate=12",
            "-f",
            "lavfi",
            "-i",
            "sine=frequency=440:duration=40",
            "-i",
        ])
        .arg(&ass)
        .arg("-i")
        .arg(&vtt)
        .args([
            "-map",
            "0:v:0",
            "-map",
            "1:a:0",
            "-map",
            "2:s:0",
            "-map",
            "3:s:0",
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-g",
            "24",
            "-keyint_min",
            "24",
            "-sc_threshold",
            "0",
            "-c:a",
            "aac",
            "-c:s",
            "copy",
        ])
        .arg(&mkv)
        .status()
        .unwrap();
    assert!(status.success(), "failed to generate 40s MKV fixture");
    mkv
}

#[tokio::test]
async fn resume_anchored_pass1_and_backfill_merge_with_real_ffmpeg() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real-ffmpeg progressive subtitle test: ffmpeg/ffprobe unavailable");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    let mkv = generate_40s_mkv(&media_dir);
    let size_bytes = std::fs::metadata(&mkv).unwrap().len();
    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;

    // Transparent wrapper around real ffmpeg that gates Pass 2 (`.backfill`) so we
    // deterministically observe Pass 1 progressive serving before Pass 2 finishes.
    let pass2_started = temp.path().join("pass2.started");
    let pass2_release = temp.path().join("pass2.release");
    let pass2_pid = temp.path().join("pass2.pid");
    let wrapper = temp.path().join("ffmpeg-gate");
    write_exec(
        &wrapper,
        &format!(
            r#"#!/usr/bin/env python3
import os, pathlib, sys, time
if any(a.endswith(".backfill") for a in sys.argv[1:]):
    pathlib.Path({pass2_pid:?}).write_text(str(os.getpid()), encoding="utf-8")
    pathlib.Path({pass2_started:?}).write_text("1", encoding="utf-8")
    deadline = time.monotonic() + 15.0
    while not pathlib.Path({pass2_release:?}).exists() and time.monotonic() < deadline:
        time.sleep(0.02)
os.execvp("ffmpeg", ["ffmpeg", *sys.argv[1:]])
"#
        ),
    );

    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let placeholder_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let cfg = WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{placeholder_port}"),
        media_relay_origin: origin.clone(),
        ffmpeg_bin: wrapper.to_string_lossy().into_owned(),
        ffprobe_bin: "ffprobe".into(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    let started = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                session_id: "src-40s".into(),
                delivery_mode: EnumValue::from(DeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                stream_url: format!("{origin}/media/episode.mkv"),
                container: "mkv".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 160,
                height: 90,
                size_bytes,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(ClientCapabilities {
                client_id: "web-player".into(),
                platform: "web".into(),
                player_engine: "hlsjs".into(),
                direct_containers: vec!["hls".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                subtitle_formats: vec!["ass".into(), "webvtt".into()],
                max_bit_depth: 8,
                max_height: 1080,
                max_audio_channels: 2,
                ..Default::default()
            }),
            limits: MessageField::some(TransformPolicyLimits {
                allow_lossless_remux: true,
                allow_audio_transcode: true,
                allow_video_transcode: false,
                preserve_ass_subtitles: true,
                preserve_hdr_metadata: true,
                ..Default::default()
            }),
            start_position_seconds: 28.0,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(started.embedded_subtitles.len(), 2);

    let rewrite = |url: &str| {
        url.replacen(
            &format!("http://127.0.0.1:{placeholder_port}"),
            &worker_base,
            1,
        )
    };
    let ass_url = rewrite(started.embedded_subtitles[0].url.as_deref().unwrap());
    let vtt_url = rewrite(started.embedded_subtitles[1].url.as_deref().unwrap());

    // Wait until Pass 1 has completed and Pass 2 is gated.
    let deadline = Instant::now() + Duration::from_secs(10);
    while !pass2_started.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(pass2_started.exists(), "Pass 2 backfill never started");

    // Progressive request during Pass 2 immediately returns Pass 1 cues around 28s
    // (20s lookback -> 8s..40s) with X-Suyori-Subtitle-Complete: false (without 0s cues yet).
    let prog_ass = http
        .get(&ass_url)
        .header("X-Suyori-Subtitle-Progressive", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(prog_ass.status(), StatusCode::OK);
    assert_eq!(
        prog_ass
            .headers()
            .get("x-suyori-subtitle-complete")
            .unwrap(),
        "false"
    );
    let prog_ass_body = prog_ass.text().await.unwrap();
    assert!(prog_ass_body.ends_with('\n'));
    assert!(prog_ass_body.contains("Cue at 28s"), "{prog_ass_body}");
    assert!(prog_ass_body.contains("Cue at 38s"), "{prog_ass_body}");
    assert!(!prog_ass_body.contains("Cue at 0s"), "{prog_ass_body}");

    // Non-progressive request waits for completion while Pass 2 is running.
    let non_prog_http = http.clone();
    let non_prog_url = ass_url.clone();
    let waiter =
        tokio::spawn(async move { non_prog_http.get(&non_prog_url).send().await.unwrap() });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !waiter.is_finished(),
        "non-progressive request returned early"
    );

    // Release Pass 2 -> real FFmpeg backfills 0..33s -> merge & atomic publish!
    std::fs::write(&pass2_release, "go").unwrap();
    let final_ass_resp = waiter.await.unwrap();
    assert_eq!(final_ass_resp.status(), StatusCode::OK);
    assert_eq!(
        final_ass_resp
            .headers()
            .get("x-suyori-subtitle-complete")
            .unwrap(),
        "true"
    );
    let final_ass = final_ass_resp.text().await.unwrap();
    for sec in (0..40).step_by(2) {
        let needle = format!("Cue at {sec}s");
        assert_eq!(
            final_ass.matches(&needle).count(),
            1,
            "expected exactly 1 occurrence of {needle:?} in merged ASS:\n{final_ass}"
        );
    }

    // Subsequent progressive requests ALSO report X-Suyori-Subtitle-Complete: true.
    let prog_done = http
        .get(&ass_url)
        .header("X-Suyori-Subtitle-Progressive", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(prog_done.status(), StatusCode::OK);
    assert_eq!(
        prog_done
            .headers()
            .get("x-suyori-subtitle-complete")
            .unwrap(),
        "true"
    );
    assert_eq!(prog_done.text().await.unwrap(), final_ass);

    // Merged WebVTT also has all 20 cues with zero overlap duplicates.
    let final_vtt_resp = http.get(&vtt_url).send().await.unwrap();
    assert_eq!(final_vtt_resp.status(), StatusCode::OK);
    assert_eq!(
        final_vtt_resp
            .headers()
            .get("x-suyori-subtitle-complete")
            .unwrap(),
        "true"
    );
    let final_vtt = final_vtt_resp.text().await.unwrap();
    assert!(final_vtt.starts_with("WEBVTT"));
    for sec in (0..40).step_by(2) {
        let needle = format!("VTT cue at {sec}s");
        assert_eq!(
            final_vtt.matches(&needle).count(),
            1,
            "expected exactly 1 occurrence of {needle:?} in merged VTT:\n{final_vtt}"
        );
    }

    // Staged suffixes must never be reachable over HTTP.
    for suffix in [".part", ".backfill", ".merged"] {
        assert_eq!(
            http.get(format!("{ass_url}{suffix}"))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::NOT_FOUND
        );
    }

    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}

#[tokio::test]
async fn progressive_ass_waits_for_first_dialogue_cue_with_real_ffmpeg() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real-ffmpeg cue-gated subtitle test: ffmpeg/ffprobe unavailable");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    let mkv = generate_40s_mkv(&media_dir);
    let size_bytes = std::fs::metadata(&mkv).unwrap().len();
    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;

    // Wrapper that stages ONLY the ASS header + Format: line into `.part` while pausing
    // the subtitle extractor, proving progressive HTTP waits until a Dialogue: line arrives.
    let header_ready = temp.path().join("sub_header.ready");
    let release_sub = temp.path().join("sub.release");
    let wrapper = temp.path().join("ffmpeg-sub-gate");
    write_exec(
        &wrapper,
        &format!(
            r#"#!/usr/bin/env python3
import os, pathlib, sys, time
args = sys.argv[1:]
ass_parts = [a for a in args if a.endswith(".ass.part")]
if "-vn" in args and "-an" in args and ass_parts:
    pathlib.Path(ass_parts[0]).write_text(
        "[Script Info]\nScriptType: v4.00+\n[Events]\n"
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
        encoding="utf-8",
    )
    pathlib.Path({header_ready:?}).write_text("1", encoding="utf-8")
    deadline = time.monotonic() + 15.0
    while not pathlib.Path({release_sub:?}).exists() and time.monotonic() < deadline:
        time.sleep(0.02)
os.execvp("ffmpeg", ["ffmpeg", *args])
"#
        ),
    );

    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let placeholder_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{placeholder_port}"),
        media_relay_origin: origin.clone(),
        ffmpeg_bin: wrapper.to_string_lossy().into_owned(),
        ffprobe_bin: "ffprobe".into(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    })
    .unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    let started = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                session_id: "src-cue-gate".into(),
                delivery_mode: EnumValue::from(DeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
                stream_url: format!("{origin}/media/episode.mkv"),
                container: "mkv".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                width: 160,
                height: 90,
                size_bytes,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(ClientCapabilities {
                client_id: "web-player".into(),
                platform: "web".into(),
                player_engine: "hlsjs".into(),
                direct_containers: vec!["hls".into()],
                video_codecs: vec!["h264".into()],
                audio_codecs: vec!["aac".into()],
                subtitle_formats: vec!["ass".into()],
                max_bit_depth: 8,
                max_height: 1080,
                max_audio_channels: 2,
                ..Default::default()
            }),
            limits: MessageField::some(TransformPolicyLimits {
                allow_lossless_remux: true,
                allow_audio_transcode: true,
                allow_video_transcode: false,
                preserve_ass_subtitles: true,
                preserve_hdr_metadata: true,
                ..Default::default()
            }),
            start_position_seconds: 0.0,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let ass_url = started.embedded_subtitles[0]
        .url
        .as_deref()
        .unwrap()
        .replacen(
            &format!("http://127.0.0.1:{placeholder_port}"),
            &worker_base,
            1,
        );

    let deadline = Instant::now() + Duration::from_secs(10);
    while !header_ready.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        header_ready.exists(),
        "subtitle header gate never triggered"
    );

    // Start a progressive fetch while only bare `Format:` is in `.part`: it MUST wait!
    let prog_http = http.clone();
    let prog_url = ass_url.clone();
    let prog_task = tokio::spawn(async move {
        prog_http
            .get(&prog_url)
            .header("X-Suyori-Subtitle-Progressive", "1")
            .send()
            .await
            .unwrap()
    });
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        !prog_task.is_finished(),
        "progressive ASS served a zero-cue Format:-only snapshot prematurely"
    );

    // Release real FFmpeg -> Dialogue: lines flush -> progressive request succeeds with cues!
    std::fs::write(&release_sub, "go").unwrap();
    let resp = prog_task.await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.text().await.unwrap();
    assert!(body.contains("Dialogue:"), "missing Dialogue cue:\n{body}");

    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}
