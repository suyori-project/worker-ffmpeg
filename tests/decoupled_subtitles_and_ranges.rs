//! End-to-end integration tests for progressive open-ended byte ranges and
//! decoupled `-vn -an` subtitle extraction during `DELIVERY_MODE_VIDEO_TRANSCODE`.
//!
//! Uses deterministic self-contained `ffmpeg`/`ffprobe` shims inside a temporary
//! directory so `cargo test` exercises the full HTTP router, ConnectRPC API,
//! loopback relay, atomic `.part` publication, and child process reaping without
//! requiring system FFmpeg in Rust-only CI jobs. Real FFmpeg container tests run
//! in `tests/container.py` + `tests/progressive.py`.
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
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
    extract::State,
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

fn write_exec(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

async fn start_origin_server(payload: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(payload);
    let router = Router::new()
        .route(
            "/media/episode.mkv",
            get(
                move |State(bytes): State<Arc<Vec<u8>>>, headers: HeaderMap| async move {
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
                        .body(Body::from((*bytes).clone()))
                        .unwrap()
                },
            ),
        )
        .with_state(state);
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

fn write_ffprobe_shim(shim_path: &Path) {
    let script = r#"#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
if "-version" in args:
    print("ffprobe version test")
    sys.exit(0)
is_source = any(a.startswith("http://127.0.0.1:") for a in args)
if is_source:
    data = {
        "format": {"format_name": "matroska,webm", "duration": "60.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "hevc", "width": 1920, "height": 1080, "pix_fmt": "yuv420p10le"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
            {"index": 2, "codec_type": "subtitle", "codec_name": "ass", "tags": {"language": "eng", "title": "Main"}},
            {"index": 3, "codec_type": "subtitle", "codec_name": "webvtt", "tags": {"language": "eng", "title": "Captions"}},
        ],
    }
else:
    data = {
        "format": {"format_name": "mov,mp4,m4a,3gp,3g2,mj2", "duration": "60.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
        ],
        "packets": [{"stream_index": 0, "size": "512"}],
    }
sys.stdout.write(json.dumps(data))
"#;
    write_exec(shim_path, script);
}

fn write_video_and_subtitle_ffmpeg_shim(
    shim_path: &Path,
    video_pid_file: &Path,
    sub_pid_file: &Path,
    sub_sleep_secs: f64,
) {
    let script = format!(
        r#"#!/usr/bin/env python3
import os, pathlib, struct, sys, time, urllib.request

args = sys.argv[1:]
if "-version" in args or ("-f" in args and "null" in args):
    sys.exit(0)

def mp4_box(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", 8 + len(payload)) + kind + payload

is_sub_only = "-vn" in args and "-an" in args
input_url = args[args.index("-i") + 1]
with urllib.request.urlopen(input_url, timeout=5) as resp:
    assert resp.status == 200 and len(resp.read(16)) == 16

if is_sub_only:
    pathlib.Path({sub_pid_file:?}).write_text(str(os.getpid()), encoding="utf-8")
    # Collect every staged .part output path
    outputs = [pathlib.Path(a) for a in args if a.endswith(".part")]
    assert len(outputs) == 2, f"expected 2 staged subtitle outputs: {{args}}"
    if {sub_sleep_secs} > 0:
        for p in outputs:
            p.write_bytes(b"partial")
        time.sleep({sub_sleep_secs})
    for p in outputs:
        if p.name.endswith(".ass.part"):
            p.write_bytes(b"[Script Info]\nTitle: Decoupled\n[Events]\nDialogue: 0,0:00:00.00,0:00:05.00,Default,,0,0,0,,Hello\n")
        elif p.name.endswith(".vtt.part"):
            p.write_bytes(b"WEBVTT\n\n00:00:00.000 --> 00:00:05.000\nDecoupled caption\n")
    sys.exit(0)

# Main video transcode must NOT receive duplicate subtitle sidecar outputs.
assert not any("track-2.ass" in a or "track-3.vtt" in a for a in args), f"unexpected subtitle output in video transcode: {{args}}"
pathlib.Path({video_pid_file:?}).write_text(str(os.getpid()), encoding="utf-8")
out = pathlib.Path(args[-1])
fragment = (
    mp4_box(b"ftyp", b"iso5\x00\x00\x00\x01iso5")
    + mp4_box(b"moov", b"header-bytes-0123456789")
    + mp4_box(b"moof", b"frag-header-0123456789")
    + mp4_box(b"mdat", b"VIDEO_FRAME_PAYLOAD_" * 64)
)
with open(out, "wb") as fh:
    fh.write(fragment)
    fh.flush()
    # Stay actively writing like a multi-minute CPU x264 encode until killed.
    for _ in range(300):
        time.sleep(0.1)
        fh.write(b"x" * 16)
        fh.flush()
"#
    );
    write_exec(shim_path, &script);
}

fn transcode_request(origin: &str) -> StartTransformSessionRequest {
    StartTransformSessionRequest {
        source_stream: MessageField::some(MediaStreamDescriptor {
            session_id: "src-1".into(),
            delivery_mode: EnumValue::from(DeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
            stream_url: format!("{origin}/media/episode.mkv"),
            container: "mkv".into(),
            video_codec: "hevc".into(),
            audio_codec: "aac".into(),
            hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
            width: 1920,
            height: 1080,
            size_bytes: 16384,
            supports_byte_range: true,
            ..Default::default()
        }),
        client: MessageField::some(ClientCapabilities {
            client_id: "android-firefox".into(),
            platform: "android".into(),
            player_engine: "html5-video".into(),
            direct_containers: vec!["mp4".into()],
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
            allow_video_transcode: true,
            preserve_ass_subtitles: true,
            preserve_hdr_metadata: true,
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn decoupled_subtitles_and_open_ranges_succeed_while_video_transcode_is_writing() {
    let temp = tempfile::tempdir().unwrap();
    let payload = vec![0x1a, 0x45, 0xdf, 0xa3]
        .into_iter()
        .chain(std::iter::repeat_n(0x42u8, 4096))
        .collect::<Vec<_>>();
    let (origin, origin_task) = start_origin_server(payload).await;

    let ffprobe_shim = temp.path().join("ffprobe-shim");
    let ffmpeg_shim = temp.path().join("ffmpeg-shim");
    let video_pid_file = temp.path().join("video.pid");
    let sub_pid_file = temp.path().join("sub.pid");
    write_ffprobe_shim(&ffprobe_shim);
    write_video_and_subtitle_ffmpeg_shim(&ffmpeg_shim, &video_pid_file, &sub_pid_file, 0.0);

    // Bind first to obtain the dynamic public_base_url, then attach worker routes.
    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let cfg = WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{port}"),
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let tls = suyori_plugin_sdk::default_tls_client_config().unwrap();
    let http = reqwest::Client::builder()
        .use_preconfigured_tls((*tls).clone())
        .no_proxy()
        .build()
        .unwrap();

    let started = client
        .start_transform_session(transcode_request(&origin))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(
        started.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert_eq!(started.embedded_subtitles.len(), 2);

    let rewrite = |url: &str| url.replacen(&format!("http://127.0.0.1:{port}"), &worker_base, 1);
    let stream_url = rewrite(&started.playlist_or_stream_url);
    let ass_url = rewrite(started.embedded_subtitles[0].url.as_deref().unwrap());
    let vtt_url = rewrite(started.embedded_subtitles[1].url.as_deref().unwrap());

    // Confirm main video transcode is still actively Writing (HEAD omits Content-Length).
    let head = http.head(&stream_url).send().await.unwrap();
    assert_eq!(head.status(), StatusCode::OK);
    assert!(head.headers().get(header::CONTENT_LENGTH).is_none());
    assert_eq!(head.headers().get(header::ACCEPT_RANGES).unwrap(), "bytes");

    // Open-ended Range: bytes=32- immediately serves 206 Partial Content without waiting for EOF.
    let range_started = Instant::now();
    let open_resp = http
        .get(&stream_url)
        .header(header::RANGE, "bytes=32-")
        .send()
        .await
        .unwrap();
    assert!(range_started.elapsed() < Duration::from_secs(2));
    assert_eq!(open_resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        open_resp.headers().get(header::ACCEPT_RANGES).unwrap(),
        "bytes"
    );
    let cr = open_resp
        .headers()
        .get(header::CONTENT_RANGE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(cr.starts_with("bytes 32-") && cr.ends_with("/*"), "{cr}");
    let open_bytes = open_resp.bytes().await.unwrap();
    assert!(!open_bytes.is_empty());

    // Decoupled ASS and VTT subtitles finish and return 200 OK while video transcode is STILL running!
    let sub_started = Instant::now();
    let ass_resp = http.get(&ass_url).send().await.unwrap();
    assert_eq!(ass_resp.status(), StatusCode::OK);
    assert!(ass_resp.text().await.unwrap().contains("Title: Decoupled"));

    let vtt_resp = http.get(&vtt_url).send().await.unwrap();
    assert_eq!(vtt_resp.status(), StatusCode::OK);
    assert!(vtt_resp.text().await.unwrap().contains("Decoupled caption"));
    assert!(sub_started.elapsed() < Duration::from_secs(2));

    // Staged .part paths are never reachable over HTTP.
    let part_resp = http.get(format!("{ass_url}.part")).send().await.unwrap();
    assert_eq!(part_resp.status(), StatusCode::NOT_FOUND);

    // Main video process is STILL alive right now!
    let video_pid: u32 = std::fs::read_to_string(&video_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(Path::new(&format!("/proc/{video_pid}")).exists());

    // Stop session -> video process is killed and reaped cleanly.
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!Path::new(&format!("/proc/{video_pid}")).exists());
    assert_eq!(worker.active_session_count(), 0);

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}

#[tokio::test]
async fn stop_transform_session_kills_and_reaps_both_video_and_running_subtitle_children() {
    let temp = tempfile::tempdir().unwrap();
    let payload = vec![0x1a, 0x45, 0xdf, 0xa3]
        .into_iter()
        .chain(std::iter::repeat_n(0x42u8, 4096))
        .collect::<Vec<_>>();
    let (origin, origin_task) = start_origin_server(payload).await;

    let ffprobe_shim = temp.path().join("ffprobe-shim");
    let ffmpeg_shim = temp.path().join("ffmpeg-shim");
    let video_pid_file = temp.path().join("video.pid");
    let sub_pid_file = temp.path().join("sub.pid");
    write_ffprobe_shim(&ffprobe_shim);
    // Keep decoupled subtitle extractor alive for 30s so both children are running at stop time.
    write_video_and_subtitle_ffmpeg_shim(&ffmpeg_shim, &video_pid_file, &sub_pid_file, 30.0);

    let cfg = WorkerFfmpegConfig {
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let client = test_client(worker.server().into_router());

    let started = client
        .start_transform_session(transcode_request(&origin))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();

    // Wait briefly until both PID files have been written.
    let deadline = Instant::now() + Duration::from_secs(3);
    while (!video_pid_file.exists() || !sub_pid_file.exists()) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let video_pid: u32 = std::fs::read_to_string(&video_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let sub_pid: u32 = std::fs::read_to_string(&sub_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert_ne!(video_pid, sub_pid);
    assert!(Path::new(&format!("/proc/{video_pid}")).exists());
    assert!(Path::new(&format!("/proc/{sub_pid}")).exists());

    // Closing the session must kill and reap BOTH child processes and remove scratch dirs.
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!Path::new(&format!("/proc/{video_pid}")).exists());
    assert!(!Path::new(&format!("/proc/{sub_pid}")).exists());
    assert_eq!(worker.active_session_count(), 0);
    let remaining: Vec<_> = std::fs::read_dir(temp.path().join("work"))
        .unwrap()
        .collect();
    assert!(remaining.is_empty(), "leftover scratch dirs: {remaining:?}");

    worker.shutdown().await;
    origin_task.abort();
}
