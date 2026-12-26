//! Deterministic shim-based integration tests for two-pass subtitle lifecycle:
//! progressive serving during Pass 2, mid-Pass-2 stop cleanup, and Pass 2
//! failure fallback to Pass 1 resume-window output.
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
    http::{StatusCode, header},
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

fn write_exec(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

async fn start_origin() -> (String, tokio::task::JoinHandle<()>) {
    let payload: Vec<u8> = [0x1a, 0x45, 0xdf, 0xa3]
        .into_iter()
        .chain(std::iter::repeat_n(0x42u8, 4096))
        .collect();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new()
        .route(
            "/media/ep.mkv",
            get(move |State(bytes): State<Arc<Vec<u8>>>| async move {
                Response::builder()
                    .status(StatusCode::OK)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::CONTENT_LENGTH, bytes.len())
                    .body(Body::from((*bytes).clone()))
                    .unwrap()
            }),
        )
        .with_state(Arc::new(payload));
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

fn write_ffprobe_shim(path: &Path) {
    write_exec(
        path,
        r#"#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
if "-version" in args:
    sys.exit(0)
if any(a.startswith("http://127.0.0.1:") for a in args):
    data = {
        "format": {"format_name": "matroska,webm", "duration": "30.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 640, "height": 360, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
            {"index": 2, "codec_type": "subtitle", "codec_name": "ass", "tags": {"language": "eng"}},
        ],
    }
else:
    data = {
        "format": {"format_name": "mov,mp4,m4a,3gp,3g2,mj2", "duration": "30.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 640, "height": 360, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
        ],
        "packets": [{"stream_index": 0, "size": "512"}],
    }
sys.stdout.write(json.dumps(data))
"#,
    );
}

fn write_two_pass_ffmpeg_shim(path: &Path, pass2_pid_file: &Path, fail_pass2: bool) {
    let pass2_action = if fail_pass2 {
        "sys.stderr.write('simulated upstream hiccup\\n'); sys.exit(1)"
    } else {
        "time.sleep(30.0); sys.exit(0)"
    };
    write_exec(
        path,
        &format!(
            r#"#!/usr/bin/env python3
import os, pathlib, struct, sys, time
args = sys.argv[1:]
if "-version" in args or ("-f" in args and "null" in args):
    sys.exit(0)
def box(kind: bytes, payload: bytes) -> bytes:
    return struct.pack(">I", 8 + len(payload)) + kind + payload
if any(a.endswith(".backfill") for a in args):
    assert "-to" in args and "23.000" in args, f"missing backfill -to: {{args}}"
    pathlib.Path({pass2_pid_file:?}).write_text(str(os.getpid()), encoding="utf-8")
    for a in args:
        if a.endswith(".backfill"):
            pathlib.Path(a).write_bytes(b"[Script Info]\npartial backfill")
    {pass2_action}
if "-vn" in args and "-an" in args:
    assert "-noaccurate_seek" in args and "-copyts" in args, f"missing Pass 1 resume flags: {{args}}"
    assert "-flush_packets" in args, f"missing -flush_packets: {{args}}"
    for a in args:
        if a.endswith(".part"):
            pathlib.Path(a).write_bytes(
                b"[Script Info]\n[Events]\nFormat: Layer, Start, End, Text\n"
                b"Dialogue: 0,0:00:18.00,0:00:20.00,Resume cue\n"
            )
    sys.exit(0)
out = pathlib.Path(args[-1])
out.write_bytes(
    box(b"ftyp", b"iso5\x00\x00\x00\x01iso5")
    + box(b"moov", b"header-bytes-0123456789")
    + box(b"moof", b"frag-header-0123456789")
    + box(b"mdat", b"VIDEO_FRAME_" * 64)
)
"#
        ),
    );
}

fn resume_request(origin: &str) -> StartTransformSessionRequest {
    StartTransformSessionRequest {
        source_stream: MessageField::some(MediaStreamDescriptor {
            session_id: "src-resume".into(),
            delivery_mode: EnumValue::from(DeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
            stream_url: format!("{origin}/media/ep.mkv"),
            container: "mkv".into(),
            video_codec: "h264".into(),
            audio_codec: "aac".into(),
            hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
            width: 640,
            height: 360,
            size_bytes: 4100,
            supports_byte_range: true,
            ..Default::default()
        }),
        client: MessageField::some(ClientCapabilities {
            client_id: "web".into(),
            platform: "web".into(),
            player_engine: "html5-video".into(),
            direct_containers: vec!["mp4".into()],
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
        start_position_seconds: 18.0,
        ..Default::default()
    }
}

#[tokio::test]
async fn stop_during_pass2_reaps_backfill_and_cleans_staged_files() {
    let temp = tempfile::tempdir().unwrap();
    let (origin, origin_task) = start_origin().await;
    let ffprobe_shim = temp.path().join("ffprobe");
    let ffmpeg_shim = temp.path().join("ffmpeg");
    let pass2_pid_file = temp.path().join("pass2.pid");
    write_ffprobe_shim(&ffprobe_shim);
    write_two_pass_ffmpeg_shim(&ffmpeg_shim, &pass2_pid_file, false);

    let placeholder_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let placeholder_port = placeholder_listener.local_addr().unwrap().port();
    drop(placeholder_listener);

    let work_dir = temp.path().join("work");
    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{placeholder_port}"),
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: work_dir.clone(),
        ..Default::default()
    })
    .unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    let started = client
        .start_transform_session(resume_request(&origin))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !pass2_pid_file.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let pid: u32 = std::fs::read_to_string(&pass2_pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(Path::new(&format!("/proc/{pid}")).exists());

    // Progressive snapshot still serves Pass 1 cues while Pass 2 is active.
    let ass_url = started.embedded_subtitles[0]
        .url
        .as_deref()
        .unwrap()
        .replacen(
            &format!("http://127.0.0.1:{placeholder_port}"),
            &worker_base,
            1,
        );
    let resp = http
        .get(&ass_url)
        .header("X-Suyori-Subtitle-Progressive", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("x-suyori-subtitle-complete").unwrap(),
        "false"
    );
    assert!(resp.text().await.unwrap().contains("Resume cue"));

    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    assert!(std::fs::read_dir(&work_dir).unwrap().next().is_none());

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}

#[tokio::test]
async fn pass2_failure_gracefully_publishes_pass1_resume_window() {
    let temp = tempfile::tempdir().unwrap();
    let (origin, origin_task) = start_origin().await;
    let ffprobe_shim = temp.path().join("ffprobe");
    let ffmpeg_shim = temp.path().join("ffmpeg");
    let pass2_pid_file = temp.path().join("pass2.pid");
    write_ffprobe_shim(&ffprobe_shim);
    write_two_pass_ffmpeg_shim(&ffmpeg_shim, &pass2_pid_file, true);

    let placeholder_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let placeholder_port = placeholder_listener.local_addr().unwrap().port();
    drop(placeholder_listener);

    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{placeholder_port}"),
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    })
    .unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    let started = client
        .start_transform_session(resume_request(&origin))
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
    let resp = http.get(&ass_url).send().await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("x-suyori-subtitle-complete").unwrap(),
        "true"
    );
    assert!(resp.text().await.unwrap().contains("Resume cue"));

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}
