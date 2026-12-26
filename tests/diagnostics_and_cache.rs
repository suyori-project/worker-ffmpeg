//! Integration tests for bounded probe reuse, configurable font budgets,
//! and sanitized structured rejection logging over ConnectRPC.
//!
//! Uses self-contained Python `ffprobe`/`ffmpeg` shims inside a temporary
//! directory so these tests execute deterministically in CI jobs that do not
//! install system media binaries. Real media decoding and container-level
//! verification run in `tests/container.py` + `tests/reliability.py`.
use std::io::Write;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::{Arc, Mutex};

use http::Uri;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{ConnectRpcService, ErrorCode, Protocol};
use suyori_contracts::suyori::common::v1::{ClientCapabilities, DeliveryMode, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, PlaybackTransformPluginServiceClient, ProbeMediaRequest,
    StartTransformSessionRequest, StopTransformSessionRequest, TransformPolicyLimits,
};
use suyori_plugin_sdk::axum::{
    Router,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::get,
};
use suyori_worker_ffmpeg::{WorkerFfmpegConfig, WorkerFfmpegPlugin};
use tokio::net::TcpListener;
use tracing_subscriber::fmt::MakeWriter;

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

#[derive(Clone, Default)]
struct SharedLogBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedLogBuffer {
    fn contents(&self) -> String {
        let guard = self.0.lock().expect("log mutex");
        String::from_utf8_lossy(&guard).into_owned()
    }
}

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl Write for LogWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let mut guard = self.0.lock().expect("log mutex");
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for SharedLogBuffer {
    type Writer = LogWriter;
    fn make_writer(&'a self) -> Self::Writer {
        LogWriter(Arc::clone(&self.0))
    }
}

async fn start_range_server(payload: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = Arc::new(payload);
    let router = Router::new()
        .route(
            "/media/ep1.mkv",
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
                            .body(suyori_plugin_sdk::axum::body::Body::from(slice))
                            .unwrap();
                    }
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(header::ACCEPT_RANGES, "bytes")
                        .header(header::CONTENT_LENGTH, total)
                        .body(suyori_plugin_sdk::axum::body::Body::from((*bytes).clone()))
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

fn write_exec(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

fn write_ffprobe_shim(shim_path: &Path, log_path: &Path, mode_path: &Path) {
    let script = format!(
        r#"#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
if "-version" in args:
    print("ffprobe version test")
    sys.exit(0)
is_inspect = "-print_format" in args
is_source = (not is_inspect) and any(a.startswith("http://127.0.0.1:") for a in args)
with open({log_path:?}, "a", encoding="utf-8") as fh:
    if is_inspect:
        fh.write("inspect\n")
    elif is_source:
        fh.write("source\n")
    else:
        fh.write("output\n")
mode = ""
try:
    mode = open({mode_path:?}, encoding="utf-8").read().strip()
except FileNotFoundError:
    pass
video = {{"index": 0, "codec_type": "video", "codec_name": "h264", "width": 160, "height": 90, "pix_fmt": "yuv420p"}}
if mode == "incomplete_inspect" and is_inspect:
    video.pop("pix_fmt", None)
data = {{
    "format": {{"format_name": "matroska,webm", "duration": "2.0"}},
    "streams": [
        video,
        {{"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}},
    ],
    "packets": [{{"stream_index": 0, "size": "512"}}],
}}
sys.stdout.write(json.dumps(data))
"#
    );
    write_exec(shim_path, &script);
}

fn write_ffmpeg_shim(shim_path: &Path) {
    let script = r#"#!/usr/bin/env python3
import pathlib, sys
args = sys.argv[1:]
if "-version" in args or "-f" in args and "null" in args:
    sys.exit(0)
out = pathlib.Path(args[-1])
out.parent.mkdir(parents=True, exist_ok=True)
out.write_bytes(b"ftyp-synthetic-output")
"#;
    write_exec(shim_path, script);
}

fn source_descriptor(
    origin: &str,
    query: &str,
    size_bytes: u64,
    hdr_value: &str,
) -> MediaStreamDescriptor {
    let mut desc = MediaStreamDescriptor {
        session_id: "src-1".into(),
        delivery_mode: EnumValue::from(DeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
        stream_url: format!("{origin}/media/ep1.mkv{query}"),
        container: "mkv".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
        width: 160,
        height: 90,
        size_bytes,
        supports_byte_range: true,
        ..Default::default()
    };
    desc.required_headers
        .insert("X-Test-Header".into(), hdr_value.into());
    desc
}

fn html5_client(max_bit_depth: u32) -> ClientCapabilities {
    ClientCapabilities {
        client_id: "web-1".into(),
        platform: "web".into(),
        player_engine: "html5-video".into(),
        direct_containers: vec!["mp4".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into()],
        subtitle_formats: vec!["ass".into()],
        max_bit_depth,
        max_height: 1080,
        max_audio_channels: 2,
        ..Default::default()
    }
}

fn read_probe_events(log_path: &Path) -> Vec<String> {
    std::fs::read_to_string(log_path)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn probe_media_reuses_complete_probe_and_falls_back_when_incomplete_or_mismatched() {
    let temp = tempfile::tempdir().unwrap();
    let sample_bytes = vec![0x1a, 0x45, 0xdf, 0xa3]
        .into_iter()
        .chain(std::iter::repeat_n(0u8, 8192))
        .collect::<Vec<_>>();
    let sample_len = sample_bytes.len() as u64;
    let (origin, server) = start_range_server(sample_bytes).await;

    let probe_log = temp.path().join("probes.log");
    let mode_file = temp.path().join("mode.txt");
    let ffprobe_shim = temp.path().join("ffprobe-shim");
    let ffmpeg_shim = temp.path().join("ffmpeg-shim");
    write_ffprobe_shim(&ffprobe_shim, &probe_log, &mode_file);
    write_ffmpeg_shim(&ffmpeg_shim);

    let cfg = WorkerFfmpegConfig {
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let client = test_client(worker.server().into_router());

    // 1. Complete ProbeMedia followed by StartTransformSession with rotated query string -> single source probe.
    let _ = client
        .probe_media(ProbeMediaRequest {
            source_stream: MessageField::some(source_descriptor(
                &origin, "?v=1", sample_len, "hdr-one",
            )),
            ..Default::default()
        })
        .await
        .unwrap();
    let started = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(source_descriptor(
                &origin, "?v=2", sample_len, "hdr-one",
            )),
            client: MessageField::some(html5_client(8)),
            limits: MessageField::some(TransformPolicyLimits {
                allow_lossless_remux: true,
                allow_audio_transcode: true,
                allow_video_transcode: false,
                preserve_ass_subtitles: true,
                preserve_hdr_metadata: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let events_hit = read_probe_events(&probe_log);
    assert_eq!(
        events_hit
            .iter()
            .filter(|e| e.as_str() == "inspect")
            .count(),
        1,
        "expected exactly one inspect probe: {events_hit:?}"
    );
    assert_eq!(
        events_hit.iter().filter(|e| e.as_str() == "source").count(),
        0,
        "expected zero duplicate Probe::source calls on cache hit: {events_hit:?}"
    );
    let _ = client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await;

    // 2. Different header value -> cache miss -> falls back to Probe::source.
    std::fs::remove_file(&probe_log).ok();
    let started_miss = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(source_descriptor(
                &origin, "?v=3", sample_len, "hdr-two",
            )),
            client: MessageField::some(html5_client(8)),
            limits: MessageField::some(TransformPolicyLimits {
                allow_lossless_remux: true,
                allow_audio_transcode: true,
                allow_video_transcode: false,
                preserve_ass_subtitles: true,
                preserve_hdr_metadata: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let events_miss = read_probe_events(&probe_log);
    assert_eq!(
        events_miss
            .iter()
            .filter(|e| e.as_str() == "source")
            .count(),
        1,
        "expected fallback Probe::source on header mismatch: {events_miss:?}"
    );
    let _ = client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started_miss.transform_session_id,
            ..Default::default()
        })
        .await;

    // 3. Incomplete ProbeMedia (missing bit depth) -> NOT reused -> falls back to Probe::source.
    std::fs::remove_file(&probe_log).ok();
    std::fs::write(&mode_file, "incomplete_inspect").unwrap();
    let _ = client
        .probe_media(ProbeMediaRequest {
            source_stream: MessageField::some(source_descriptor(
                &origin,
                "?inc=1",
                sample_len,
                "hdr-three",
            )),
            ..Default::default()
        })
        .await
        .unwrap();
    let started_inc = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(source_descriptor(
                &origin,
                "?inc=2",
                sample_len,
                "hdr-three",
            )),
            client: MessageField::some(html5_client(8)),
            limits: MessageField::some(TransformPolicyLimits {
                allow_lossless_remux: true,
                allow_audio_transcode: true,
                allow_video_transcode: false,
                preserve_ass_subtitles: true,
                preserve_hdr_metadata: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let events_inc = read_probe_events(&probe_log);
    assert_eq!(
        events_inc
            .iter()
            .filter(|e| e.as_str() == "inspect")
            .count(),
        1
    );
    assert_eq!(
        events_inc.iter().filter(|e| e.as_str() == "source").count(),
        1,
        "expected fallback Probe::source when cached probe was incomplete: {events_inc:?}"
    );
    let _ = client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started_inc.transform_session_id,
            ..Default::default()
        })
        .await;

    worker.shutdown().await;
    server.abort();
}

#[tokio::test]
async fn structured_rejection_logs_never_leak_urls_tokens_or_headers() {
    let buffer = SharedLogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .with_writer(buffer.clone())
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let temp = tempfile::tempdir().unwrap();
    let sample_bytes = vec![0x1a, 0x45, 0xdf, 0xa3]
        .into_iter()
        .chain(std::iter::repeat_n(0u8, 8192))
        .collect::<Vec<_>>();
    let sample_len = sample_bytes.len() as u64;
    let (origin, server) = start_range_server(sample_bytes).await;

    let probe_log = temp.path().join("probes.log");
    let mode_file = temp.path().join("mode.txt");
    let ffprobe_shim = temp.path().join("ffprobe-shim");
    let ffmpeg_shim = temp.path().join("ffmpeg-shim");
    write_ffprobe_shim(&ffprobe_shim, &probe_log, &mode_file);
    write_ffmpeg_shim(&ffmpeg_shim);

    let cfg = WorkerFfmpegConfig {
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let client = test_client(worker.server().into_router());

    let query_marker = "private_query_marker_999";
    let header_marker = "private_header_marker_888";
    let mut bad_source = source_descriptor(
        "https://disallowed.example.invalid",
        &format!("?q={query_marker}"),
        sample_len,
        header_marker,
    );
    bad_source.stream_url = format!("https://disallowed.example.invalid/private?q={query_marker}");
    let err = client
        .probe_media(ProbeMediaRequest {
            source_stream: MessageField::some(bad_source),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);

    let policy_err = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(source_descriptor(
                &origin,
                &format!("?q={query_marker}"),
                sample_len,
                header_marker,
            )),
            client: MessageField::some(html5_client(4)),
            limits: MessageField::some(TransformPolicyLimits {
                allow_lossless_remux: true,
                allow_audio_transcode: true,
                allow_video_transcode: false,
                preserve_ass_subtitles: true,
                preserve_hdr_metadata: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(policy_err.code, ErrorCode::FailedPrecondition);
    assert!(
        policy_err
            .message
            .as_deref()
            .unwrap_or_default()
            .contains("bit-depth"),
        "expected actionable bit-depth rejection: {policy_err:?}"
    );

    let logs = buffer.contents();
    assert!(logs.contains("probe_media rejected"), "logs: {logs}");
    assert!(
        logs.contains("start_transform_session rejected"),
        "logs: {logs}"
    );
    assert!(logs.contains("policy_rejection"), "logs: {logs}");
    assert!(!logs.contains(query_marker), "leaked query in logs: {logs}");
    assert!(
        !logs.contains(header_marker),
        "leaked header in logs: {logs}"
    );
    assert!(
        !logs.contains("disallowed.example.invalid"),
        "leaked URL in logs: {logs}"
    );
    assert!(
        !logs.contains(&origin),
        "leaked relay origin in logs: {logs}"
    );

    worker.shutdown().await;
    server.abort();
}
