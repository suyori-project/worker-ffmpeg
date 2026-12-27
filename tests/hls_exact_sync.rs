//! Real-FFmpeg verification of exact-boundary VOD HLS synchronization across
//! variable-GOP B-frame (`-bf 3`) MKV and MP4 inputs for `LOSSLESS_REMUX`,
//! `AUDIO_TRANSCODE`, and `VIDEO_TRANSCODE` on `t=0`, mid-episode resume,
//! forward/backward seeks, cross-generation `init.mp4` reuse, and final
//! single-segment seeks.
use std::path::PathBuf;
use std::process::Command as StdCommand;
use std::sync::Arc;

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

const MAX_SYNC_DRIFT_SECS: f64 = 0.100;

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

fn run_ffmpeg(args: &[&str]) {
    let out = StdCommand::new("ffmpeg")
        .args(args)
        .output()
        .expect("ffmpeg must execute");
    assert!(
        out.status.success(),
        "ffmpeg failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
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
                        if start > end || end >= total {
                            return Response::builder()
                                .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                .body(Body::empty())
                                .unwrap();
                        }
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

/// Parse cumulative segment start boundaries from a VOD `index.m3u8` playlist.
fn parse_playlist_boundaries(m3u8: &str) -> Vec<f64> {
    let mut boundaries = vec![0.0];
    let mut cursor = 0.0;
    for line in m3u8.lines() {
        if let Some(rest) = line.strip_prefix("#EXTINF:")
            && let Some(num) = rest.split(',').next()
            && let Ok(dur) = num.parse::<f64>()
        {
            cursor += dur;
            boundaries.push(cursor);
        }
    }
    boundaries
}

/// Probe concatenated `init.mp4 + seg_XXXXX.m4s`, returning `(video_start, audio_start, first_video_pts)`.
fn probe_segment_timing(init_bytes: &[u8], seg_bytes: &[u8]) -> (f64, f64, f64) {
    let mut combined = Vec::with_capacity(init_bytes.len() + seg_bytes.len());
    combined.extend_from_slice(init_bytes);
    combined.extend_from_slice(seg_bytes);
    let mut child = StdCommand::new("ffprobe")
        .args([
            "-v",
            "error",
            "-f",
            "mp4",
            "-show_entries",
            "stream=codec_type,start_time:frame=media_type,pts_time",
            "-read_intervals",
            "%+#8",
            "-of",
            "json",
            "pipe:0",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    {
        use std::io::Write;
        let mut stdin = child.stdin.take().unwrap();
        let _ = stdin.write_all(&combined);
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "ffprobe failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let streams = parsed["streams"].as_array().unwrap();
    let video_start: f64 =
        streams.iter().find(|s| s["codec_type"] == "video").unwrap()["start_time"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
    let audio_start: f64 =
        streams.iter().find(|s| s["codec_type"] == "audio").unwrap()["start_time"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
    let first_video_pts: f64 = parsed["frames"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|f| f["media_type"] == "video")
        .filter_map(|f| f["pts_time"].as_str()?.parse::<f64>().ok())
        .reduce(f64::min)
        .unwrap();
    (video_start, audio_start, first_video_pts)
}

fn assert_segment_aligned(
    label: &str,
    idx: usize,
    expected_start: f64,
    init_bytes: &[u8],
    seg_bytes: &[u8],
) {
    let (v_start, a_start, first_pts) = probe_segment_timing(init_bytes, seg_bytes);
    assert!(
        (v_start - expected_start).abs() <= MAX_SYNC_DRIFT_SECS,
        "{label} seg_{idx:05}: video start_time {v_start:.4}s drifted >100ms from playlist boundary {expected_start:.4}s"
    );
    assert!(
        (first_pts - expected_start).abs() <= MAX_SYNC_DRIFT_SECS,
        "{label} seg_{idx:05}: first video frame PTS {first_pts:.4}s drifted >100ms from playlist boundary {expected_start:.4}s"
    );
    assert!(
        (a_start - expected_start).abs() <= MAX_SYNC_DRIFT_SECS,
        "{label} seg_{idx:05}: audio start_time {a_start:.4}s drifted >100ms from playlist boundary {expected_start:.4}s"
    );
    assert!(
        (v_start - a_start).abs() <= MAX_SYNC_DRIFT_SECS,
        "{label} seg_{idx:05}: A/V desync video={v_start:.4}s audio={a_start:.4}s"
    );
}

#[tokio::test]
async fn real_ffmpeg_variable_gop_bframe_exact_hls_sync_across_all_modes_and_seeks() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real-ffmpeg exact HLS sync test: ffmpeg/ffprobe unavailable");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();

    // 100 KiB valid TTF header attachment (>64 KiB opening window!) to exercise
    // large-attachment MKV Cues discovery alongside variable-GOP B-frame seeking.
    let big_font = media_dir.join("large.ttf");
    let mut ttf = vec![0x00, 0x01, 0x00, 0x00];
    ttf.resize(100 << 10, 0x22);
    std::fs::write(&big_font, &ttf).unwrap();

    // Variable-GOP 30s H.264 (`-bf 3`) + AAC MKV with non-uniform keyframes:
    // 0.0, 7.5, 14.0, 22.5 -> 4 segments (last segment 22.5..30.0).
    let mkv_aac = media_dir.join("vargop_b3_aac.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=duration=30:size=320x180:rate=24",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=30",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-bf",
        "3",
        "-force_key_frames",
        "0,7.5,14.0,22.5",
        "-x264-params",
        "scenecut=0:keyint=500:min-keyint=1",
        "-c:a",
        "aac",
        "-b:a",
        "96k",
        "-attach",
        big_font.to_str().unwrap(),
        "-metadata:s:t:0",
        "mimetype=font/ttf",
        "-metadata:s:t:0",
        "filename=large.ttf",
        mkv_aac.to_str().unwrap(),
    ]);

    // Variable-GOP B-frame MKV with Opus audio (triggers AUDIO_TRANSCODE).
    let mkv_opus = media_dir.join("vargop_b3_opus.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-i",
        mkv_aac.to_str().unwrap(),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0",
        "-c:v",
        "copy",
        "-c:a",
        "libopus",
        "-b:a",
        "64k",
        mkv_opus.to_str().unwrap(),
    ]);

    // Variable-GOP B-frame MP4 (faststart moov with stss/stts).
    let mp4_aac = media_dir.join("vargop_b3.mp4");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-i",
        mkv_aac.to_str().unwrap(),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0",
        "-c",
        "copy",
        "-movflags",
        "+faststart",
        mp4_aac.to_str().unwrap(),
    ]);

    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;
    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let fake_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{fake_port}"),
        media_relay_origin: origin.clone(),
        max_concurrent_sessions: 2,
        work_dir: temp.path().join("work"),
        ..Default::default()
    })
    .unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();
    let rewrite =
        |url: &str| url.replacen(&format!("http://127.0.0.1:{fake_port}"), &worker_base, 1);

    let limits = TransformPolicyLimits {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: true,
        preserve_ass_subtitles: true,
        preserve_hdr_metadata: true,
        ..Default::default()
    };

    let cases: Vec<(&str, &str, &str, &str, DeliveryMode, u32, f64)> = vec![
        (
            "mkv-lossless-t0",
            "vargop_b3_aac.mkv",
            "mkv",
            "aac",
            DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            1080,
            0.0,
        ),
        (
            "mkv-lossless-resume",
            "vargop_b3_aac.mkv",
            "mkv",
            "aac",
            DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            1080,
            15.0,
        ),
        (
            "mp4-lossless-t0",
            "vargop_b3.mp4",
            "mp4",
            "aac",
            DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            1080,
            0.0,
        ),
        (
            "mkv-audio-transcode-t0",
            "vargop_b3_opus.mkv",
            "mkv",
            "opus",
            DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
            1080,
            0.0,
        ),
        (
            "mkv-audio-transcode-resume",
            "vargop_b3_opus.mkv",
            "mkv",
            "opus",
            DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
            1080,
            15.0,
        ),
        (
            "mkv-video-transcode-t0",
            "vargop_b3_aac.mkv",
            "mkv",
            "aac",
            DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
            120,
            0.0,
        ),
        (
            "mp4-video-transcode-resume",
            "vargop_b3.mp4",
            "mp4",
            "aac",
            DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
            120,
            13.0,
        ),
    ];

    for (label, file, container, audio_codec, expected_mode, max_height, start_pos) in cases {
        let started = client
            .start_transform_session(StartTransformSessionRequest {
                start_position_seconds: start_pos,
                source_stream: MessageField::some(MediaStreamDescriptor {
                    stream_url: format!("{origin}/media/{file}"),
                    container: container.into(),
                    video_codec: "h264".into(),
                    audio_codec: audio_codec.into(),
                    hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                    width: 320,
                    height: 180,
                    supports_byte_range: true,
                    ..Default::default()
                }),
                client: MessageField::some(ClientCapabilities {
                    client_id: "web-hls".into(),
                    platform: "web".into(),
                    player_engine: "html5-video".into(),
                    direct_containers: vec!["hls".into()],
                    video_codecs: vec!["h264".into()],
                    audio_codecs: vec!["aac".into()],
                    subtitle_formats: vec!["ass".into()],
                    max_bit_depth: 8,
                    max_height,
                    max_audio_channels: 2,
                    ..Default::default()
                }),
                limits: MessageField::some(limits.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_view()
            .to_owned_message();
        assert_eq!(
            started.active_mode.as_known(),
            Some(expected_mode),
            "{label}"
        );

        let m3u8_url = rewrite(&started.playlist_or_stream_url);
        let base_url = m3u8_url.trim_end_matches("index.m3u8");
        let m3u8 = http
            .get(&m3u8_url)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let boundaries = parse_playlist_boundaries(&m3u8);
        let seg_count = boundaries.len() - 1;
        assert!(
            seg_count >= 4,
            "{label}: expected >=4 segments, got {boundaries:?}"
        );

        if expected_mode != DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE {
            // Must have parsed exact variable-GOP keyframes (not fallen back to uniform 6s!).
            assert!(
                (boundaries[1] - 7.5).abs() < 0.05 && (boundaries[2] - 14.0).abs() < 0.05,
                "{label}: expected variable-GOP boundaries [0, 7.5, 14.0, 22.5, 30.0], got {boundaries:?}"
            );
        }

        let init_bytes = http
            .get(format!("{base_url}init.mp4"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();

        // Exercise final single segment, mid-stream seek, backward seek to seg 0 (cross-gen init!),
        // and forward seek to seg 1.
        let last_idx = seg_count - 1;
        let probe_order = [last_idx, 2, 0, 1];
        for idx in probe_order {
            let resp = http
                .get(format!("{base_url}seg_{idx:05}.m4s"))
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{label} seg_{idx:05}");
            let seg_bytes = resp.bytes().await.unwrap();
            assert_segment_aligned(label, idx, boundaries[idx], &init_bytes, &seg_bytes);
        }

        // Canonical init.mp4 must stay unchanged across all seek generations.
        let init_after = http
            .get(format!("{base_url}init.mp4"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        assert_eq!(init_bytes, init_after, "{label}: init.mp4 mutated");

        client
            .stop_transform_session(StopTransformSessionRequest {
                transform_session_id: started.transform_session_id,
                ..Default::default()
            })
            .await
            .unwrap();
    }

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}

/// Parse ISO-BMFF child boxes in a slice, returning `(box_type, payload)` pairs.
fn parse_bmff_children(data: &[u8]) -> Vec<([u8; 4], &[u8])> {
    let mut out = Vec::new();
    let mut offset = 0usize;
    while offset + 8 <= data.len() {
        let size32 = u32::from_be_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ]);
        let kind = [
            data[offset + 4],
            data[offset + 5],
            data[offset + 6],
            data[offset + 7],
        ];
        let (total, mut hdr) = match size32 {
            0 => (data.len() - offset, 8usize),
            1 => {
                assert!(offset + 16 <= data.len(), "truncated 64-bit box header");
                let size64 = u64::from_be_bytes(data[offset + 8..offset + 16].try_into().unwrap());
                (usize::try_from(size64).unwrap(), 16usize)
            }
            n => (usize::try_from(n).unwrap(), 8usize),
        };
        if kind == *b"uuid" {
            hdr += 16;
        }
        assert!(
            total >= hdr && offset + total <= data.len(),
            "invalid box bounds"
        );
        out.push((kind, &data[offset + hdr..offset + total]));
        offset += total;
    }
    out
}

/// Extract `(track_id, base_media_decode_time)` from every `moof -> traf -> (tfhd, tfdt)`.
fn extract_segment_tfdts(seg_bytes: &[u8]) -> Vec<(u32, u64)> {
    let mut tfdts = Vec::new();
    for (kind, payload) in parse_bmff_children(seg_bytes) {
        if kind != *b"moof" {
            continue;
        }
        for (moof_child, traf_payload) in parse_bmff_children(payload) {
            if moof_child != *b"traf" {
                continue;
            }
            let mut track_id = None;
            let mut tfdt = None;
            for (traf_child, child_payload) in parse_bmff_children(traf_payload) {
                if traf_child == *b"tfhd" && child_payload.len() >= 8 {
                    track_id = Some(u32::from_be_bytes(child_payload[4..8].try_into().unwrap()));
                } else if traf_child == *b"tfdt" && !child_payload.is_empty() {
                    let version = child_payload[0];
                    let val = match version {
                        0 if child_payload.len() >= 8 => {
                            u64::from(u32::from_be_bytes(child_payload[4..8].try_into().unwrap()))
                        }
                        1 if child_payload.len() >= 12 => {
                            u64::from_be_bytes(child_payload[4..12].try_into().unwrap())
                        }
                        _ => panic!(
                            "unexpected tfdt version={version} len={}",
                            child_payload.len()
                        ),
                    };
                    tfdt = Some(val);
                }
            }
            if let (Some(tid), Some(val)) = (track_id, tfdt) {
                tfdts.push((tid, val));
            }
        }
    }
    tfdts
}

#[tokio::test]
async fn real_ffmpeg_gen0_audio_transcode_has_strictly_non_negative_tfdt_on_both_tracks() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real-ffmpeg gen_0 tfdt test: ffmpeg/ffprobe unavailable");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();

    // 16s H.264 (-bf 3) + Opus MKV so gen_0 runs AUDIO_TRANSCODE (video copy + AAC).
    let mkv_opus = media_dir.join("gen0_opus.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=duration=16:size=320x180:rate=24",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:sample_rate=48000:duration=16",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-bf",
        "3",
        "-g",
        "48",
        "-keyint_min",
        "48",
        "-sc_threshold",
        "0",
        "-c:a",
        "libopus",
        "-b:a",
        "64k",
        mkv_opus.to_str().unwrap(),
    ]);

    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;
    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let fake_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{fake_port}"),
        media_relay_origin: origin.clone(),
        max_concurrent_sessions: 2,
        work_dir: temp.path().join("work"),
        ..Default::default()
    })
    .unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();
    let rewrite =
        |url: &str| url.replacen(&format!("http://127.0.0.1:{fake_port}"), &worker_base, 1);

    let limits = TransformPolicyLimits {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: true,
        preserve_ass_subtitles: true,
        preserve_hdr_metadata: true,
        ..Default::default()
    };

    for (label, expected_mode, max_height) in [
        (
            "audio-transcode-gen0",
            DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
            1080u32,
        ),
        (
            "video-transcode-gen0",
            DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
            120u32,
        ),
    ] {
        let started = client
            .start_transform_session(StartTransformSessionRequest {
                start_position_seconds: 0.0,
                source_stream: MessageField::some(MediaStreamDescriptor {
                    stream_url: format!("{origin}/media/gen0_opus.mkv"),
                    container: "mkv".into(),
                    video_codec: "h264".into(),
                    audio_codec: "opus".into(),
                    hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
                    width: 320,
                    height: 180,
                    supports_byte_range: true,
                    ..Default::default()
                }),
                client: MessageField::some(ClientCapabilities {
                    client_id: "web-hls".into(),
                    platform: "web".into(),
                    player_engine: "hlsjs".into(),
                    direct_containers: vec!["hls".into()],
                    video_codecs: vec!["h264".into()],
                    audio_codecs: vec!["aac".into()],
                    subtitle_formats: vec!["ass".into()],
                    max_bit_depth: 8,
                    max_height,
                    max_audio_channels: 2,
                    ..Default::default()
                }),
                limits: MessageField::some(limits.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_view()
            .to_owned_message();
        assert_eq!(
            started.active_mode.as_known(),
            Some(expected_mode),
            "{label}"
        );

        let m3u8_url = rewrite(&started.playlist_or_stream_url);
        let base_url = m3u8_url.trim_end_matches("index.m3u8");
        let m3u8 = http
            .get(&m3u8_url)
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let boundaries = parse_playlist_boundaries(&m3u8);
        let init_bytes = http
            .get(format!("{base_url}init.mp4"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let seg0_bytes = http
            .get(format!("{base_url}seg_00000.m4s"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();

        let tfdts = extract_segment_tfdts(&seg0_bytes);
        let track_ids: std::collections::HashSet<u32> = tfdts.iter().map(|(tid, _)| *tid).collect();
        assert!(
            track_ids.len() >= 2,
            "{label}: expected tfdt boxes for both video and audio tracks, got {tfdts:?}"
        );
        for &(track_id, tfdt) in &tfdts {
            assert!(
                tfdt < (1u64 << 63),
                "{label}: wrapped/negative tfdt on track {track_id}: {tfdt} (all={tfdts:?})"
            );
        }

        // Verify exact A/V alignment on gen_0 (seg 0) and a seek generation (seg 2).
        let (v_start, a_start, _first_pts) = probe_segment_timing(&init_bytes, &seg0_bytes);
        assert!(
            a_start >= 0.0,
            "{label}: expected non-negative audio start_time on seg_00000, got {a_start}"
        );
        assert_segment_aligned(label, 0, boundaries[0], &init_bytes, &seg0_bytes);
        assert!(
            (v_start - a_start).abs() <= MAX_SYNC_DRIFT_SECS,
            "{label}: seg_00000 A/V drift video={v_start} audio={a_start}"
        );

        let seg2_bytes = http
            .get(format!("{base_url}seg_00002.m4s"))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let seg2_tfdts = extract_segment_tfdts(&seg2_bytes);
        assert!(
            seg2_tfdts
                .iter()
                .map(|(tid, _)| *tid)
                .collect::<std::collections::HashSet<_>>()
                .len()
                >= 2,
            "{label}: expected tfdt boxes for both video and audio tracks on seg_00002"
        );
        for &(track_id, tfdt) in &seg2_tfdts {
            assert!(
                tfdt < (1u64 << 63),
                "{label}: wrapped/negative tfdt on seg_00002 track {track_id}: {tfdt}"
            );
        }
        let (v2_start, a2_start, _v2_pts) = probe_segment_timing(&init_bytes, &seg2_bytes);
        assert!(
            (v2_start - boundaries[2]).abs() <= MAX_SYNC_DRIFT_SECS,
            "{label}: seg_00002 video start {v2_start:.4}s drifted from boundary {:.4}s",
            boundaries[2]
        );
        assert!(
            (a2_start - boundaries[2]).abs() <= MAX_SYNC_DRIFT_SECS,
            "{label}: seg_00002 audio start {a2_start:.4}s drifted from boundary {:.4}s",
            boundaries[2]
        );

        client
            .stop_transform_session(StopTransformSessionRequest {
                transform_session_id: started.transform_session_id,
                ..Default::default()
            })
            .await
            .unwrap();
    }

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}
