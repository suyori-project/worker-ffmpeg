//! End-to-end real-FFmpeg verification of RFC 8216 multi-audio VOD HLS master
//! playlists, lazy per-track audio runners, shared single-slot concurrency,
//! track switching, exact seek alignment on both audio transcode and lossless
//! remux, uniform audio codec planning, and single-audio backwards compatibility.
use std::path::PathBuf;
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

const MAX_SYNC_DRIFT_SECS: f64 = 0.120;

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

async fn fetch_ok_with_retry(
    http: &reqwest::Client,
    url: impl AsRef<str>,
) -> (Vec<u8>, Option<String>) {
    let url = url.as_ref();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let resp = http.get(url).send().await.unwrap();
        if resp.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(150)).await;
            continue;
        }
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "unexpected status for {url}"
        );
        let content_type = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let bytes = resp.bytes().await.unwrap().to_vec();
        assert!(!bytes.is_empty(), "empty body for {url}");
        return (bytes, content_type);
    }
}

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

fn probe_elementary_fmp4(init_bytes: &[u8], seg_bytes: &[u8]) -> serde_json::Value {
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
            "stream=codec_type,codec_name,channels,start_time:packet=codec_type,pts_time",
            "-read_intervals",
            "%+#6",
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
    serde_json::from_slice(&out.stdout).unwrap()
}

fn find_session_dir(work_dir: &std::path::Path) -> PathBuf {
    std::fs::read_dir(work_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| {
            p.is_dir()
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("transform-"))
        })
        .expect("expected active session scratch directory")
}

fn hls_client(audio_codecs: &[&str]) -> ClientCapabilities {
    ClientCapabilities {
        client_id: "web-hls-multi".into(),
        platform: "web".into(),
        player_engine: "html5-video".into(),
        direct_containers: vec!["hls".into(), "mp4".into()],
        video_codecs: vec!["h264".into(), "hevc".into()],
        audio_codecs: audio_codecs.iter().map(|s| (*s).to_owned()).collect(),
        hdr_profiles: vec![EnumValue::from(HdrProfile::HDR_PROFILE_SDR)],
        max_bit_depth: 8,
        max_height: 1080,
        max_audio_channels: 2,
        ..Default::default()
    }
}

fn start_request(
    origin: &str,
    filename: &str,
    audio_codec: &str,
    client: ClientCapabilities,
    allow_audio_transcode: bool,
) -> StartTransformSessionRequest {
    StartTransformSessionRequest {
        source_stream: MessageField::some(MediaStreamDescriptor {
            stream_url: format!("{origin}/media/{filename}"),
            container: "mkv".into(),
            video_codec: "h264".into(),
            audio_codec: audio_codec.into(),
            width: 320,
            height: 180,
            hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
            supports_byte_range: true,
            ..Default::default()
        }),
        client: MessageField::some(client),
        limits: MessageField::some(TransformPolicyLimits {
            allow_lossless_remux: true,
            allow_audio_transcode,
            allow_video_transcode: true,
            preserve_ass_subtitles: false,
            preserve_hdr_metadata: false,
            ..Default::default()
        }),
        start_position_seconds: 0.0,
        ..Default::default()
    }
}

#[tokio::test]
async fn real_ffmpeg_multi_audio_opus_transcode_single_slot_lazy_switch_and_seek() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real_ffmpeg test: ffmpeg/ffprobe not in PATH");
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    let work_dir = temp.path().join("work");
    std::fs::create_dir_all(&media_dir).unwrap();

    // Dual-audio 16s Opus MKV: track 0 = English Dub (default), track 1 = Japanese Original.
    let mkv_path = media_dir.join("dual-opus.mkv");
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
        "sine=frequency=440:duration=16",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=880:duration=16",
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-map",
        "2:a:0",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-g",
        "48",
        "-keyint_min",
        "48",
        "-sc_threshold",
        "0",
        "-c:a:0",
        "libopus",
        "-ac:a:0",
        "2",
        "-b:a:0",
        "96k",
        "-c:a:1",
        "libopus",
        "-ac:a:1",
        "2",
        "-b:a:1",
        "96k",
        "-metadata:s:a:0",
        "language=eng",
        "-metadata:s:a:0",
        "title=English Dub",
        "-metadata:s:a:1",
        "language=jpn",
        "-metadata:s:a:1",
        "title=Original",
        "-disposition:a:0",
        "default",
        "-disposition:a:1",
        "0",
        mkv_path.to_str().unwrap(),
    ]);

    let (origin, _origin_task) = start_file_server(Arc::new(media_dir)).await;
    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        media_relay_origin: origin.clone(),
        public_base_url: "http://127.0.0.1:0".into(),
        work_dir: work_dir.clone(),
        max_concurrent_sessions: 1,
        ..Default::default()
    })
    .unwrap();
    let (worker_base, _worker_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    let resp = client
        .start_transform_session(start_request(
            &origin,
            "dual-opus.mkv",
            "opus",
            hls_client(&["aac"]),
            true,
        ))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();

    assert_eq!(
        resp.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE)
    );
    let out = resp.output_stream.as_option().unwrap();
    assert_eq!(out.container, "hls");
    assert_eq!(out.video_codec, "h264");
    assert_eq!(out.audio_codec, "aac");
    assert_eq!((out.width, out.height), (320, 180));

    let rel_path = resp
        .playlist_or_stream_url
        .strip_prefix("http://127.0.0.1:0")
        .unwrap();
    assert!(rel_path.ends_with("/index.m3u8"));
    let session_base = format!(
        "{worker_base}{}",
        rel_path.strip_suffix("/index.m3u8").unwrap()
    );

    // 1. Verify RFC 8216 Master Playlist.
    let (master_bytes, master_mime) =
        fetch_ok_with_retry(&http, &format!("{session_base}/index.m3u8")).await;
    assert_eq!(
        master_mime.as_deref(),
        Some("application/vnd.apple.mpegurl")
    );
    let master = String::from_utf8(master_bytes).unwrap();
    assert!(master.starts_with("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n"));
    assert!(master.contains(
        "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"English Dub\",LANGUAGE=\"en\",CHANNELS=\"2\",DEFAULT=YES,AUTOSELECT=YES,URI=\"audio_0.m3u8\""
    ));
    assert!(master.contains(
        "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Japanese · Original\",LANGUAGE=\"ja\",CHANNELS=\"2\",DEFAULT=NO,AUTOSELECT=YES,URI=\"audio_1.m3u8\""
    ));
    assert!(master.contains("RESOLUTION=320x180,AUDIO=\"audio\"\nvideo.m3u8\n"));
    assert!(!master.contains("CODECS="));

    // Legacy single-audio paths and out-of-range tracks must return 404.
    for bogus in [
        "init.mp4",
        "seg_00000.m4s",
        "audio_2.m3u8",
        "init_a2.mp4",
        "seg_a2_00000.m4s",
    ] {
        let status = http
            .get(format!("{session_base}/{bogus}"))
            .send()
            .await
            .unwrap()
            .status();
        assert_eq!(
            status,
            reqwest::StatusCode::NOT_FOUND,
            "expected 404 for {bogus}"
        );
    }

    // 2. Verify NO audio tracks were pre-encoded at startup.
    let session_dir = find_session_dir(&work_dir);
    assert!(session_dir.join("init_v.mp4").exists());
    assert!(!session_dir.join("init_a0.mp4").exists());
    assert!(!session_dir.join("init_a1.mp4").exists());

    // 3. Concurrently load video + track 1 (Japanese) with max_concurrent_sessions=1 (zero deadlock!).
    let (
        (video_m3u8_bytes, video_pl_mime),
        (audio1_m3u8_bytes, audio1_pl_mime),
        (init_v, init_v_mime),
        (seg_v0, seg_v0_mime),
        (init_a1, init_a1_mime),
        (seg_a1_0, seg_a1_0_mime),
    ) = tokio::join!(
        fetch_ok_with_retry(&http, format!("{session_base}/video.m3u8")),
        fetch_ok_with_retry(&http, format!("{session_base}/audio_1.m3u8")),
        fetch_ok_with_retry(&http, format!("{session_base}/init_v.mp4")),
        fetch_ok_with_retry(&http, format!("{session_base}/seg_v_00000.m4s")),
        fetch_ok_with_retry(&http, format!("{session_base}/init_a1.mp4")),
        fetch_ok_with_retry(&http, format!("{session_base}/seg_a1_00000.m4s")),
    );
    assert_eq!(
        video_pl_mime.as_deref(),
        Some("application/vnd.apple.mpegurl")
    );
    assert_eq!(
        audio1_pl_mime.as_deref(),
        Some("application/vnd.apple.mpegurl")
    );
    assert_eq!(init_v_mime.as_deref(), Some("video/mp4"));
    assert_eq!(seg_v0_mime.as_deref(), Some("video/iso.segment"));
    assert_eq!(init_a1_mime.as_deref(), Some("audio/mp4"));
    assert_eq!(seg_a1_0_mime.as_deref(), Some("audio/iso.segment"));

    let video_m3u8 = String::from_utf8(video_m3u8_bytes).unwrap();
    let audio1_m3u8 = String::from_utf8(audio1_m3u8_bytes).unwrap();
    assert!(video_m3u8.contains("#EXT-X-MAP:URI=\"init_v.mp4\""));
    assert!(audio1_m3u8.contains("#EXT-X-MAP:URI=\"init_a1.mp4\""));
    let boundaries = parse_playlist_boundaries(&video_m3u8);
    assert!(
        boundaries.len() >= 4,
        "expected >=3 segments: {boundaries:?}"
    );

    // Verify elementary stream contents & t=0 non-negative alignment.
    let v0_probe = probe_elementary_fmp4(&init_v, &seg_v0);
    let v0_streams = v0_probe["streams"].as_array().unwrap();
    assert_eq!(v0_streams.len(), 1);
    assert_eq!(v0_streams[0]["codec_type"], "video");
    assert_eq!(v0_streams[0]["codec_name"], "h264");

    let a1_0_probe = probe_elementary_fmp4(&init_a1, &seg_a1_0);
    let a1_0_streams = a1_0_probe["streams"].as_array().unwrap();
    assert_eq!(a1_0_streams.len(), 1);
    assert_eq!(a1_0_streams[0]["codec_type"], "audio");
    assert_eq!(a1_0_streams[0]["codec_name"], "aac");
    let a1_0_start: f64 = a1_0_streams[0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (0.0..=MAX_SYNC_DRIFT_SECS).contains(&a1_0_start),
        "expected non-negative t=0 audio start, got {a1_0_start}"
    );

    // Track 0 must STILL never have been generated!
    assert!(!session_dir.join("init_a0.mp4").exists());
    assert!(!session_dir.join("seg_a0_00000.m4s").exists());

    // 4. Seek to idx=2 (~8.0s) and switch mid-playback to track 0 (English).
    let (seg_v2, _) = fetch_ok_with_retry(&http, &format!("{session_base}/seg_v_00002.m4s")).await;
    let (_audio0_m3u8, _) =
        fetch_ok_with_retry(&http, &format!("{session_base}/audio_0.m3u8")).await;
    let (init_a0, init_a0_mime) =
        fetch_ok_with_retry(&http, &format!("{session_base}/init_a0.mp4")).await;
    let (seg_a0_2, seg_a0_2_mime) =
        fetch_ok_with_retry(&http, &format!("{session_base}/seg_a0_00002.m4s")).await;
    assert_eq!(init_a0_mime.as_deref(), Some("audio/mp4"));
    assert_eq!(seg_a0_2_mime.as_deref(), Some("audio/iso.segment"));

    let v2_probe = probe_elementary_fmp4(&init_v, &seg_v2);
    let v2_start: f64 = v2_probe["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let a0_2_probe = probe_elementary_fmp4(&init_a0, &seg_a0_2);
    assert_eq!(a0_2_probe["streams"][0]["codec_name"], "aac");
    let a0_2_start: f64 = a0_2_probe["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let expected_t2 = boundaries[2];
    assert!(
        (v2_start - expected_t2).abs() <= MAX_SYNC_DRIFT_SECS,
        "video seg 2 start {v2_start:.4}s drifted from {expected_t2:.4}s"
    );
    assert!(
        (a0_2_start - expected_t2).abs() <= MAX_SYNC_DRIFT_SECS,
        "audio_0 seg 2 start {a0_2_start:.4}s drifted from {expected_t2:.4}s"
    );
    assert!(
        (v2_start - a0_2_start).abs() <= MAX_SYNC_DRIFT_SECS,
        "A/V desync at idx 2: video={v2_start:.4}s audio={a0_2_start:.4}s"
    );

    // Switching to track 0 must leave video segments and track 1's cached segments intact!
    assert!(session_dir.join("seg_v_00000.m4s").exists());
    assert!(session_dir.join("seg_v_00002.m4s").exists());
    assert!(session_dir.join("init_a1.mp4").exists());
    assert!(session_dir.join("seg_a1_00000.m4s").exists());

    // Fast switch-back to track 1 idx=0 serves from preserved cache.
    let (seg_a1_0_again, _) =
        fetch_ok_with_retry(&http, &format!("{session_base}/seg_a1_00000.m4s")).await;
    assert_eq!(seg_a1_0_again, seg_a1_0);

    // 5. Stop session and verify compute slot & cleanup.
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: resp.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(worker.active_session_count(), 0);
    assert_eq!(
        http.get(format!("{session_base}/index.m3u8"))
            .send()
            .await
            .unwrap()
            .status(),
        reqwest::StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn real_ffmpeg_multi_audio_lossless_aac_remux_and_seek_alignment() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real_ffmpeg test: ffmpeg/ffprobe not in PATH");
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    let work_dir = temp.path().join("work");
    std::fs::create_dir_all(&media_dir).unwrap();

    // Dual-audio 16s AAC MKV (both tracks copyable AAC 2ch -> LOSSLESS_REMUX).
    let mkv_path = media_dir.join("dual-aac.mkv");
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
        "sine=frequency=440:duration=16",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=660:duration=16",
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-map",
        "2:a:0",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-g",
        "48",
        "-keyint_min",
        "48",
        "-sc_threshold",
        "0",
        "-c:a:0",
        "aac",
        "-ac:a:0",
        "2",
        "-b:a:0",
        "128k",
        "-c:a:1",
        "aac",
        "-ac:a:1",
        "2",
        "-b:a:1",
        "128k",
        "-metadata:s:a:0",
        "language=jpn",
        "-metadata:s:a:1",
        "language=eng",
        "-disposition:a:0",
        "default",
        "-disposition:a:1",
        "0",
        mkv_path.to_str().unwrap(),
    ]);

    let (origin, _origin_task) = start_file_server(Arc::new(media_dir)).await;
    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        media_relay_origin: origin.clone(),
        public_base_url: "http://127.0.0.1:0".into(),
        work_dir,
        max_concurrent_sessions: 1,
        ..Default::default()
    })
    .unwrap();
    let (worker_base, _worker_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    let resp = client
        .start_transform_session(start_request(
            &origin,
            "dual-aac.mkv",
            "aac",
            hls_client(&["aac"]),
            true,
        ))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();

    assert_eq!(
        resp.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX)
    );
    let session_base = format!(
        "{worker_base}{}",
        resp.playlist_or_stream_url
            .strip_prefix("http://127.0.0.1:0")
            .unwrap()
            .strip_suffix("/index.m3u8")
            .unwrap()
    );

    let (video_m3u8_bytes, _) =
        fetch_ok_with_retry(&http, &format!("{session_base}/video.m3u8")).await;
    let boundaries = parse_playlist_boundaries(&String::from_utf8(video_m3u8_bytes).unwrap());
    assert!(
        boundaries.len() >= 5,
        "expected >=4 segments: {boundaries:?}"
    );

    let (init_v, _) = fetch_ok_with_retry(&http, &format!("{session_base}/init_v.mp4")).await;
    let (seg_v2, _) = fetch_ok_with_retry(&http, &format!("{session_base}/seg_v_00002.m4s")).await;

    // Seek directly into track 1 (audio copy) at idx=2 (~8.0s) and verify both idx=2 and idx=3 (~12.0s).
    let (_audio1_m3u8, _) =
        fetch_ok_with_retry(&http, &format!("{session_base}/audio_1.m3u8")).await;
    let (init_a1, _) = fetch_ok_with_retry(&http, &format!("{session_base}/init_a1.mp4")).await;
    let (seg_a1_2, _) =
        fetch_ok_with_retry(&http, &format!("{session_base}/seg_a1_00002.m4s")).await;
    let (seg_a1_3, _) =
        fetch_ok_with_retry(&http, &format!("{session_base}/seg_a1_00003.m4s")).await;

    let v2_start: f64 = probe_elementary_fmp4(&init_v, &seg_v2)["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let a1_2_probe = probe_elementary_fmp4(&init_a1, &seg_a1_2);
    assert_eq!(a1_2_probe["streams"][0]["codec_name"], "aac");
    let a1_2_start: f64 = a1_2_probe["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let a1_3_start: f64 = probe_elementary_fmp4(&init_a1, &seg_a1_3)["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    assert!(
        (v2_start - boundaries[2]).abs() <= MAX_SYNC_DRIFT_SECS,
        "video idx=2 start {v2_start:.4}s drifted from {:.4}s",
        boundaries[2]
    );
    assert!(
        (a1_2_start - boundaries[2]).abs() <= MAX_SYNC_DRIFT_SECS,
        "audio copy idx=2 start {a1_2_start:.4}s drifted from {:.4}s",
        boundaries[2]
    );
    assert!(
        (a1_3_start - boundaries[3]).abs() <= MAX_SYNC_DRIFT_SECS,
        "audio copy idx=3 start {a1_3_start:.4}s drifted from {:.4}s",
        boundaries[3]
    );

    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: resp.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(worker.active_session_count(), 0);
}

#[tokio::test]
async fn real_ffmpeg_mixed_codec_policy_and_single_audio_backwards_compatibility() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real_ffmpeg test: ffmpeg/ffprobe not in PATH");
        return;
    }

    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    let work_dir = temp.path().join("work");
    std::fs::create_dir_all(&media_dir).unwrap();

    // 1. Mixed-codec 3-track MKV: track 0 = AAC (eng), track 1 = Opus (fra), track 2 = AAC (jpn).
    let mixed_path = media_dir.join("mixed-3track.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=duration=8:size=320x180:rate=24",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=8",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=550:duration=8",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=660:duration=8",
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-map",
        "2:a:0",
        "-map",
        "3:a:0",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-g",
        "48",
        "-keyint_min",
        "48",
        "-sc_threshold",
        "0",
        "-c:a:0",
        "aac",
        "-b:a:0",
        "128k",
        "-c:a:1",
        "libopus",
        "-b:a:1",
        "96k",
        "-c:a:2",
        "aac",
        "-b:a:2",
        "128k",
        "-metadata:s:a:0",
        "language=eng",
        "-metadata:s:a:1",
        "language=fra",
        "-metadata:s:a:2",
        "language=jpn",
        mixed_path.to_str().unwrap(),
    ]);

    // 2. Single-audio MKV for backwards-compatibility check.
    let single_path = media_dir.join("single.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=duration=8:size=320x180:rate=24",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=8",
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-c:v",
        "libx264",
        "-preset",
        "ultrafast",
        "-pix_fmt",
        "yuv420p",
        "-g",
        "48",
        "-keyint_min",
        "48",
        "-sc_threshold",
        "0",
        "-c:a",
        "aac",
        "-b:a",
        "128k",
        single_path.to_str().unwrap(),
    ]);

    let (origin, _origin_task) = start_file_server(Arc::new(media_dir)).await;
    let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
        media_relay_origin: origin.clone(),
        public_base_url: "http://127.0.0.1:0".into(),
        work_dir,
        max_concurrent_sessions: 2,
        ..Default::default()
    })
    .unwrap();
    let (worker_base, _worker_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();

    // (a) Mixed codecs + allow_audio_transcode=true -> forces uniform AUDIO_TRANSCODE across all 3 tracks!
    let uniform_resp = client
        .start_transform_session(start_request(
            &origin,
            "mixed-3track.mkv",
            "aac",
            hls_client(&["aac", "opus"]),
            true,
        ))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(
        uniform_resp.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE)
    );
    let uniform_base = format!(
        "{worker_base}{}",
        uniform_resp
            .playlist_or_stream_url
            .strip_prefix("http://127.0.0.1:0")
            .unwrap()
            .strip_suffix("/index.m3u8")
            .unwrap()
    );
    let (master_bytes, _) = fetch_ok_with_retry(&http, &format!("{uniform_base}/index.m3u8")).await;
    let master = String::from_utf8(master_bytes).unwrap();
    assert!(master.contains("URI=\"audio_0.m3u8\""));
    assert!(master.contains("URI=\"audio_1.m3u8\""));
    assert!(master.contains("URI=\"audio_2.m3u8\""));
    // Middle Opus track must be transcoded uniformly to AAC.
    let (init_a1, _) = fetch_ok_with_retry(&http, &format!("{uniform_base}/init_a1.mp4")).await;
    let (seg_a1_0, _) =
        fetch_ok_with_retry(&http, &format!("{uniform_base}/seg_a1_00000.m4s")).await;
    assert_eq!(
        probe_elementary_fmp4(&init_a1, &seg_a1_0)["streams"][0]["codec_name"],
        "aac"
    );
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: uniform_resp.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();

    // (b) Mixed codecs + allow_audio_transcode=false (strict lossless) -> keeps LOSSLESS_REMUX
    //     and exposes only the 2 AAC tracks (0:a:0 -> audio_0, 0:a:2 -> audio_1).
    let strict_resp = client
        .start_transform_session(start_request(
            &origin,
            "mixed-3track.mkv",
            "aac",
            hls_client(&["aac", "opus"]),
            false,
        ))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(
        strict_resp.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX)
    );
    let strict_base = format!(
        "{worker_base}{}",
        strict_resp
            .playlist_or_stream_url
            .strip_prefix("http://127.0.0.1:0")
            .unwrap()
            .strip_suffix("/index.m3u8")
            .unwrap()
    );
    let (strict_master_bytes, _) =
        fetch_ok_with_retry(&http, &format!("{strict_base}/index.m3u8")).await;
    let strict_master = String::from_utf8(strict_master_bytes).unwrap();
    assert!(strict_master.contains("LANGUAGE=\"en\""));
    assert!(strict_master.contains("LANGUAGE=\"ja\""));
    assert!(!strict_master.contains("LANGUAGE=\"fr\""));
    assert!(strict_master.contains("URI=\"audio_0.m3u8\""));
    assert!(strict_master.contains("URI=\"audio_1.m3u8\""));
    assert!(!strict_master.contains("URI=\"audio_2.m3u8\""));
    // Exposed audio_1 must map source 0:a:2 (AAC) cleanly.
    let (strict_init_a1, _) =
        fetch_ok_with_retry(&http, &format!("{strict_base}/init_a1.mp4")).await;
    let (strict_seg_a1_0, _) =
        fetch_ok_with_retry(&http, &format!("{strict_base}/seg_a1_00000.m4s")).await;
    assert_eq!(
        probe_elementary_fmp4(&strict_init_a1, &strict_seg_a1_0)["streams"][0]["codec_name"],
        "aac"
    );
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: strict_resp.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();

    // (c) Single-audio MKV keeps exact legacy muxed VOD HLS behavior.
    let single_resp = client
        .start_transform_session(start_request(
            &origin,
            "single.mkv",
            "aac",
            hls_client(&["aac"]),
            true,
        ))
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let single_base = format!(
        "{worker_base}{}",
        single_resp
            .playlist_or_stream_url
            .strip_prefix("http://127.0.0.1:0")
            .unwrap()
            .strip_suffix("/index.m3u8")
            .unwrap()
    );
    let (single_pl_bytes, _) =
        fetch_ok_with_retry(&http, &format!("{single_base}/index.m3u8")).await;
    let single_pl = String::from_utf8(single_pl_bytes).unwrap();
    assert!(single_pl.contains("#EXT-X-MAP:URI=\"init.mp4\""));
    assert!(single_pl.contains("seg_00000.m4s"));
    assert!(!single_pl.contains("#EXT-X-MEDIA:"));
    assert!(!single_pl.contains("video.m3u8"));
    let (legacy_init, _) = fetch_ok_with_retry(&http, &format!("{single_base}/init.mp4")).await;
    let (legacy_seg0, _) =
        fetch_ok_with_retry(&http, &format!("{single_base}/seg_00000.m4s")).await;
    assert!(!legacy_init.is_empty() && !legacy_seg0.is_empty());
    for multi_only in [
        "video.m3u8",
        "audio_0.m3u8",
        "init_v.mp4",
        "init_a0.mp4",
        "seg_v_00000.m4s",
        "seg_a0_00000.m4s",
    ] {
        assert_eq!(
            http.get(format!("{single_base}/{multi_only}"))
                .send()
                .await
                .unwrap()
                .status(),
            reqwest::StatusCode::NOT_FOUND,
            "single-audio session must return 404 for {multi_only}"
        );
    }
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: single_resp.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
}
