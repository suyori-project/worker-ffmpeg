//! End-to-end tests for dynamic VOD HLS, random-access seeking, idle reaping,
//! preview-slot isolation, compute-permit release, HDR remux verification,
//! TTC font extraction, and stderr diagnostics.
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command as StdCommand;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::Uri;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{ConnectRpcService, ErrorCode, Protocol};
use suyori_contracts::suyori::common::v1::{ClientCapabilities, DeliveryMode, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    GenerateTrickplayRequest, GetTransformCapabilitiesRequest, MediaStreamDescriptor,
    PlaybackTransformPluginServiceClient, StartTransformSessionRequest,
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

async fn start_file_server(root: Arc<std::path::PathBuf>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = Router::new()
        .route(
            "/media/{name}",
            get(
                move |State(dir): State<Arc<std::path::PathBuf>>,
                      AxumPath(name): AxumPath<String>,
                      headers: HeaderMap| async move {
                    let bytes = match tokio::fs::read(dir.join(name)).await {
                        Ok(b) => b,
                        Err(_) => {
                            return Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(Body::empty())
                                .unwrap();
                        }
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

fn probe_fmp4_segment(init_bytes: &[u8], seg_bytes: &[u8]) -> serde_json::Value {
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
            "stream=codec_type,codec_name,codec_tag_string,start_time,duration:packet=codec_type,pts_time",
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

fn hls_client(codecs: &[&str], audio: &[&str]) -> ClientCapabilities {
    ClientCapabilities {
        client_id: "web-hls".into(),
        platform: "web".into(),
        player_engine: "html5-video".into(),
        direct_containers: vec!["hls".into(), "mp4".into()],
        video_codecs: codecs.iter().map(|s| (*s).to_owned()).collect(),
        audio_codecs: audio.iter().map(|s| (*s).to_owned()).collect(),
        subtitle_formats: vec!["ass".into(), "webvtt".into()],
        hdr_profiles: vec![
            EnumValue::from(HdrProfile::HDR_PROFILE_SDR),
            EnumValue::from(HdrProfile::HDR_PROFILE_HDR10),
        ],
        max_bit_depth: 10,
        max_height: 1080,
        max_audio_channels: 2,
        supports_embedded_fonts: true,
        supports_chapters: true,
        ..Default::default()
    }
}

fn permissive_limits() -> TransformPolicyLimits {
    TransformPolicyLimits {
        allow_lossless_remux: true,
        allow_audio_transcode: true,
        allow_video_transcode: true,
        preserve_ass_subtitles: true,
        preserve_hdr_metadata: true,
        ..Default::default()
    }
}

fn write_exec(path: &Path, body: &str) {
    std::fs::write(path, body).unwrap();
    let mut perms = std::fs::metadata(path).unwrap().permissions();
    perms.set_mode(0o755);
    std::fs::set_permissions(path, perms).unwrap();
}

#[tokio::test]
async fn real_ffmpeg_dynamic_vod_hls_random_seek_warm_start_hvc1_subtitles_and_ttc_font() {
    if !has_real_ffmpeg() {
        eprintln!("skipping real_ffmpeg test: ffmpeg/ffprobe not in PATH");
        return;
    }
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();

    // Create a minimal valid TTC font fixture (`ttcf` header) and ASS subtitle fixture.
    let ttc_path = media_dir.join("cjk.ttc");
    let mut ttc_bytes = b"ttcf\x00\x01\x00\x00\x00\x00\x00\x01".to_vec();
    ttc_bytes.extend_from_slice(&[0u8; 64]);
    std::fs::write(&ttc_path, &ttc_bytes).unwrap();

    let ass_path = media_dir.join("episode.ass");
    std::fs::write(
        &ass_path,
        "[Script Info]\nScriptType: v4.00+\nPlayResX: 320\nPlayResY: 180\n\n\
         [V4+ Styles]\nFormat: Name, Fontname, Fontsize, PrimaryColour, SecondaryColour, OutlineColour, BackColour, Bold, Italic, Underline, StrikeOut, ScaleX, ScaleY, Spacing, Angle, BorderStyle, Outline, Shadow, Alignment, MarginL, MarginR, MarginV, Encoding\n\
         Style: Default,CJK,18,&H00FFFFFF,&H000000FF,&H00000000,&H00000000,0,0,0,0,100,100,0,0,1,1,0,2,10,10,10,1\n\n\
         [Events]\nFormat: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n\
         Dialogue: 0,0:00:01.00,0:01:20.00,Default,,0,0,0,,Dynamic VOD HLS Subtitle\n",
    )
    .unwrap();

    // 90s H.264 + AAC + ASS + TTC font MKV (keyframes every 2s = 48 frames at 24fps).
    let mkv_h264 = media_dir.join("ep90_h264.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-f",
        "lavfi",
        "-i",
        "testsrc2=duration=90:size=320x180:rate=24",
        "-f",
        "lavfi",
        "-i",
        "sine=frequency=440:duration=90",
        "-i",
        ass_path.to_str().unwrap(),
        "-map",
        "0:v:0",
        "-map",
        "1:a:0",
        "-map",
        "2:s:0",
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
        "96k",
        "-c:s",
        "copy",
        "-attach",
        ttc_path.to_str().unwrap(),
        "-metadata:s:t:0",
        "mimetype=font/collection",
        "-metadata:s:t:0",
        "filename=cjk.ttc",
        mkv_h264.to_str().unwrap(),
    ]);

    // 90s HEVC + Opus + ASS MKV to verify AudioTranscode + `-tag:v hvc1` + random-access seek.
    let mkv_hevc = media_dir.join("ep90_hevc.mkv");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-i",
        mkv_h264.to_str().unwrap(),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0",
        "-map",
        "0:s:0",
        "-c:v",
        "libx265",
        "-preset",
        "ultrafast",
        "-x265-params",
        "log-level=error:pools=none:frame-threads=1:keyint=48:min-keyint=48:scenecut=0",
        "-c:a",
        "libopus",
        "-b:a",
        "64k",
        "-c:s",
        "copy",
        mkv_hevc.to_str().unwrap(),
    ]);

    // 90s MP4 copy to verify ISO BMFF `stss`+`stts`+`mdhd` keyframe parser + seeking.
    let mp4_h264 = media_dir.join("ep90_h264.mp4");
    run_ffmpeg(&[
        "-v",
        "error",
        "-y",
        "-i",
        mkv_h264.to_str().unwrap(),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0",
        "-c",
        "copy",
        mp4_h264.to_str().unwrap(),
    ]);

    let (origin, origin_task) = start_file_server(Arc::new(media_dir.clone())).await;
    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let fake_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let cfg = WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{fake_port}"),
        media_relay_origin: origin.clone(),
        max_concurrent_sessions: 1,
        idle_timeout_secs: 60,
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();
    let rewrite =
        |url: &str| url.replacen(&format!("http://127.0.0.1:{fake_port}"), &worker_base, 1);

    // 1. Start dynamic VOD HLS LosslessRemux on 90s MKV with ASS + TTC font + HDR hint on untagged source.
    let started = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep90_h264.mkv"),
                container: "mkv".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                hdr_profile: EnumValue::from(HdrProfile::HDR_PROFILE_HDR10),
                width: 320,
                height: 180,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(hls_client(&["h264", "hevc"], &["aac"])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(
        started.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX)
    );
    let out_stream = started.output_stream.into_option().unwrap();
    assert_eq!(out_stream.container, "hls");
    assert!(!out_stream.supports_byte_range);

    let m3u8_url = rewrite(&started.playlist_or_stream_url);
    assert!(m3u8_url.ends_with("/index.m3u8"));
    let m3u8_resp = http.get(&m3u8_url).send().await.unwrap();
    assert_eq!(m3u8_resp.status(), StatusCode::OK);
    assert_eq!(
        m3u8_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/vnd.apple.mpegurl"
    );
    let m3u8 = m3u8_resp.text().await.unwrap();
    assert!(m3u8.contains("#EXT-X-VERSION:7"), "{m3u8}");
    assert!(m3u8.contains("#EXT-X-PLAYLIST-TYPE:VOD"), "{m3u8}");
    assert!(m3u8.contains("#EXT-X-INDEPENDENT-SEGMENTS"), "{m3u8}");
    assert!(m3u8.contains("#EXT-X-MAP:URI=\"init.mp4\""), "{m3u8}");
    assert!(m3u8.contains("#EXT-X-ENDLIST"), "{m3u8}");
    assert!(m3u8.contains("seg_00015.m4s"), "{m3u8}");

    // Verify TTC font + decoupled ASS subtitle are ready.
    assert_eq!(started.embedded_subtitles.len(), 1);
    let sub = &started.embedded_subtitles[0];
    assert_eq!(sub.font_urls.len(), 1);
    let font_url = rewrite(&sub.font_urls[0]);
    assert!(font_url.ends_with(".ttc"), "{font_url}");
    let font_resp = http.get(&font_url).send().await.unwrap();
    assert_eq!(font_resp.status(), StatusCode::OK);
    assert_eq!(
        font_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "font/collection"
    );
    assert_eq!(font_resp.bytes().await.unwrap().as_ref(), &ttc_bytes[..]);

    let sub_resp = http
        .get(rewrite(sub.url.as_deref().unwrap()))
        .send()
        .await
        .unwrap();
    assert_eq!(sub_resp.status(), StatusCode::OK);
    assert!(
        sub_resp
            .text()
            .await
            .unwrap()
            .contains("Dynamic VOD HLS Subtitle")
    );

    // Fetch canonical init.mp4 + seg_00000.m4s.
    let base_url = m3u8_url.trim_end_matches("index.m3u8");
    let init_resp = http
        .get(format!("{base_url}init.mp4"))
        .send()
        .await
        .unwrap();
    assert_eq!(init_resp.status(), StatusCode::OK);
    assert_eq!(
        init_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "video/mp4"
    );
    let init_before = init_resp.bytes().await.unwrap();
    assert!(!init_before.is_empty());

    let seg0_resp = http
        .get(format!("{base_url}seg_00000.m4s"))
        .send()
        .await
        .unwrap();
    assert_eq!(seg0_resp.status(), StatusCode::OK);
    assert_eq!(
        seg0_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "video/iso.segment"
    );
    let seg0 = seg0_resp.bytes().await.unwrap();
    assert!(seg0.windows(4).any(|w| w == b"moof") && seg0.windows(4).any(|w| w == b"mdat"));

    // Immediately jump to seg_00015.m4s (>66% in!) WITHOUT fetching segments 1..14!
    let seg15_resp = http
        .get(format!("{base_url}seg_00015.m4s"))
        .send()
        .await
        .unwrap();
    assert_eq!(seg15_resp.status(), StatusCode::OK);
    assert_eq!(
        seg15_resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "video/iso.segment"
    );
    assert!(seg15_resp.headers().get(header::CONTENT_LENGTH).is_some());
    let seg15 = seg15_resp.bytes().await.unwrap();
    assert!(seg15.windows(4).any(|w| w == b"moof") && seg15.windows(4).any(|w| w == b"mdat"));

    // Canonical init.mp4 must remain byte-for-byte intact after seek!
    let init_after = http
        .get(format!("{base_url}init.mp4"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(init_before, init_after);

    // Probe seg_00015.m4s with canonical init.mp4 -> real decoded timestamps near 60s!
    let probed = probe_fmp4_segment(&init_after, &seg15);
    let video_start: f64 = probed["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let audio_start: f64 = probed["streams"][1]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (57.0..=63.0).contains(&video_start),
        "expected seg_00015 video start near 60s, got {video_start}: {probed}"
    );
    assert!(
        (video_start - audio_start).abs() < 0.5,
        "A/V desync on seek: video={video_start}, audio={audio_start}"
    );

    // Trickplay over loopback Relay works cleanly for HLS VOD.
    let tp_url = rewrite(&started.trickplay.into_option().unwrap().sprite_urls[0]);
    let tp_resp = http.get(&tp_url).send().await.unwrap();
    assert_eq!(tp_resp.status(), StatusCode::OK);
    assert!(tp_resp.bytes().await.unwrap().starts_with(&[0xff, 0xd8]));

    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();

    // 2. Warm-start at 62.0s on 90s HEVC + Opus MKV (AudioTranscode + `-tag:v hvc1`).
    let hevc_started = client
        .start_transform_session(StartTransformSessionRequest {
            start_position_seconds: 62.0,
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep90_hevc.mkv"),
                container: "mkv".into(),
                video_codec: "hevc".into(),
                audio_codec: "opus".into(),
                width: 320,
                height: 180,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(hls_client(&["hevc", "h264"], &["aac"])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(
        hevc_started.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE)
    );
    let hevc_base = rewrite(&hevc_started.playlist_or_stream_url)
        .trim_end_matches("index.m3u8")
        .to_owned();
    let hevc_init = http
        .get(format!("{hevc_base}init.mp4"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let hevc_seg15 = http
        .get(format!("{hevc_base}seg_00015.m4s"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let hevc_probed = probe_fmp4_segment(&hevc_init, &hevc_seg15);
    assert_eq!(hevc_probed["streams"][0]["codec_name"], "hevc");
    assert_eq!(hevc_probed["streams"][0]["codec_tag_string"], "hvc1");
    let hevc_start: f64 = hevc_probed["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (56.0..=63.0).contains(&hevc_start),
        "expected warm-start HEVC seg_00015 near 60s, got {hevc_start}"
    );
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: hevc_started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();

    // 3. MP4 source with stss/stts/mdhd keyframe parsing + VideoTranscode seek to seg_00015.m4s.
    let mut tc_client = hls_client(&["h264"], &["aac"]);
    tc_client.max_height = 120;
    let mp4_started = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep90_h264.mp4"),
                container: "mp4".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                width: 320,
                height: 180,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(tc_client),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    assert_eq!(
        mp4_started.active_mode.as_known(),
        Some(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    let mp4_base = rewrite(&mp4_started.playlist_or_stream_url)
        .trim_end_matches("index.m3u8")
        .to_owned();
    let mp4_init = http
        .get(format!("{mp4_base}init.mp4"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let mp4_seg15 = http
        .get(format!("{mp4_base}seg_00015.m4s"))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let mp4_probed = probe_fmp4_segment(&mp4_init, &mp4_seg15);
    let tc_start: f64 = mp4_probed["streams"][0]["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        (59.0..=61.0).contains(&tc_start),
        "expected transcoded seg_00015 near 60s, got {tc_start}"
    );
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: mp4_started.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();

    // 4. Preview-slot isolation: GenerateTrickplay does NOT consume transform slots or active_sessions.
    let preview = client
        .generate_trickplay(GenerateTrickplayRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep90_h264.mp4"),
                supports_byte_range: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let caps = client
        .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .capabilities
        .into_option()
        .unwrap();
    assert_eq!(caps.active_sessions, 0);
    assert_eq!(worker.active_session_count(), 0);
    // Second GenerateTrickplay hits preview_slots (1/1), while StartTransformSession succeeds!
    let preview_err = client
        .generate_trickplay(GenerateTrickplayRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep90_h264.mp4"),
                supports_byte_range: true,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(preview_err.code, ErrorCode::ResourceExhausted);
    let concurrent_tx = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep90_h264.mp4"),
                container: "mp4".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                width: 320,
                height: 180,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(hls_client(&["h264"], &["aac"])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: concurrent_tx.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: preview.transform_session_id,
            ..Default::default()
        })
        .await
        .unwrap();

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}

#[tokio::test]
async fn idle_timeout_reaps_inactive_session_and_stderr_ring_surfaces_ffmpeg_errors() {
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    std::fs::write(
        media_dir.join("clip.mkv"),
        vec![0x1a, 0x45, 0xdf, 0xa3, 0, 0, 0, 0],
    )
    .unwrap();
    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;

    let ffprobe_shim = temp.path().join("ffprobe-shim");
    let ffmpeg_shim = temp.path().join("ffmpeg-shim");
    let mode_file = temp.path().join("mode.txt");
    let pid_file = temp.path().join("child.pid");

    write_exec(
        &ffprobe_shim,
        r#"#!/usr/bin/env python3
import json, sys
if "-version" in sys.argv:
    sys.exit(0)
data = {
    "format": {"format_name": "matroska,webm", "duration": "30.0"},
    "streams": [
        {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 320, "height": 180, "pix_fmt": "yuv420p"},
        {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
    ],
    "packets": [{"stream_index": 0, "size": "256"}],
}
sys.stdout.write(json.dumps(data))
"#,
    );
    write_exec(
        &ffmpeg_shim,
        &format!(
            r#"#!/usr/bin/env python3
import os, pathlib, sys, time
args = sys.argv[1:]
if "-version" in args or ("-f" in args and "null" in args):
    sys.exit(0)
mode = ""
try:
    mode = pathlib.Path({mode_file:?}).read_text().strip()
except FileNotFoundError:
    pass
if mode == "fail":
    sys.stderr.write("Decoder failure on http://127.0.0.1:9999/input: invalid nal unit\n")
    sys.stderr.flush()
    sys.exit(1)
pathlib.Path({pid_file:?}).write_text(str(os.getpid()))
import struct
def box(kind, payload):
    return struct.pack(">I", 8 + len(payload)) + kind + payload
def valid_seg(samples=96, dur=1000):
    mfhd = box(b"mfhd", struct.pack(">II", 0, 1))
    tfhd = box(b"tfhd", struct.pack(">III", 0x000008, 1, dur))
    trun = box(b"trun", struct.pack(">II", 0x000100, samples) + struct.pack(f">{{samples}}I", *([dur] * samples)))
    moof = box(b"moof", mfhd + box(b"traf", tfhd + trun))
    return moof + box(b"mdat", b"x" * 64)
out_dir = pathlib.Path(args[-1]).parent
(out_dir / "init.mp4").write_bytes(b"ftypinitmoov")
(out_dir / "seg_00000.m4s").write_bytes(valid_seg())
(out_dir / "gen_0.m3u8").write_text('#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_00000.m4s\n')
time.sleep(30)
"#
        ),
    );

    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let fake_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let cfg = WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{fake_port}"),
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        idle_timeout_secs: 2,
        session_ttl_secs: 300,
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();
    let rewrite =
        |url: &str| url.replacen(&format!("http://127.0.0.1:{fake_port}"), &worker_base, 1);

    let req = StartTransformSessionRequest {
        source_stream: MessageField::some(MediaStreamDescriptor {
            stream_url: format!("{origin}/media/clip.mkv"),
            container: "mkv".into(),
            video_codec: "h264".into(),
            audio_codec: "aac".into(),
            width: 320,
            height: 180,
            supports_byte_range: true,
            ..Default::default()
        }),
        client: MessageField::some(hls_client(&["h264"], &["aac"])),
        limits: MessageField::some(permissive_limits()),
        ..Default::default()
    };

    // 1. Start session, keep it alive past 1s with HTTP access, then let it idle-reap after 2s.
    let started = client
        .start_transform_session(req.clone())
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let m3u8_url = rewrite(&started.playlist_or_stream_url);
    let pid: u32 = std::fs::read_to_string(&pid_file)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    assert!(Path::new(&format!("/proc/{pid}")).exists());

    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        http.get(&m3u8_url).send().await.unwrap().status(),
        StatusCode::OK
    );
    // Now stay idle > 2s -> background reaper evicts session, kills child, removes scratch dir.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Path::new(&format!("/proc/{pid}")).exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        !Path::new(&format!("/proc/{pid}")).exists(),
        "idle reaper did not kill child"
    );
    assert_eq!(
        http.get(&m3u8_url).send().await.unwrap().status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(worker.active_session_count(), 0);
    let remaining: Vec<_> = std::fs::read_dir(temp.path().join("work"))
        .unwrap()
        .collect();
    assert!(remaining.is_empty(), "leftover scratch dirs: {remaining:?}");

    // 2. Failing FFmpeg surfaces sanitized stderr diagnostics without leaking loopback URLs.
    std::fs::write(&mode_file, "fail").unwrap();
    let err = client.start_transform_session(req).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    let msg = err.message.unwrap_or_default();
    assert!(
        msg.contains("invalid nal unit"),
        "missing stderr context: {msg}"
    );
    assert!(
        !msg.contains("127.0.0.1"),
        "leaked loopback URL in stderr: {msg}"
    );

    worker.shutdown().await;
    http_task.abort();
    origin_task.abort();
}

#[tokio::test]
async fn premature_eof_rejects_mfra_and_truncated_segment_returns_503_and_recovers_on_retry() {
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    std::fs::write(
        media_dir.join("ep.mkv"),
        vec![0x1a, 0x45, 0xdf, 0xa3, 0, 0, 0, 0],
    )
    .unwrap();
    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;

    let ffprobe_shim = temp.path().join("ffprobe-shim");
    let ffmpeg_shim = temp.path().join("ffmpeg-shim");
    let order_log = temp.path().join("spawn_order.log");
    let run_count = temp.path().join("run_count.txt");
    let trigger_eof = temp.path().join("trigger_eof");

    write_exec(
        &ffprobe_shim,
        r#"#!/usr/bin/env python3
import json, sys
if "-version" in sys.argv:
    sys.exit(0)
is_source = any(a.startswith("http://127.0.0.1:") for a in sys.argv[1:])
if is_source:
    data = {
        "format": {"format_name": "matroska,webm", "duration": "32.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 320, "height": 180, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
            {"index": 2, "codec_type": "subtitle", "codec_name": "ass", "tags": {"language": "eng"}},
        ],
    }
else:
    data = {
        "format": {"format_name": "mov,mp4,m4a,3gp,3g2,mj2", "duration": "4.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 320, "height": 180, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
        ],
        "packets": [{"stream_index": 0, "size": "256"}],
    }
sys.stdout.write(json.dumps(data))
"#,
    );

    // Shim simulates:
    // - Generation 0 (start_number=0): emits valid init.mp4 (timescale=24000), valid seg_00000 (96 frames = 4.0s),
    //   then waits briefly before simulating a mid-stream upstream 502 / premature EOF by writing:
    //   - seg_00001.m4s: truncated 1-frame (41ms) segment,
    //   - seg_00002.m4s: 24-byte mfra/mfro-only empty trailer,
    //   listing both in gen_0.m3u8 and exiting 0!
    // - Generation 1 (retry for seg_00001): emits clean full 4.0s seg_00001 and seg_00002!
    // - Subtitle pass1 (`-vn -an`): logs spawn order so we verify it ran AFTER seg_00000 existed!
    write_exec(
        &ffmpeg_shim,
        &format!(
            r##"#!/usr/bin/env python3
import pathlib, struct, sys, time
args = sys.argv[1:]
if "-version" in args or ("-f" in args and "null" in args):
    sys.exit(0)

def box(kind, payload):
    return struct.pack(">I", 8 + len(payload)) + kind + payload

def build_init(track_id=1, timescale=24000, default_dur=1000):
    ftyp = box(b"ftyp", b"iso5\x00\x00\x00\x01iso5")
    tkhd = bytearray(24)
    tkhd[12:16] = struct.pack(">I", track_id)
    mdhd = bytearray(20)
    mdhd[12:16] = struct.pack(">I", timescale)
    hdlr = bytearray(16)
    hdlr[8:12] = b"vide"
    mdia = box(b"mdia", box(b"mdhd", bytes(mdhd)) + box(b"hdlr", bytes(hdlr)))
    trak = box(b"trak", box(b"tkhd", bytes(tkhd)) + mdia)
    trex = bytearray(24)
    trex[4:8] = struct.pack(">I", track_id)
    trex[12:16] = struct.pack(">I", default_dur)
    moov = box(b"moov", trak + box(b"mvex", box(b"trex", bytes(trex))))
    return ftyp + moov

def build_seg(samples, dur=1000):
    mfhd = box(b"mfhd", struct.pack(">II", 0, 1))
    tfhd = box(b"tfhd", struct.pack(">III", 0x000008, 1, dur))
    trun = box(b"trun", struct.pack(">II", 0x000100, samples) + struct.pack(f">{{samples}}I", *([dur] * samples)))
    return box(b"moof", mfhd + box(b"traf", tfhd + trun)) + box(b"mdat", b"v" * 128)

def build_mfra_only():
    mfro = box(b"mfro", struct.pack(">II", 0, 24))
    return box(b"mfra", mfro)

if "-vn" in args and "-an" in args:
    out = [pathlib.Path(a) for a in args if a.endswith(".part")][0]
    seg0_ready = (out.parent / "seg_00000.m4s").exists()
    with open({order_log:?}, "a", encoding="utf-8") as fh:
        fh.write(f"subtitle:seg0_exists={{seg0_ready}}\n")
    out.write_bytes(b"[Script Info]\n[Events]\nDialogue: 0,0:00:00.00,0:00:05.00,Default,,0,0,0,,Hi\n")
    sys.exit(0)

out_dir = pathlib.Path(args[-1]).parent
seg_list = pathlib.Path(args[args.index("-segment_list") + 1])
start_num = int(args[args.index("-segment_start_number") + 1])

if start_num == 0:
    with open({order_log:?}, "a", encoding="utf-8") as fh:
        fh.write("hls_gen0\n")
    (out_dir / "init.mp4").write_bytes(build_init())
    (out_dir / "seg_00000.m4s").write_bytes(build_seg(96))
    seg_list.write_text("#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_00000.m4s\n")
    # Wait deterministically for the test to enter ensure_segment(1) before emitting premature EOF.
    trigger = pathlib.Path({trigger_eof:?})
    deadline = time.monotonic() + 5.0
    while not trigger.exists() and time.monotonic() < deadline:
        time.sleep(0.02)
    # Simulate premature upstream EOF: truncated 1-frame seg_00001 + 24-byte mfra seg_00002, exit 0!
    (out_dir / "seg_00001.m4s").write_bytes(build_seg(1))
    (out_dir / "seg_00002.m4s").write_bytes(build_mfra_only())
    seg_list.write_text(
        "#EXTM3U\n#EXT-X-VERSION:3\n"
        "#EXTINF:4.0,\nseg_00000.m4s\n"
        "#EXTINF:4.0,\nseg_00001.m4s\n"
        "#EXTINF:4.0,\nseg_00002.m4s\n"
    )
    sys.exit(0)

# Recovery generation for seg_00001+
count = 0
rc_path = pathlib.Path({run_count:?})
if rc_path.exists():
    count = int(rc_path.read_text().strip())
rc_path.write_text(str(count + 1))

(out_dir / f"seg_{{start_num:05d}}.m4s").write_bytes(build_seg(96))
(out_dir / f"seg_{{start_num + 1:05d}}.m4s").write_bytes(build_seg(96))
seg_list.write_text(
    f"#EXTM3U\n#EXT-X-VERSION:3\n"
    f"#EXTINF:4.0,\nseg_{{start_num:05d}}.m4s\n"
    f"#EXTINF:4.0,\nseg_{{start_num + 1:05d}}.m4s\n"
)
time.sleep(5)
"##
        ),
    );

    let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let fake_port = probe_listener.local_addr().unwrap().port();
    drop(probe_listener);

    let cfg = WorkerFfmpegConfig {
        public_base_url: format!("http://127.0.0.1:{fake_port}"),
        media_relay_origin: origin.clone(),
        ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
        ffmpeg_bin: ffmpeg_shim.to_string_lossy().into_owned(),
        work_dir: temp.path().join("work"),
        ..Default::default()
    };
    let worker = WorkerFfmpegPlugin::try_new(cfg).unwrap();
    let (worker_base, http_task) = start_worker_http(&worker).await;
    let client = test_client(worker.server().into_router());
    let http = http_client();
    let rewrite =
        |url: &str| url.replacen(&format!("http://127.0.0.1:{fake_port}"), &worker_base, 1);

    let started = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(MediaStreamDescriptor {
                stream_url: format!("{origin}/media/ep.mkv"),
                container: "mkv".into(),
                video_codec: "h264".into(),
                audio_codec: "aac".into(),
                width: 320,
                height: 180,
                supports_byte_range: true,
                ..Default::default()
            }),
            client: MessageField::some(hls_client(&["h264"], &["aac"])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_view()
        .to_owned_message();
    let base_url = rewrite(&started.playlist_or_stream_url)
        .trim_end_matches("index.m3u8")
        .to_owned();

    // Verify subtitle_pass1 was deferred until AFTER seg_00000.m4s existed!
    let deadline = Instant::now() + Duration::from_secs(3);
    while !std::fs::read_to_string(&order_log)
        .unwrap_or_default()
        .contains("subtitle:")
        && Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let order = std::fs::read_to_string(&order_log).unwrap();
    assert!(
        order.contains("hls_gen0\nsubtitle:seg0_exists=True"),
        "expected subtitle_pass1 to spawn after seg_00000 was created, got:\n{order}"
    );

    // Request seg_00001.m4s while gen_0 is guaranteed alive, then release gen_0 to emit
    // truncated 1-frame seg_00001 + 24-byte mfra seg_00002 and exit 0 prematurely!
    // Supervisor MUST delete BOTH invalid/truncated segments and return retryable 503 (NEVER 200 or 404)!
    let trigger_path = trigger_eof.clone();
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(120)).await;
        let _ = std::fs::write(&trigger_path, b"go");
    });
    let first_seg1 = http
        .get(format!("{base_url}seg_00001.m4s"))
        .send()
        .await
        .unwrap();
    let _ = release.await;
    assert_eq!(
        first_seg1.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "truncated trailing segment on premature EOF must return 503 RetryLater, not 200 or 404"
    );
    assert_eq!(first_seg1.headers().get(header::RETRY_AFTER).unwrap(), "1");

    // Retrying seg_00001.m4s spawns generation 1 cleanly and returns 200 OK with full valid fMP4!
    let recovered_seg1 = http
        .get(format!("{base_url}seg_00001.m4s"))
        .send()
        .await
        .unwrap();
    assert_eq!(recovered_seg1.status(), StatusCode::OK);
    let seg1_bytes = recovered_seg1.bytes().await.unwrap();
    assert!(
        seg1_bytes.len() > 200,
        "recovered seg_00001 must be full 96-sample fMP4, got {} bytes",
        seg1_bytes.len()
    );

    // And seg_00002.m4s (previously 24-byte mfra-only) is also cleanly replaced and served with 200 OK!
    let recovered_seg2 = http
        .get(format!("{base_url}seg_00002.m4s"))
        .send()
        .await
        .unwrap();
    assert_eq!(recovered_seg2.status(), StatusCode::OK);
    let seg2_bytes = recovered_seg2.bytes().await.unwrap();
    assert!(
        seg2_bytes.len() > 200,
        "recovered seg_00002 must not be the deleted 24-byte mfra trailer, got {} bytes",
        seg2_bytes.len()
    );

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
async fn ffmpeg_version_detection_selects_absolute_vs_relative_segment_times_per_plugin() {
    let temp = tempfile::tempdir().unwrap();
    let media_dir = temp.path().join("media");
    std::fs::create_dir_all(&media_dir).unwrap();
    std::fs::write(
        media_dir.join("ep.mkv"),
        vec![0x1a, 0x45, 0xdf, 0xa3, 0, 0, 0, 0],
    )
    .unwrap();
    let (origin, origin_task) = start_file_server(Arc::new(media_dir)).await;

    let ffprobe_shim = temp.path().join("ffprobe-shim");
    write_exec(
        &ffprobe_shim,
        r#"#!/usr/bin/env python3
import json, sys
if "-version" in sys.argv:
    sys.exit(0)
is_source = any(a.startswith("http://127.0.0.1:") for a in sys.argv[1:])
if is_source:
    data = {
        "format": {"format_name": "matroska,webm", "duration": "32.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 320, "height": 180, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
        ],
    }
else:
    data = {
        "format": {"format_name": "mov,mp4,m4a,3gp,3g2,mj2", "duration": "4.0"},
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 320, "height": 180, "pix_fmt": "yuv420p"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
        ],
        "packets": [{"stream_index": 0, "size": "256"}],
    }
sys.stdout.write(json.dumps(data))
"#,
    );

    let make_ffmpeg_shim = |name: &str, version_line: &str, log_path: &Path| {
        let shim = temp.path().join(name);
        write_exec(
            &shim,
            &format!(
                r##"#!/usr/bin/env python3
import pathlib, struct, sys, time
args = sys.argv[1:]
if "-version" in args:
    sys.stdout.write({version_line:?} + "\n")
    sys.exit(0)
if "-f" in args and "null" in args:
    sys.exit(0)

def box(kind, payload):
    return struct.pack(">I", 8 + len(payload)) + kind + payload

def build_init(track_id=1, timescale=24000, default_dur=1000):
    ftyp = box(b"ftyp", b"iso5\x00\x00\x00\x01iso5")
    tkhd = bytearray(24)
    tkhd[12:16] = struct.pack(">I", track_id)
    mdhd = bytearray(20)
    mdhd[12:16] = struct.pack(">I", timescale)
    hdlr = bytearray(16)
    hdlr[8:12] = b"vide"
    mdia = box(b"mdia", box(b"mdhd", bytes(mdhd)) + box(b"hdlr", bytes(hdlr)))
    trak = box(b"trak", box(b"tkhd", bytes(tkhd)) + mdia)
    trex = bytearray(24)
    trex[4:8] = struct.pack(">I", track_id)
    trex[12:16] = struct.pack(">I", default_dur)
    moov = box(b"moov", trak + box(b"mvex", box(b"trex", bytes(trex))))
    return ftyp + moov

def build_seg(samples=96, dur=1000):
    mfhd = box(b"mfhd", struct.pack(">II", 0, 1))
    tfhd = box(b"tfhd", struct.pack(">III", 0x000008, 1, dur))
    trun = box(b"trun", struct.pack(">II", 0x000100, samples) + struct.pack(f">{{samples}}I", *([dur] * samples)))
    return box(b"moof", mfhd + box(b"traf", tfhd + trun)) + box(b"mdat", b"v" * 128)

start_num = int(args[args.index("-segment_start_number") + 1])
seg_times = args[args.index("-segment_times") + 1] if "-segment_times" in args else "NONE"
with open({log_path:?}, "a", encoding="utf-8") as fh:
    fh.write(f"start={{start_num}} times={{seg_times}}\n")

out_dir = pathlib.Path(args[-1]).parent
seg_list = pathlib.Path(args[args.index("-segment_list") + 1])
init_path = pathlib.Path(args[args.index("-segment_header_filename") + 1])
init_path.write_bytes(build_init())
# On final segment (start_num == 7), emit a short 1-frame valid fMP4 and exit immediately
# to verify start_initial never rejects a legitimate short final segment.
samples = 1 if start_num == 7 else 96
(out_dir / f"seg_{{start_num:05d}}.m4s").write_bytes(build_seg(samples))
seg_list.write_text(f"#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_{{start_num:05d}}.m4s\n")
if start_num == 7:
    sys.exit(0)
time.sleep(5)
"##
            ),
        );
        shim
    };

    let log_v5 = temp.path().join("args_v5.log");
    let log_v6 = temp.path().join("args_v6.log");
    let shim_v5 = make_ffmpeg_shim(
        "ffmpeg-v5",
        "ffmpeg version 5.1.9-0+deb12u1 Copyright (c) 2000-2026 the FFmpeg developers",
        &log_v5,
    );
    let shim_v6 = make_ffmpeg_shim(
        "ffmpeg-v6",
        "ffmpeg version 6.1.1 Copyright (c) 2000-2024 the FFmpeg developers",
        &log_v6,
    );

    let http = http_client();
    for (label, shim, log_path, expect_warm, expect_seek, expect_final) in [
        (
            "ffmpeg-5.1.9",
            shim_v5,
            log_v5,
            "start=1 times=8.000000,12.000000,16.000000,20.000000,24.000000,28.000000",
            "start=6 times=28.000000",
            "start=7 times=NONE",
        ),
        (
            "ffmpeg-6.1.1",
            shim_v6,
            log_v6,
            "start=1 times=4.000000,8.000000,12.000000,16.000000,20.000000,24.000000",
            "start=6 times=4.000000",
            "start=7 times=NONE",
        ),
    ] {
        let probe_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let fake_port = probe_listener.local_addr().unwrap().port();
        drop(probe_listener);

        let worker = WorkerFfmpegPlugin::try_new(WorkerFfmpegConfig {
            public_base_url: format!("http://127.0.0.1:{fake_port}"),
            media_relay_origin: origin.clone(),
            ffprobe_bin: ffprobe_shim.to_string_lossy().into_owned(),
            ffmpeg_bin: shim.to_string_lossy().into_owned(),
            work_dir: temp.path().join(format!("work-{label}")),
            ..Default::default()
        })
        .unwrap();
        let (worker_base, http_task) = start_worker_http(&worker).await;
        let client = test_client(worker.server().into_router());
        let rewrite =
            |url: &str| url.replacen(&format!("http://127.0.0.1:{fake_port}"), &worker_base, 1);

        // Warm-start at 5.0s -> warm_idx = 1 on uniform 24s / 4s grid [0, 4, 8, 12, 16, 20, 24].
        let started = client
            .start_transform_session(StartTransformSessionRequest {
                start_position_seconds: 5.0,
                source_stream: MessageField::some(MediaStreamDescriptor {
                    stream_url: format!("{origin}/media/ep.mkv"),
                    container: "mkv".into(),
                    video_codec: "h264".into(),
                    audio_codec: "aac".into(),
                    width: 320,
                    height: 180,
                    supports_byte_range: true,
                    ..Default::default()
                }),
                client: MessageField::some(hls_client(&["h264"], &["aac"])),
                limits: MessageField::some(permissive_limits()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_view()
            .to_owned_message();
        let base_url = rewrite(&started.playlist_or_stream_url)
            .trim_end_matches("index.m3u8")
            .to_owned();

        // Jump beyond WAIT_WINDOW_SEGMENTS (runner_pos 2 + 3 = 5) to non-final seg_00006.m4s.
        let seg6 = http
            .get(format!("{base_url}seg_00006.m4s"))
            .send()
            .await
            .unwrap();
        assert_eq!(seg6.status(), StatusCode::OK, "{label}: seg_00006");

        client
            .stop_transform_session(StopTransformSessionRequest {
                transform_session_id: started.transform_session_id,
                ..Default::default()
            })
            .await
            .unwrap();

        // Also warm-start directly on final segment (29.0s -> warm_idx = 7) with 1-frame exit 0
        // to verify start_initial does not reject a legitimate short final segment.
        let final_start = client
            .start_transform_session(StartTransformSessionRequest {
                start_position_seconds: 29.0,
                source_stream: MessageField::some(MediaStreamDescriptor {
                    stream_url: format!("{origin}/media/ep.mkv"),
                    container: "mkv".into(),
                    video_codec: "h264".into(),
                    audio_codec: "aac".into(),
                    width: 320,
                    height: 180,
                    supports_byte_range: true,
                    ..Default::default()
                }),
                client: MessageField::some(hls_client(&["h264"], &["aac"])),
                limits: MessageField::some(permissive_limits()),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_view()
            .to_owned_message();
        client
            .stop_transform_session(StopTransformSessionRequest {
                transform_session_id: final_start.transform_session_id,
                ..Default::default()
            })
            .await
            .unwrap();

        let recorded = std::fs::read_to_string(&log_path).unwrap();
        let lines: Vec<&str> = recorded.lines().collect();
        assert_eq!(
            lines,
            vec![expect_warm, expect_seek, expect_final],
            "{label}: unexpected split times log:\n{recorded}"
        );

        worker.shutdown().await;
        http_task.abort();
    }

    origin_task.abort();
}
