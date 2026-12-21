use http::Uri;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::connectrpc::client::{ClientConfig, ServiceTransport};
use suyori_contracts::connectrpc::{ConnectRpcService, ErrorCode, Protocol};
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode, HardwareAccelKind, HdrProfile, MediaDomain,
};
use suyori_contracts::suyori::plugin::v1::{
    GetManifestRequest, GetTransformCapabilitiesRequest, MediaStreamDescriptor,
    PlanTransformRequest, PlaybackTransformPluginServiceClient, PluginCategory,
    PluginServiceClient, ProbeMediaRequest, StopTransformSessionRequest, TransformPolicyLimits,
};
use suyori_plugin_sdk::conformance::assert_plugin_conformance;
use suyori_worker_ffmpeg::{
    FfmpegInvocation, OutputFormat, PLUGIN_ID, WorkerFfmpegConfig, WorkerFfmpegPlugin,
    build_ffmpeg_args, parse_hw_accel_list, plan_transform,
};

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

fn sample_stream(video: &str, audio: &str, hdr: HdrProfile, height: u32) -> MediaStreamDescriptor {
    MediaStreamDescriptor {
        session_id: "src-session-1".into(),
        delivery_mode: EnumValue::from(DeliveryMode::DELIVERY_MODE_DIRECT_STREAM),
        stream_url: "https://cdn.example.test/media/episode-01.mkv".into(),
        container: "mkv".into(),
        video_codec: video.into(),
        audio_codec: audio.into(),
        hdr_profile: EnumValue::from(hdr),
        width: if height == 2160 { 3840 } else { 1920 },
        height,
        size_bytes: 1_500_000_000,
        supports_byte_range: true,
        ..Default::default()
    }
}

fn browser_client(subtitles: &[&str], hdr: &[HdrProfile]) -> ClientCapabilities {
    ClientCapabilities {
        client_id: "web-1".into(),
        platform: "web".into(),
        player_engine: "browser".into(),
        direct_containers: vec!["mp4".into(), "webm".into()],
        video_codecs: vec!["h264".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        subtitle_formats: subtitles.iter().map(|s| (*s).to_owned()).collect(),
        hdr_profiles: hdr.iter().copied().map(EnumValue::from).collect(),
        max_height: 1080,
        max_audio_channels: 2,
        supports_embedded_fonts: true,
        supports_chapters: true,
        supports_direct_redirect: true,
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
        max_video_bitrate_kbps: Some(8000),
        ..Default::default()
    }
}

use DeliveryMode::*;
use HardwareAccelKind::*;
use HdrProfile::*;

fn settings() -> WorkerFfmpegConfig {
    WorkerFfmpegConfig {
        allowed_origins: vec!["https://cdn.example.test".into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn plugin_conformance_and_manifest_invariants() {
    let worker = WorkerFfmpegPlugin::try_new(settings()).unwrap();
    assert_plugin_conformance(worker.server().into_router())
        .await
        .unwrap();
    let transport = ServiceTransport::new(ConnectRpcService::new(worker.server().into_router()));
    let config =
        ClientConfig::new("http://localhost".parse().unwrap()).with_protocol(Protocol::Connect);
    let plugin = PluginServiceClient::new(transport, config);
    let manifest = plugin
        .get_manifest(GetManifestRequest::default())
        .await
        .unwrap()
        .into_view()
        .to_owned_message()
        .manifest
        .into_option()
        .unwrap();
    assert_eq!(manifest.id, PLUGIN_ID);
    assert_eq!(manifest.license_spdx, "AGPL-3.0-or-later");
    assert_eq!(
        manifest.categories,
        [EnumValue::from(
            PluginCategory::PLUGIN_CATEGORY_PLAYBACK_TRANSFORM
        )]
    );
    assert_eq!(
        manifest.supported_domains,
        [
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
        ]
    );
    let client = test_client(worker.server().into_router());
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
    assert_eq!(caps.max_concurrent_sessions, 4);
    assert_eq!(
        caps.supported_modes
            .contains(&DELIVERY_MODE_VIDEO_TRANSCODE.into()),
        !caps.hardware_accel.is_empty()
    );
}

#[test]
fn constrained_cascade_checks_media_policy_and_available_hardware() {
    let mut limits = permissive_limits();
    let mut client = browser_client(&["ass"], &[HDR_PROFILE_SDR, HDR_PROFILE_HDR10]);
    let available = [
        HARDWARE_ACCEL_KIND_NONE,
        HARDWARE_ACCEL_KIND_NVENC,
        HARDWARE_ACCEL_KIND_VAAPI,
    ];
    let source = sample_stream("h264", "aac", HDR_PROFILE_SDR, 1080);
    let remux = plan_transform(&source, &client, &limits, &available);
    assert_eq!(remux.planned_mode, DELIVERY_MODE_LOSSLESS_REMUX);
    assert_eq!(remux.output, Some(OutputFormat::Mp4));
    limits.allow_lossless_remux = false;
    let audio = plan_transform(
        &sample_stream("avc1", "flac", HDR_PROFILE_HDR10, 1080),
        &client,
        &limits,
        &available,
    );
    assert_eq!(audio.planned_mode, DELIVERY_MODE_AUDIO_TRANSCODE);
    let hdr = sample_stream("hevc", "aac", HDR_PROFILE_HDR10, 2160);
    assert!(
        plan_transform(&hdr, &client, &limits, &available)
            .reason
            .contains("preserve_hdr_metadata")
    );
    limits.preserve_hdr_metadata = false;
    let video = plan_transform(&hdr, &client, &limits, &available);
    assert_eq!(video.planned_mode, DELIVERY_MODE_VIDEO_TRANSCODE);
    assert_eq!(video.planned_hw_accel, HARDWARE_ACCEL_KIND_NVENC);
    assert!(!plan_transform(&hdr, &client, &limits, &[]).feasible);
    client.subtitle_formats = vec!["webvtt".into()];
    assert!(
        plan_transform(&hdr, &client, &limits, &available)
            .reason
            .contains("preserve_ass_subtitles")
    );
    limits.allow_video_transcode = false;
    assert!(!plan_transform(&hdr, &client, &limits, &available).feasible);
}

#[test]
fn outputs_match_codec_container_and_client_support() {
    let mut client = browser_client(&["ass"], &[HDR_PROFILE_SDR]);
    client.video_codecs.push("av01".into());
    let mut limits = permissive_limits();
    limits.allow_audio_transcode = false;
    for (v, a, container, expected) in [
        ("h264", "aac", "mp4", Some(OutputFormat::Mp4)),
        ("h264", "aac", "fMP4", Some(OutputFormat::FragmentedMp4)),
        ("h264", "aac", "hls", Some(OutputFormat::Hls)),
        ("av1", "opus", "webm", Some(OutputFormat::Webm)),
        ("h264", "aac", "webm", None),
        ("av1", "aac", "hls", None),
        ("avc", "aac", "matroska", Some(OutputFormat::Matroska)),
        ("avc", "aac", "unknown", None),
    ] {
        client.direct_containers = vec![container.into()];
        assert_eq!(
            plan_transform(
                &sample_stream(v, a, HDR_PROFILE_SDR, 720),
                &client,
                &limits,
                &[]
            )
            .output,
            expected
        );
    }
}

#[test]
fn encoder_commands_are_shell_free_and_use_only_the_relay() {
    let mut spec = FfmpegInvocation {
        input_port: 5050,
        mode: DELIVERY_MODE_VIDEO_TRANSCODE,
        output: OutputFormat::Hls,
        hw_accel: HARDWARE_ACCEL_KIND_NONE,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: Some(4500),
        scale_height: Some(1080),
        max_channels: 2,
        tone_map: false,
        start_position_seconds: 12.5,
        output_dir: std::path::Path::new("/tmp/test with spaces"),
    };
    for (kind, codec) in [
        ("none", "libx264"),
        ("nvenc", "h264_nvenc"),
        ("qsv", "h264_qsv"),
        ("vaapi", "h264_vaapi"),
    ] {
        spec.hw_accel = parse_hw_accel_list(kind).unwrap()[0];
        let args = build_ffmpeg_args(&spec);
        for pair in [
            ["-ss", "12.500"],
            ["-i", "http://127.0.0.1:5050/input"],
            ["-c:v", codec],
            ["-maxrate", "4500k"],
            ["-f", "hls"],
        ] {
            assert!(args.windows(2).any(|w| w == pair));
        }
        assert!(args.iter().any(|s| s.contains("scale=-2:1080")));
        assert!(!args.iter().any(|s| s == "-headers"));
        assert_eq!(args.last().unwrap(), "/tmp/test with spaces/index.m3u8");
    }
    spec.output = OutputFormat::Matroska;
    for (mode, audio) in [
        (DELIVERY_MODE_LOSSLESS_REMUX, "copy"),
        (DELIVERY_MODE_AUDIO_TRANSCODE, "aac"),
    ] {
        spec.mode = mode;
        let args = build_ffmpeg_args(&spec);
        for pair in [
            ["-c:a", audio],
            ["-c:v", "copy"],
            ["-c:s", "copy"],
            ["-c:t", "copy"],
            ["-map_chapters", "0"],
        ] {
            assert!(args.windows(2).any(|w| w == pair));
        }
    }
}

#[test]
fn settings_deny_unbounded_and_ambiguous_targets() {
    assert!(WorkerFfmpegConfig::default().validate().is_err());
    for bad in [
        "file:///tmp/x",
        "https://trusted.test/path",
        "http://user@cdn.example.test",
        "https://cdn.example.test?a=b",
    ] {
        assert!(
            WorkerFfmpegConfig {
                allowed_origins: vec![bad.into()],
                ..settings()
            }
            .validate()
            .is_err()
        );
    }
    assert!(
        WorkerFfmpegConfig {
            max_concurrent_sessions: 0,
            ..settings()
        }
        .validate()
        .is_err()
    );
    assert!(
        WorkerFfmpegConfig {
            session_ttl_secs: 0,
            ..settings()
        }
        .validate()
        .is_err()
    );
}

#[tokio::test]
async fn rpc_rejects_local_paths_untrusted_origins_and_unsafe_headers() {
    let worker = WorkerFfmpegPlugin::try_new(settings()).unwrap();
    let client = test_client(worker.server().into_router());
    let mut req = PlanTransformRequest {
        client: MessageField::some(browser_client(&["ass"], &[HDR_PROFILE_SDR])),
        limits: MessageField::some(permissive_limits()),
        ..Default::default()
    };
    let mut source = sample_stream("h264", "aac", HDR_PROFILE_SDR, 720);
    for bad in [
        "/etc/passwd",
        "file:///tmp/movie",
        "-f lavfi",
        "https://cdn.example.test.org/video",
        "http://cdn.example.test/video",
        "https://cdn.example.test:8443/video",
        "https://user@cdn.example.test/video",
    ] {
        source.stream_url = bad.into();
        req.source_stream = MessageField::some(source.clone());
        assert_eq!(
            client.plan_transform(req.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    source.stream_url = "https://cdn.example.test/movie".into();
    for (name, value) in [
        ("Host", "other.test"),
        ("Cookie", "one\r\nTwo: another"),
        ("Authorization", "bad\nvalue"),
    ] {
        source.required_headers.clear();
        source.required_headers.insert(name.into(), value.into());
        req.source_stream = MessageField::some(source.clone());
        assert_eq!(
            client.plan_transform(req.clone()).await.unwrap_err().code,
            ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        client
            .stop_transform_session(StopTransformSessionRequest::default())
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(worker.active_session_count(), 0);
}

#[tokio::test]
async fn missing_tools_fail_closed() {
    use suyori_contracts::suyori::common::v1::HealthState;
    use suyori_plugin_sdk::PluginLifecycle;
    for config in [
        WorkerFfmpegConfig {
            ffmpeg_bin: "nonexistent-ffmpeg".into(),
            ..settings()
        },
        WorkerFfmpegConfig {
            ffprobe_bin: "nonexistent-ffprobe".into(),
            ..settings()
        },
    ] {
        let worker = WorkerFfmpegPlugin::try_new(config).unwrap();
        assert_eq!(
            worker.health_check().await.state,
            HealthState::HEALTH_STATE_UNHEALTHY
        );
        let client = test_client(worker.server().into_router());
        let caps = client
            .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
            .await
            .unwrap()
            .into_view()
            .to_owned_message()
            .capabilities
            .into_option()
            .unwrap();
        assert!(!caps.supports_probe_media && !caps.supports_generate_trickplay);
        let request = ProbeMediaRequest {
            source_stream: Some(sample_stream("h264", "aac", HDR_PROFILE_SDR, 720)).into(),
            ..Default::default()
        };
        assert_eq!(
            client.probe_media(request).await.unwrap_err().code,
            ErrorCode::Unavailable
        );
        assert_eq!(worker.active_session_count(), 0);
    }
}
