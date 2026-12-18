use std::path::Path;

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
    PluginServiceClient, StartTransformSessionRequest, StopTransformSessionRequest,
    TransformPolicyLimits,
};
use suyori_plugin_sdk::conformance::assert_plugin_conformance;
use suyori_worker_ffmpeg::{
    FfmpegInvocation, PLUGIN_ID, WorkerFfmpegConfig, WorkerFfmpegPlugin, build_ffmpeg_args,
    build_router, build_server_from_plugin, parse_hw_accel_list,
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

#[tokio::test]
async fn plugin_conformance_and_manifest_invariants() {
    let config = WorkerFfmpegConfig {
        hw_accel: vec![
            HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI,
            HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
        ],
        ..WorkerFfmpegConfig::dry_run()
    };

    assert_plugin_conformance(build_router(config.clone()))
        .await
        .expect("worker-ffmpeg must pass SDK plugin conformance");

    let transport = ServiceTransport::new(ConnectRpcService::new(build_router(config)));
    let base_uri: Uri = "http://localhost".parse().expect("valid URI");
    let cfg = ClientConfig::new(base_uri).with_protocol(Protocol::Connect);
    let plugin_client = PluginServiceClient::new(transport, cfg);
    let manifest = plugin_client
        .get_manifest(GetManifestRequest::default())
        .await
        .expect("GetManifest succeeds")
        .into_view()
        .to_owned_message()
        .manifest
        .into_option()
        .expect("manifest present");

    assert_eq!(manifest.id, PLUGIN_ID);
    assert_eq!(manifest.license_spdx, "AGPL-3.0-or-later");
    assert_eq!(
        manifest.categories,
        vec![EnumValue::from(
            PluginCategory::PLUGIN_CATEGORY_PLAYBACK_TRANSFORM
        )]
    );
    assert_eq!(
        manifest.supported_domains,
        vec![
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
        ]
    );
}

#[tokio::test]
async fn get_transform_capabilities_reports_config_and_active_sessions() {
    let config = WorkerFfmpegConfig {
        hw_accel: vec![
            HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV,
            HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI,
        ],
        max_concurrent_sessions: 3,
        ..WorkerFfmpegConfig::dry_run()
    };
    let client = test_client(build_router(config));
    let caps = client
        .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
        .await
        .expect("GetTransformCapabilities succeeds")
        .into_view()
        .to_owned_message()
        .capabilities
        .into_option()
        .expect("capabilities present");

    assert_eq!(caps.max_concurrent_sessions, 3);
    assert_eq!(caps.active_sessions, 0);
    assert!(caps.preserves_ass_subtitles);
    assert!(caps.preserves_embedded_fonts);
    assert!(caps.preserves_chapters);
    assert!(caps.preserves_hdr_metadata);
    assert_eq!(
        caps.supported_modes,
        vec![
            EnumValue::from(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
            EnumValue::from(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE),
            EnumValue::from(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE),
        ]
    );
    assert_eq!(
        caps.hardware_accel,
        vec![
            EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV),
            EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI),
        ]
    );
}

#[tokio::test]
async fn plan_transform_follows_strict_fidelity_cascade_and_enforces_limits() {
    let config = WorkerFfmpegConfig {
        hw_accel: vec![
            HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC,
            HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI,
        ],
        ..WorkerFfmpegConfig::dry_run()
    };
    let client = test_client(build_router(config));

    // 1. Video + audio compatible (container mismatch MKV vs MP4) -> LOSSLESS_REMUX
    let plan_remux = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "h264",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(
                &["ass", "webvtt"],
                &[HdrProfile::HDR_PROFILE_SDR],
            )),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .expect("PlanTransform remux")
        .into_view()
        .to_owned_message();
    assert!(plan_remux.feasible);
    assert_eq!(
        plan_remux.planned_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX)
    );
    assert_eq!(
        plan_remux.planned_hw_accel,
        EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE)
    );

    // 2. Video compatible, audio incompatible (FLAC) -> AUDIO_TRANSCODE (even for HDR10!)
    let plan_audio = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "h264",
                "flac",
                HdrProfile::HDR_PROFILE_HDR10,
                1080,
            )),
            client: MessageField::some(browser_client(
                &["ass"],
                &[HdrProfile::HDR_PROFILE_SDR, HdrProfile::HDR_PROFILE_HDR10],
            )),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .expect("PlanTransform audio transcode")
        .into_view()
        .to_owned_message();
    assert!(plan_audio.feasible);
    assert_eq!(
        plan_audio.planned_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE)
    );
    assert_eq!(
        plan_audio.planned_hw_accel,
        EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE)
    );

    // 3. Video incompatible (HEVC SDR) -> last-resort VIDEO_TRANSCODE selecting highest priority HW accel (NVENC over NONE)
    let plan_video = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "hevc",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(
                &["ass", "webvtt"],
                &[HdrProfile::HDR_PROFILE_SDR],
            )),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .expect("PlanTransform video transcode")
        .into_view()
        .to_owned_message();
    assert!(plan_video.feasible);
    assert_eq!(
        plan_video.planned_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert_eq!(
        plan_video.planned_hw_accel,
        EnumValue::from(HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC)
    );

    // 4. HDR10 video transcode rejected when preserve_hdr_metadata = true
    let plan_hdr_blocked = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "hevc",
                "aac",
                HdrProfile::HDR_PROFILE_HDR10,
                2160,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .expect("PlanTransform HDR blocked")
        .into_view()
        .to_owned_message();
    assert!(!plan_hdr_blocked.feasible);
    assert!(plan_hdr_blocked.reason.contains("preserve_hdr_metadata"));

    // 5. HDR10 video transcode allowed once preserve_hdr_metadata = false
    let mut allow_hdr_drop = permissive_limits();
    allow_hdr_drop.preserve_hdr_metadata = false;
    let plan_hdr_allowed = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "hevc",
                "aac",
                HdrProfile::HDR_PROFILE_HDR10,
                2160,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(allow_hdr_drop),
            ..Default::default()
        })
        .await
        .expect("PlanTransform HDR allowed when limit relaxed")
        .into_view()
        .to_owned_message();
    assert!(plan_hdr_allowed.feasible);
    assert_eq!(
        plan_hdr_allowed.planned_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );

    // 6. Video transcode rejected when preserve_ass_subtitles = true and client lacks ASS support
    let plan_ass_blocked = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "hevc",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["webvtt"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .expect("PlanTransform ASS blocked")
        .into_view()
        .to_owned_message();
    assert!(!plan_ass_blocked.feasible);
    assert!(plan_ass_blocked.reason.contains("preserve_ass_subtitles"));

    // 7. Video transcode rejected when allow_video_transcode = false
    let mut no_video_transcode = permissive_limits();
    no_video_transcode.allow_video_transcode = false;
    let plan_disabled = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(sample_stream(
                "hevc",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(no_video_transcode),
            ..Default::default()
        })
        .await
        .expect("PlanTransform disabled video transcode")
        .into_view()
        .to_owned_message();
    assert!(!plan_disabled.feasible);
}

#[test]
fn build_ffmpeg_args_generates_exact_shell_free_invocations_for_all_modes_and_hw_accels() {
    let mut stream = sample_stream("hevc", "flac", HdrProfile::HDR_PROFILE_SDR, 2160);
    stream.required_headers.insert(
        "Authorization".into(),
        "Bearer test-token\r\nX-Injected: bad".into(),
    );
    let out_dir = Path::new("/tmp/suyori-test-session");

    // 1. Lossless remux
    let remux_args = build_ffmpeg_args(&FfmpegInvocation {
        source_stream: &stream,
        mode: DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
        hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: None,
        max_height: 2160,
        start_position_seconds: 12.5,
        output_dir: out_dir,
    });
    assert!(remux_args.windows(2).any(|w| w == ["-ss", "12.500"]));
    assert!(remux_args.windows(2).any(|w| w == ["-c:v", "copy"]));
    assert!(remux_args.windows(2).any(|w| w == ["-c:a", "copy"]));
    assert!(remux_args.windows(2).any(|w| w == ["-c:s", "copy"]));
    assert!(remux_args.windows(2).any(|w| w == ["-map", "0"]));
    assert!(remux_args.windows(2).any(|w| w == ["-map_chapters", "0"]));
    // Sanitized header must not contain injected newline split
    let hdr_pos = remux_args
        .iter()
        .position(|a| a == "-headers")
        .expect("headers arg present");
    assert!(!remux_args[hdr_pos + 1].contains("\r\nX-Injected"));

    // 2. Audio transcode
    let audio_args = build_ffmpeg_args(&FfmpegInvocation {
        source_stream: &stream,
        mode: DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
        hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: None,
        max_height: 2160,
        start_position_seconds: 0.0,
        output_dir: out_dir,
    });
    assert!(audio_args.windows(2).any(|w| w == ["-c:v", "copy"]));
    assert!(audio_args.windows(2).any(|w| w == ["-c:a", "aac"]));
    assert!(audio_args.windows(2).any(|w| w == ["-b:a", "192k"]));
    assert!(audio_args.windows(2).any(|w| w == ["-c:s", "copy"]));

    // 3. VA-API video transcode with bitrate ceiling & scale
    let vaapi_args = build_ffmpeg_args(&FfmpegInvocation {
        source_stream: &stream,
        mode: DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
        hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: Some(6000),
        max_height: 1080,
        start_position_seconds: 0.0,
        output_dir: out_dir,
    });
    assert!(vaapi_args.windows(2).any(|w| w == ["-hwaccel", "vaapi"]));
    assert!(vaapi_args.windows(2).any(|w| w == ["-c:v", "h264_vaapi"]));
    assert!(vaapi_args.windows(2).any(|w| w == ["-b:v", "6000k"]));
    assert!(vaapi_args.windows(2).any(|w| w == ["-maxrate", "6000k"]));
    assert!(vaapi_args.windows(2).any(|w| w == ["-bufsize", "12000k"]));
    assert!(
        vaapi_args
            .windows(2)
            .any(|w| w == ["-vf", "scale_vaapi=w=-2:h=1080"])
    );
    assert!(vaapi_args.windows(2).any(|w| w == ["-f", "hls"]));
    assert!(vaapi_args.last().is_some_and(|p| p.ends_with("index.m3u8")));

    // 4. Intel QSV video transcode
    let qsv_args = build_ffmpeg_args(&FfmpegInvocation {
        source_stream: &stream,
        mode: DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
        hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: Some(5000),
        max_height: 1080,
        start_position_seconds: 0.0,
        output_dir: out_dir,
    });
    assert!(qsv_args.windows(2).any(|w| w == ["-hwaccel", "qsv"]));
    assert!(qsv_args.windows(2).any(|w| w == ["-c:v", "h264_qsv"]));
    assert!(qsv_args.windows(2).any(|w| w == ["-f", "hls"]));

    // 5. NVIDIA NVENC video transcode
    let nvenc_args = build_ffmpeg_args(&FfmpegInvocation {
        source_stream: &stream,
        mode: DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
        hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: None,
        max_height: 2160,
        start_position_seconds: 0.0,
        output_dir: out_dir,
    });
    assert!(nvenc_args.windows(2).any(|w| w == ["-hwaccel", "cuda"]));
    assert!(nvenc_args.windows(2).any(|w| w == ["-c:v", "h264_nvenc"]));
    assert!(nvenc_args.windows(2).any(|w| w == ["-f", "hls"]));

    // 6. Software fallback
    let sw_args = build_ffmpeg_args(&FfmpegInvocation {
        source_stream: &stream,
        mode: DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
        hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: Some(4000),
        max_height: 1080,
        start_position_seconds: 0.0,
        output_dir: out_dir,
    });
    assert!(!sw_args.iter().any(|a| a == "-hwaccel"));
    assert!(sw_args.windows(2).any(|w| w == ["-c:v", "libx264"]));
    assert!(sw_args.windows(2).any(|w| w == ["-vf", "scale=-2:1080"]));
    assert!(sw_args.windows(2).any(|w| w == ["-b:v", "4000k"]));
    assert!(sw_args.windows(2).any(|w| w == ["-f", "hls"]));
}

#[tokio::test]
async fn start_concurrency_cap_and_stop_transform_session_lifecycle() {
    let config = WorkerFfmpegConfig {
        public_base_url: "https://worker.example.test".into(),
        hw_accel: parse_hw_accel_list("vaapi,none").expect("valid hw list"),
        max_concurrent_sessions: 2,
        ..WorkerFfmpegConfig::dry_run()
    };
    let plugin = WorkerFfmpegPlugin::try_new(config).expect("valid worker");
    let router = build_server_from_plugin(plugin.clone()).into_router();
    let client = test_client(router);

    // Session 1: Audio transcode
    let s1 = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(sample_stream(
                "h264",
                "flac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            start_position_seconds: 0.0,
            ..Default::default()
        })
        .await
        .expect("session 1 starts")
        .into_view()
        .to_owned_message();
    assert!(!s1.transform_session_id.is_empty());
    assert_eq!(
        s1.active_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE)
    );
    assert!(
        s1.playlist_or_stream_url
            .starts_with("https://worker.example.test/sessions/")
    );
    assert!(s1.playlist_or_stream_url.ends_with("/audio.mkv"));
    assert_eq!(plugin.active_session_count().await, 1);
    let argv1 = plugin
        .session_argv(&s1.transform_session_id)
        .await
        .expect("argv recorded");
    assert!(argv1.windows(2).any(|w| w == ["-c:v", "copy"]));
    assert!(argv1.windows(2).any(|w| w == ["-c:a", "aac"]));

    // Session 2: Video transcode (fills capacity 2/2)
    let s2 = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(sample_stream(
                "hevc",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            start_position_seconds: 30.0,
            ..Default::default()
        })
        .await
        .expect("session 2 starts")
        .into_view()
        .to_owned_message();
    assert_ne!(s1.transform_session_id, s2.transform_session_id);
    assert_eq!(
        s2.active_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE)
    );
    assert!(s2.playlist_or_stream_url.ends_with("/index.m3u8"));
    assert_eq!(plugin.active_session_count().await, 2);

    // Session 3: Exceeds max_concurrent_sessions -> RESOURCE_EXHAUSTED
    let err = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(sample_stream(
                "h264",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            start_position_seconds: 0.0,
            ..Default::default()
        })
        .await
        .expect_err("third session must fail with RESOURCE_EXHAUSTED");
    assert_eq!(err.code, ErrorCode::ResourceExhausted);

    // Capabilities reflect active_sessions = 2
    let caps = client
        .get_transform_capabilities(GetTransformCapabilitiesRequest::default())
        .await
        .expect("capabilities while full")
        .into_view()
        .to_owned_message()
        .capabilities
        .into_option()
        .expect("caps present");
    assert_eq!(caps.active_sessions, 2);

    // Stop session 1 -> capacity frees up and session 3 now succeeds
    client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: s1.transform_session_id.clone(),
            ..Default::default()
        })
        .await
        .expect("stop session 1 succeeds");
    assert_eq!(plugin.active_session_count().await, 1);

    let s3 = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(sample_stream(
                "h264",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            start_position_seconds: 0.0,
            ..Default::default()
        })
        .await
        .expect("session 3 succeeds after stop")
        .into_view()
        .to_owned_message();
    assert_eq!(
        s3.active_mode,
        EnumValue::from(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX)
    );
    assert!(s3.playlist_or_stream_url.ends_with("/remux.mkv"));

    // Clean up remaining sessions
    for id in [s2.transform_session_id, s3.transform_session_id] {
        client
            .stop_transform_session(StopTransformSessionRequest {
                transform_session_id: id,
                ..Default::default()
            })
            .await
            .expect("stop succeeds");
    }
    assert_eq!(plugin.active_session_count().await, 0);
}

#[tokio::test]
async fn rejects_flag_injection_stream_urls_and_empty_stop_ids() {
    let client = test_client(build_router(WorkerFfmpegConfig::dry_run()));

    let mut bad_stream = sample_stream("h264", "aac", HdrProfile::HDR_PROFILE_SDR, 1080);
    bad_stream.stream_url = "-f lavfi -i testsrc".into();

    let err = client
        .plan_transform(PlanTransformRequest {
            source_stream: MessageField::some(bad_stream),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            ..Default::default()
        })
        .await
        .expect_err("leading-dash stream_url must be rejected");
    assert_eq!(err.code, ErrorCode::InvalidArgument);

    let stop_err = client
        .stop_transform_session(StopTransformSessionRequest {
            transform_session_id: "   ".into(),
            ..Default::default()
        })
        .await
        .expect_err("blank session id must be rejected");
    assert_eq!(stop_err.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn spawn_mode_reports_unavailable_and_cleans_up_on_missing_ffmpeg_binary() {
    let tmp = tempfile::tempdir().expect("create temp work dir");
    let config = WorkerFfmpegConfig {
        ffmpeg_bin: "definitely-nonexistent-ffmpeg-binary-suyori-test".into(),
        work_dir: tmp.path().to_path_buf(),
        spawn_processes: true,
        ..WorkerFfmpegConfig::default()
    };
    let plugin = WorkerFfmpegPlugin::try_new(config).expect("valid config");
    let client = test_client(build_server_from_plugin(plugin.clone()).into_router());

    let err = client
        .start_transform_session(StartTransformSessionRequest {
            source_stream: MessageField::some(sample_stream(
                "h264",
                "aac",
                HdrProfile::HDR_PROFILE_SDR,
                1080,
            )),
            client: MessageField::some(browser_client(&["ass"], &[HdrProfile::HDR_PROFILE_SDR])),
            limits: MessageField::some(permissive_limits()),
            start_position_seconds: 0.0,
            ..Default::default()
        })
        .await
        .expect_err("missing ffmpeg binary must fail with Unavailable");
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert_eq!(plugin.active_session_count().await, 0);
    let remaining: Vec<_> = std::fs::read_dir(tmp.path())
        .expect("read temp dir")
        .collect();
    assert!(
        remaining.is_empty(),
        "failed session dir must be cleaned up"
    );
}

#[tokio::test]
async fn health_check_fails_closed_when_ffmpeg_missing_and_degrades_in_dry_run() {
    use suyori_contracts::suyori::common::v1::HealthState;
    use suyori_contracts::suyori::plugin::v1::HealthCheckRequest;

    let dry_transport = ServiceTransport::new(ConnectRpcService::new(build_router(
        WorkerFfmpegConfig::dry_run(),
    )));
    let base_uri: Uri = "http://localhost".parse().expect("valid URI");
    let cfg = ClientConfig::new(base_uri.clone()).with_protocol(Protocol::Connect);
    let dry_health = PluginServiceClient::new(dry_transport, cfg.clone())
        .health_check(HealthCheckRequest::default())
        .await
        .expect("dry-run health check")
        .into_view()
        .to_owned_message();
    assert_eq!(
        dry_health.state,
        EnumValue::from(HealthState::HEALTH_STATE_DEGRADED)
    );

    let tmp = tempfile::tempdir().expect("temp dir");
    let missing_cfg = WorkerFfmpegConfig {
        ffmpeg_bin: "definitely-nonexistent-ffmpeg-binary-suyori-test".into(),
        work_dir: tmp.path().to_path_buf(),
        spawn_processes: true,
        ..WorkerFfmpegConfig::default()
    };
    let missing_transport =
        ServiceTransport::new(ConnectRpcService::new(build_router(missing_cfg)));
    let missing_health = PluginServiceClient::new(missing_transport, cfg)
        .health_check(HealthCheckRequest::default())
        .await
        .expect("missing-ffmpeg health check")
        .into_view()
        .to_owned_message();
    assert_eq!(
        missing_health.state,
        EnumValue::from(HealthState::HEALTH_STATE_UNHEALTHY)
    );
}
