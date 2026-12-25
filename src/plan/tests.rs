use super::*;

fn web() -> ClientCapabilities {
    ClientCapabilities {
        platform: " Web ".into(),
        player_engine: " HTML5-Video ".into(),
        direct_containers: vec!["mkv".into(), "mp4".into(), "webm".into()],
        video_codecs: vec!["avc1".into(), "hvc1".into(), "vp9".into(), "av01".into()],
        audio_codecs: vec!["aac".into(), "opus".into()],
        subtitle_formats: vec!["ass".into()],
        max_bit_depth: 10,
        ..Default::default()
    }
}

#[test]
fn hls_is_prioritized_across_all_transform_modes_when_advertised() {
    let mut client = web();
    client.direct_containers.push("hls".into());
    for mode in [
        DELIVERY_MODE_LOSSLESS_REMUX,
        DELIVERY_MODE_AUDIO_TRANSCODE,
        DELIVERY_MODE_VIDEO_TRANSCODE,
    ] {
        for (v, a) in [
            ("h264", "aac"),
            ("hevc", "aac"),
            ("av1", "opus"),
            ("vp9", "opus"),
        ] {
            assert_eq!(
                choose_container(&client, v, a, mode),
                Some(OutputFormat::HlsFmp4),
                "expected HlsFmp4 for {mode:?} {v}/{a}"
            );
        }
    }
}

#[test]
fn web_remux_prefers_playable_targets_and_limits_matroska_fallback() {
    let mut client = web();
    let mode = DELIVERY_MODE_LOSSLESS_REMUX;
    for codec in ["vp9", "av01"] {
        assert_eq!(
            choose_container(&client, codec, "opus", mode),
            Some(OutputFormat::Webm)
        );
    }
    for codec in ["avc", "hvc1"] {
        assert_eq!(
            choose_container(&client, codec, "aac", mode),
            Some(OutputFormat::Mp4)
        );
    }
    client.direct_containers = vec!["matroska".into()];
    for codec in ["vp9", "av1"] {
        assert_eq!(
            choose_container(&client, codec, "opus", mode),
            Some(OutputFormat::Matroska)
        );
        assert_eq!(choose_container(&client, codec, "aac", mode), None);
    }
    for codec in ["avc1", "hevc", "vp8"] {
        assert_eq!(choose_container(&client, codec, "opus", mode), None);
    }
    client.player_engine = "libmpv".into();
    client.direct_containers.push("mp4".into());
    assert_eq!(
        choose_container(&client, "hevc", "aac", mode),
        Some(OutputFormat::Matroska)
    );
}

#[test]
fn depth_limits_apply_only_to_the_selected_codec_and_player() {
    let mut client = web();
    for codec in ["avc", "avc1", "h264", "x264"] {
        assert!(!accepts_depth(&client, codec, Some(10)));
        assert!(accepts_depth(&client, codec, Some(8)));
    }
    for codec in ["hevc", "vp9", "av1"] {
        assert!(accepts_depth(&client, codec, Some(10)));
        assert!(!accepts_depth(&client, codec, Some(12)));
        assert!(!accepts_depth(&client, codec, None));
    }
    client.max_bit_depth = 0;
    assert!(accepts_depth(&client, "hevc", None));
    assert!(!accepts_depth(&client, "h264", Some(10)));
    client.player_engine = "libmpv".into();
    assert!(accepts_depth(&client, "h264", Some(10)));
    client.max_bit_depth = 8;
    assert!(!accepts_depth(&client, "hevc", Some(10)));
    assert!(!accepts_depth(&client, "h264", None));
}

#[test]
fn hdr_support_accepts_sdr_and_tone_mapping_or_matching_profile() {
    let mut client = web();
    client.hdr_profiles = vec![HdrProfile::HDR_PROFILE_HDR10.into()];
    assert!(client_supports_hdr(&client, HdrProfile::HDR_PROFILE_SDR));
    assert!(client_supports_hdr(&client, HdrProfile::HDR_PROFILE_HDR10));
    assert!(!client_supports_hdr(&client, HdrProfile::HDR_PROFILE_HLG));
    client.supports_tone_mapping = true;
    assert!(client_supports_hdr(&client, HdrProfile::HDR_PROFILE_HLG));
}
