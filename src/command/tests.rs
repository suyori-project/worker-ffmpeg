use super::*;
use crate::{
    DEFAULT_MAX_FONT_BYTES, DEFAULT_MAX_FONT_TOTAL_BYTES, DEFAULT_MAX_FONTS, FontBudget,
    assets::Extraction,
};
use serde_json::json;
use suyori_contracts::suyori::common::v1::ClientCapabilities;

fn sample_extraction() -> Extraction {
    let probe = serde_json::from_value(json!({
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "hevc"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac"},
            {"index": 2, "codec_type": "subtitle", "codec_name": "ass"},
            {"index": 3, "codec_type": "subtitle", "codec_name": "webvtt"},
            {"index": 4, "codec_type": "attachment", "codec_name": "ttf", "extradata_size": 1024}
        ]
    }))
    .unwrap();
    let client = ClientCapabilities {
        subtitle_formats: vec!["ass".into(), "webvtt".into()],
        ..Default::default()
    };
    let budget = FontBudget {
        max_fonts: DEFAULT_MAX_FONTS,
        max_font_bytes: DEFAULT_MAX_FONT_BYTES,
        max_font_total_bytes: DEFAULT_MAX_FONT_TOTAL_BYTES,
    };
    Extraction::plan(&probe, &client, OutputFormat::Mp4, true, &budget).unwrap()
}

#[test]
fn subtitles_are_always_decoupled_and_anchored_at_zero_across_all_modes() {
    let assets = sample_extraction();
    let dir = Path::new("/tmp/sub-decouple-test");
    for mode in [
        DELIVERY_MODE_LOSSLESS_REMUX,
        DELIVERY_MODE_AUDIO_TRANSCODE,
        DELIVERY_MODE_VIDEO_TRANSCODE,
    ] {
        assert!(should_decouple_subtitles(mode, &assets));
        assert!(!should_decouple_subtitles(mode, &Extraction::default()));
        let spec = FfmpegInvocation {
            input_port: 4242,
            mode,
            output: OutputFormat::Mp4,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 15.25,
            output_dir: dir,
        };
        let main = session_args(&spec, &assets, Some("hevc"));
        assert!(main.iter().any(|a| a == "-dump_attachment:4"));
        assert!(!main.iter().any(|a| a.contains("track-2.ass")));
        assert!(!main.iter().any(|a| a.contains("track-3.vtt")));
        if mode != DELIVERY_MODE_VIDEO_TRANSCODE {
            assert!(main.windows(2).any(|w| w == ["-tag:v", "hvc1"]));
        }
    }

    let sub = subtitle_args(4242, dir, &assets);
    assert!(!sub.iter().any(|a| a == "-ss"));
    assert!(sub.windows(3).any(|w| w == ["-vn", "-an", "-dn"]));
    assert!(
        sub.windows(2)
            .any(|w| w == ["-i", "http://127.0.0.1:4242/input"])
    );
    assert!(
        sub.iter()
            .any(|a| a == "/tmp/sub-decouple-test/track-2.ass.part")
    );
    assert!(
        sub.iter()
            .any(|a| a == "/tmp/sub-decouple-test/track-3.vtt.part")
    );
    assert!(!sub.iter().any(|a| a.contains("-dump_attachment")));
}

#[test]
fn hls_runner_args_preserve_timestamps_hevc_tag_and_throwaway_init_on_seek() {
    let dir = Path::new("/tmp/hls-runner-test");
    let copy_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            mode: DELIVERY_MODE_AUDIO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 60.0,
            start_number: 10,
            init_filename: "init_gen_1.mp4",
            playlist_filename: "gen_1.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(copy_args.iter().any(|a| a == "-noaccurate_seek"));
    assert!(copy_args.iter().any(|a| a == "-copyts"));
    assert!(copy_args.windows(2).any(|w| w == ["-tag:v", "hvc1"]));
    assert!(copy_args.windows(2).any(|w| w == ["-start_number", "10"]));
    assert!(
        copy_args
            .windows(2)
            .any(|w| w == ["-hls_fmp4_init_filename", "init_gen_1.mp4"])
    );
    assert!(
        copy_args
            .windows(2)
            .any(|w| w == ["-hls_segment_options", "movflags=+frag_discont"])
    );
    assert!(
        copy_args
            .windows(2)
            .any(|w| w == ["-hls_flags", "independent_segments+temp_file"])
    );

    let transcode_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            mode: DELIVERY_MODE_VIDEO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: Some(4000),
            scale_height: Some(720),
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 60.0,
            start_number: 10,
            init_filename: "init_gen_2.mp4",
            playlist_filename: "gen_2.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(
        transcode_args
            .windows(2)
            .any(|w| w == ["-output_ts_offset", "60.000000"])
    );
    assert!(
        transcode_args
            .windows(2)
            .any(|w| w == ["-force_key_frames", "expr:gte(t,n_forced*6)"])
    );
    assert!(!transcode_args.iter().any(|a| a == "-tag:v"));
}
