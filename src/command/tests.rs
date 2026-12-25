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
fn video_transcode_decouples_subtitle_extraction_without_duplicate_outputs() {
    let assets = sample_extraction();
    let dir = Path::new("/tmp/sub-decouple-test");
    let spec = FfmpegInvocation {
        input_port: 4242,
        mode: DELIVERY_MODE_VIDEO_TRANSCODE,
        output: OutputFormat::Mp4,
        hw_accel: HARDWARE_ACCEL_KIND_NONE,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: None,
        scale_height: Some(720),
        tone_map: false,
        max_channels: 2,
        start_position_seconds: 15.25,
        output_dir: dir,
    };
    assert!(should_decouple_subtitles(spec.mode, &assets));
    assert!(!should_decouple_subtitles(
        DELIVERY_MODE_LOSSLESS_REMUX,
        &assets
    ));
    assert!(!should_decouple_subtitles(
        DELIVERY_MODE_AUDIO_TRANSCODE,
        &assets
    ));
    assert!(!should_decouple_subtitles(
        DELIVERY_MODE_VIDEO_TRANSCODE,
        &Extraction::default()
    ));

    let main = session_args(&spec, &assets);
    // Main video process dumps fonts from container header, encodes video/audio,
    // and does NOT emit competing subtitle sidecar outputs.
    assert!(main.iter().any(|a| a == "-dump_attachment:4"));
    assert!(!main.iter().any(|a| a.contains("track-2.ass")));
    assert!(!main.iter().any(|a| a.contains("track-3.vtt")));

    let sub = subtitle_args(4242, 15.25, dir, &assets);
    assert!(sub.windows(2).any(|w| w == ["-ss", "15.250"]));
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
fn remux_keeps_inline_subtitle_extraction_in_main_process() {
    let assets = sample_extraction();
    let dir = Path::new("/tmp/sub-remux-test");
    let spec = FfmpegInvocation {
        input_port: 4242,
        mode: DELIVERY_MODE_LOSSLESS_REMUX,
        output: OutputFormat::Mp4,
        hw_accel: HARDWARE_ACCEL_KIND_NONE,
        vaapi_device: "/dev/dri/renderD128",
        max_video_bitrate_kbps: None,
        scale_height: None,
        tone_map: false,
        max_channels: 2,
        start_position_seconds: 0.0,
        output_dir: dir,
    };
    let main = session_args(&spec, &assets);
    assert!(main.iter().any(|a| a == "/tmp/sub-remux-test/track-2.ass"));
    assert!(main.iter().any(|a| a == "/tmp/sub-remux-test/track-3.vtt"));
}
