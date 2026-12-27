use super::*;
use crate::{
    DEFAULT_MAX_FONT_BYTES, DEFAULT_MAX_FONT_TOTAL_BYTES, DEFAULT_MAX_FONTS, FontBudget,
    assets::Extraction, hls::HlsStreamKind,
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
    assert!(sub.windows(3).any(|w| {
        w == [
            "-flush_packets",
            "1",
            "/tmp/sub-decouple-test/track-2.ass.part",
        ]
    }));
    assert!(sub.windows(3).any(|w| {
        w == [
            "-flush_packets",
            "1",
            "/tmp/sub-decouple-test/track-3.vtt.part",
        ]
    }));
    assert!(!sub.iter().any(|a| a.contains("-dump_attachment")));
}

#[test]
fn resume_subtitle_args_anchor_pass1_and_backfill_pass2_above_10s() {
    let assets = sample_extraction();
    let dir = Path::new("/tmp/sub-resume-test");

    // <= 10.0s stays single-pass from t=0.0.
    let single = subtitle_pass1_args(4242, dir, &assets, 10.0);
    assert!(!single.iter().any(|a| a == "-ss"));
    assert!(!single.iter().any(|a| a == "-copyts"));

    // > 10.0s runs fast resume Pass 1 with -noaccurate_seek -ss max(0, start-20.0) before -i and -copyts.
    let pass1_clamped = subtitle_pass1_args(4242, dir, &assets, 18.0);
    assert_eq!(
        pass1_clamped,
        subtitle_resume_args(4242, dir, &assets, 18.0)
    );
    assert!(
        pass1_clamped
            .windows(3)
            .any(|w| w == ["-noaccurate_seek", "-ss", "0.000"])
    );

    let pass1 = subtitle_pass1_args(4242, dir, &assets, 35.0);
    assert_eq!(pass1, subtitle_resume_args(4242, dir, &assets, 35.0));
    let ss_pos = pass1.iter().position(|a| a == "-ss").unwrap();
    let i_pos = pass1.iter().position(|a| a == "-i").unwrap();
    assert!(ss_pos < i_pos);
    assert!(
        pass1
            .windows(3)
            .any(|w| w == ["-noaccurate_seek", "-ss", "15.000"])
    );
    assert!(pass1.iter().any(|a| a == "-copyts"));
    assert!(pass1.windows(3).any(|w| w == ["-vn", "-an", "-dn"]));
    assert!(pass1.windows(3).any(|w| {
        w == [
            "-flush_packets",
            "1",
            "/tmp/sub-resume-test/track-2.ass.part",
        ]
    }));

    // Pass 2 backfill runs from t=0.0 with per-output -to (start + 5.0) into .backfill.
    let pass2 = subtitle_backfill_args(4242, dir, &assets, 35.0);
    assert!(!pass2.iter().any(|a| a == "-ss"));
    assert!(pass2.windows(3).any(|w| w == ["-vn", "-an", "-dn"]));
    assert_eq!(
        pass2.windows(2).filter(|w| *w == ["-to", "40.000"]).count(),
        2
    );
    assert!(pass2.windows(3).any(|w| {
        w == [
            "-flush_packets",
            "1",
            "/tmp/sub-resume-test/track-2.ass.backfill",
        ]
    }));
    assert!(pass2.windows(3).any(|w| {
        w == [
            "-flush_packets",
            "1",
            "/tmp/sub-resume-test/track-3.vtt.backfill",
        ]
    }));
}

#[test]
fn hls_runner_args_preserve_timestamps_hevc_tag_and_exact_segment_boundaries() {
    let dir = Path::new("/tmp/hls-runner-test");
    // Stream-copy at t=0: no -ss, ALWAYS -copyts, exact -segment_times.
    let gen0_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Muxed,
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_LOSSLESS_REMUX,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "h264",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 0.0,
            seek_target_seconds: 0.0,
            start_number: 0,
            split_times: &[7.5, 14.0],
            init_filename: "init.mp4",
            playlist_filename: "gen_0.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(!gen0_args.iter().any(|a| a == "-ss"));
    assert!(!gen0_args.iter().any(|a| a == "-noaccurate_seek"));
    assert!(gen0_args.iter().any(|a| a == "-copyts"));
    assert!(
        gen0_args
            .windows(2)
            .any(|w| w == ["-avoid_negative_ts", "disabled"])
    );
    assert!(gen0_args.windows(2).any(|w| w == ["-f", "segment"]));
    assert!(
        gen0_args
            .windows(2)
            .any(|w| w == ["-segment_times", "7.500000,14.000000"])
    );
    assert!(
        gen0_args
            .windows(2)
            .any(|w| w == ["-segment_time_delta", "0.05"])
    );

    // Stream-copy seek: uses intra-GOP seek_target_seconds, -copyts, hvc1 tag, throwaway init.
    let copy_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Muxed,
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_AUDIO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 60.0,
            seek_target_seconds: 60.5,
            start_number: 10,
            split_times: &[6.5, 13.0],
            init_filename: "init_gen_1.mp4",
            playlist_filename: "gen_1.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(
        copy_args
            .windows(3)
            .any(|w| w == ["-noaccurate_seek", "-ss", "60.500000"])
    );
    assert!(copy_args.iter().any(|a| a == "-copyts"));
    assert!(copy_args.windows(2).any(|w| w == ["-tag:v", "hvc1"]));
    assert!(
        copy_args
            .windows(2)
            .any(|w| w == ["-segment_start_number", "10"])
    );
    assert!(copy_args.windows(2).any(|w| w
        == [
            "-segment_header_filename",
            "/tmp/hls-runner-test/init_gen_1.mp4"
        ]));
    assert!(
        copy_args
            .windows(2)
            .any(|w| w == ["-segment_list", "/tmp/hls-runner-test/gen_1.m3u8"])
    );
    assert!(
        copy_args
            .windows(2)
            .any(|w| w == ["-segment_list_flags", "+live"])
    );
    assert!(copy_args.windows(2).any(|w| {
        w == [
            "-segment_format_options",
            "movflags=+frag_keyframe+empty_moov+default_base_moof+frag_discont+delay_moov",
        ]
    }));

    // Final single segment: empty split_times emits -segment_time 86400 and NO -segment_times.
    let final_seg_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Muxed,
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_LOSSLESS_REMUX,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "h264",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 84.0,
            seek_target_seconds: 84.5,
            start_number: 14,
            split_times: &[],
            init_filename: "init_gen_2.mp4",
            playlist_filename: "gen_2.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(!final_seg_args.iter().any(|a| a == "-segment_times"));
    assert!(
        final_seg_args
            .windows(2)
            .any(|w| w == ["-segment_time", "86400"])
    );

    // Video transcode seek: accurate -ss at exact boundary, -output_ts_offset, -force_key_frames.
    let transcode_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Muxed,
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_VIDEO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: Some(4000),
            scale_height: Some(720),
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 60.0,
            seek_target_seconds: 60.5,
            start_number: 10,
            split_times: &[6.0, 12.0],
            init_filename: "init_gen_2.mp4",
            playlist_filename: "gen_2.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(!transcode_args.iter().any(|a| a == "-noaccurate_seek"));
    assert!(!transcode_args.iter().any(|a| a == "-copyts"));
    assert!(transcode_args.windows(2).any(|w| w == ["-ss", "60.000000"]));
    assert!(
        transcode_args
            .windows(2)
            .any(|w| w == ["-output_ts_offset", "60.000000"])
    );
    assert!(transcode_args.windows(2).any(|w| w == ["-bf", "0"]));
    assert!(
        transcode_args
            .windows(2)
            .any(|w| w == ["-force_key_frames", "expr:gte(t,n_forced*4)"])
    );
    assert!(
        transcode_args
            .windows(2)
            .any(|w| w == ["-segment_times", "6.000000,12.000000"])
    );
    assert!(!transcode_args.iter().any(|a| a == "-tag:v"));
}

#[test]
fn subtitle_commands_enable_ignore_readorder_for_ass_and_ssa_only() {
    let probe = serde_json::from_value(json!({
        "streams": [
            {"index": 0, "codec_type": "video", "codec_name": "h264"},
            {"index": 1, "codec_type": "audio", "codec_name": "aac"},
            {"index": 2, "codec_type": "subtitle", "codec_name": "ass"},
            {"index": 3, "codec_type": "subtitle", "codec_name": "ssa"},
            {"index": 4, "codec_type": "subtitle", "codec_name": "webvtt"}
        ]
    }))
    .unwrap();
    let client = ClientCapabilities {
        subtitle_formats: vec!["ass".into(), "ssa".into(), "webvtt".into()],
        ..Default::default()
    };
    let budget = FontBudget {
        max_fonts: DEFAULT_MAX_FONTS,
        max_font_bytes: DEFAULT_MAX_FONT_BYTES,
        max_font_total_bytes: DEFAULT_MAX_FONT_TOTAL_BYTES,
    };
    let assets = Extraction::plan(&probe, &client, OutputFormat::Mp4, true, &budget).unwrap();
    let dir = Path::new("/tmp/sub-readorder-test");

    let invocations = [
        ("single-pass", subtitle_args(4242, dir, &assets)),
        (
            "pass1-below-threshold",
            subtitle_pass1_args(4242, dir, &assets, 10.0),
        ),
        (
            "resume-pass1",
            subtitle_pass1_args(4242, dir, &assets, 35.0),
        ),
        (
            "pass2-backfill",
            subtitle_backfill_args(4242, dir, &assets, 35.0),
        ),
    ];

    for (label, args) in invocations {
        assert_eq!(
            args.windows(5)
                .filter(|w| *w == ["-f", "ass", "-ignore_readorder", "1", "-fs"])
                .count(),
            2,
            "{label}: expected -ignore_readorder 1 right after -f ass for ASS and SSA tracks: {args:?}"
        );
        assert_eq!(
            args.iter().filter(|a| *a == "-ignore_readorder").count(),
            2,
            "{label}: -ignore_readorder must not be passed for non-ASS muxers: {args:?}"
        );
        assert_eq!(
            args.windows(3)
                .filter(|w| *w == ["-f", "webvtt", "-fs"])
                .count(),
            1,
            "{label}: expected WebVTT track without -ignore_readorder before -fs: {args:?}"
        );
    }
}

#[test]
fn hls_runner_args_trims_gen0_aac_only_when_transcoding_audio() {
    let dir = Path::new("/tmp/hls-tfdt-test");
    let build = |mode: DeliveryMode, start_number: usize, start_pos: f64| {
        hls_runner_args(
            &HlsRunnerInvocation {
                input_port: 5555,
                stream_kind: HlsStreamKind::Muxed,
                source_audio_ordinal: 0,
                mode,
                hw_accel: HARDWARE_ACCEL_KIND_NONE,
                vaapi_device: "/dev/dri/renderD128",
                source_video_codec: "h264",
                max_video_bitrate_kbps: None,
                scale_height: None,
                tone_map: false,
                max_channels: 2,
                start_position_seconds: start_pos,
                seek_target_seconds: start_pos,
                start_number,
                split_times: &[4.0, 8.0],
                init_filename: if start_number == 0 {
                    "init.mp4"
                } else {
                    "init_gen_1.mp4"
                },
                playlist_filename: if start_number == 0 {
                    "gen_0.m3u8"
                } else {
                    "gen_1.m3u8"
                },
                output_dir: dir,
            },
            None,
        )
    };

    // gen_0 (start_number == 0) transcoding audio -> -af atrim=start=0.032 right before -c:a aac.
    for mode in [DELIVERY_MODE_AUDIO_TRANSCODE, DELIVERY_MODE_VIDEO_TRANSCODE] {
        let args = build(mode, 0, 0.0);
        assert!(
            args.windows(4)
                .any(|w| w == ["-af", "atrim=start=0.032", "-c:a", "aac"]),
            "expected gen_0 -af atrim=start=0.032 before -c:a aac for {mode:?}: {args:?}"
        );
    }

    // gen_0 lossless remux -> omitted (audio is stream-copied).
    let remux_gen0 = build(DELIVERY_MODE_LOSSLESS_REMUX, 0, 0.0);
    assert!(!remux_gen0.iter().any(|a| a == "-af"));
    assert!(!remux_gen0.iter().any(|a| a.contains("atrim")));

    // Seek generations (start_number > 0) -> omitted across all modes.
    for mode in [
        DELIVERY_MODE_LOSSLESS_REMUX,
        DELIVERY_MODE_AUDIO_TRANSCODE,
        DELIVERY_MODE_VIDEO_TRANSCODE,
    ] {
        for (start_number, start_pos) in [(1, 4.0), (10, 40.0)] {
            let args = build(mode, start_number, start_pos);
            assert!(
                !args.iter().any(|a| a == "-af" || a.contains("atrim")),
                "unexpected atrim on seek gen {start_number} for {mode:?}: {args:?}"
            );
        }
    }
}

#[test]
fn hls_runner_args_builds_demuxed_video_and_audio_copy_or_transcode_commands() {
    let dir = Path::new("/tmp/hls-multi-audio-test");

    // Demuxed Video runner: maps only 0:V:0 with -an -sn -dn, no audio encoder flags, outputs seg_v_%05d.m4s.
    let video_args = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Video,
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_AUDIO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 0.0,
            seek_target_seconds: 0.0,
            start_number: 0,
            split_times: &[4.0, 8.0],
            init_filename: "init_v.mp4",
            playlist_filename: "gen_v_0.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(
        video_args
            .windows(5)
            .any(|w| w == ["-map", "0:V:0", "-an", "-sn", "-dn"])
    );
    assert!(video_args.windows(2).any(|w| w == ["-c:v", "copy"]));
    assert!(video_args.windows(2).any(|w| w == ["-tag:v", "hvc1"]));
    assert!(!video_args.iter().any(|a| a == "-c:a" || a == "-af"));
    assert_eq!(
        video_args.last().map(String::as_str),
        Some("/tmp/hls-multi-audio-test/seg_v_%05d.m4s")
    );

    // Demuxed Audio lossless copy at t=0: maps 0:a:2, no -ss, -copyts, -c:a copy.
    let audio_copy_t0 = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Audio(1),
            source_audio_ordinal: 2,
            mode: DELIVERY_MODE_LOSSLESS_REMUX,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 0.0,
            seek_target_seconds: 0.0,
            start_number: 0,
            split_times: &[4.0, 8.0],
            init_filename: "init_a1_gen_1.mp4",
            playlist_filename: "gen_a1_1.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(!audio_copy_t0.iter().any(|a| a == "-ss"));
    assert!(audio_copy_t0.iter().any(|a| a == "-copyts"));
    assert!(
        audio_copy_t0
            .windows(5)
            .any(|w| w == ["-map", "0:a:2", "-vn", "-sn", "-dn"])
    );
    assert!(audio_copy_t0.windows(2).any(|w| w == ["-c:a", "copy"]));
    assert!(!audio_copy_t0.iter().any(|a| a == "-af" || a == "-tag:v"));
    assert_eq!(
        audio_copy_t0.last().map(String::as_str),
        Some("/tmp/hls-multi-audio-test/seg_a1_%05d.m4s")
    );

    // Demuxed Audio lossless copy seek to 8.0s: pre-seek 7.9s before -i, post -ss 8.0 -output_ts_offset 8.0.
    let audio_copy_seek = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Audio(1),
            source_audio_ordinal: 2,
            mode: DELIVERY_MODE_LOSSLESS_REMUX,
            hw_accel: HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 8.0,
            seek_target_seconds: 8.5,
            start_number: 2,
            split_times: &[4.0],
            init_filename: "init_a1_gen_2.mp4",
            playlist_filename: "gen_a1_2.m3u8",
            output_dir: dir,
        },
        None,
    );
    let i_pos = audio_copy_seek.iter().position(|a| a == "-i").unwrap();
    let first_ss = audio_copy_seek.iter().position(|a| a == "-ss").unwrap();
    assert!(first_ss < i_pos);
    assert_eq!(audio_copy_seek[first_ss + 1], "7.900000");
    assert!(audio_copy_seek[i_pos..].windows(6).any(|w| w
        == [
            "-ss",
            "8.000000",
            "-output_ts_offset",
            "8.000000",
            "-c:a",
            "copy"
        ]));

    // Demuxed Audio transcode at t=0: -copyts, -af atrim=start=0.032, -c:a aac -b:a 192k -ac 2.
    let audio_tc_t0 = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Audio(0),
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_AUDIO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_VAAPI,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            start_position_seconds: 0.0,
            seek_target_seconds: 0.0,
            start_number: 0,
            split_times: &[4.0, 8.0],
            init_filename: "init_a0_gen_1.mp4",
            playlist_filename: "gen_a0_1.m3u8",
            output_dir: dir,
        },
        None,
    );
    assert!(
        !audio_tc_t0
            .iter()
            .any(|a| a == "-vaapi_device" || a == "-ss")
    );
    assert!(audio_tc_t0.iter().any(|a| a == "-copyts"));
    assert!(audio_tc_t0.windows(8).any(|w| {
        w == [
            "-af",
            "atrim=start=0.032",
            "-c:a",
            "aac",
            "-b:a",
            "192k",
            "-ac",
            "2",
        ]
    }));

    // Demuxed Audio transcode seek to 8.0s (also works under VIDEO_TRANSCODE):
    // -ss 8.0 before -i, -copyts after -i, no atrim, -c:a aac -b:a 192k.
    let audio_tc_seek = hls_runner_args(
        &HlsRunnerInvocation {
            input_port: 5555,
            stream_kind: HlsStreamKind::Audio(0),
            source_audio_ordinal: 0,
            mode: DELIVERY_MODE_VIDEO_TRANSCODE,
            hw_accel: HARDWARE_ACCEL_KIND_VAAPI,
            vaapi_device: "/dev/dri/renderD128",
            source_video_codec: "hevc",
            max_video_bitrate_kbps: Some(4000),
            scale_height: Some(720),
            tone_map: true,
            max_channels: 0,
            start_position_seconds: 8.0,
            seek_target_seconds: 8.5,
            start_number: 2,
            split_times: &[4.0],
            init_filename: "init_a0_gen_2.mp4",
            playlist_filename: "gen_a0_2.m3u8",
            output_dir: dir,
        },
        None,
    );
    let i_pos = audio_tc_seek.iter().position(|a| a == "-i").unwrap();
    let ss_pos = audio_tc_seek.iter().position(|a| a == "-ss").unwrap();
    assert!(ss_pos < i_pos);
    assert_eq!(audio_tc_seek[ss_pos + 1], "8.000000");
    assert!(
        !audio_tc_seek
            .iter()
            .any(|a| a == "-vaapi_device" || a == "-af" || a == "-ac")
    );
    assert!(audio_tc_seek.iter().any(|a| a == "-copyts"));
    assert!(
        audio_tc_seek
            .windows(4)
            .any(|w| w == ["-c:a", "aac", "-b:a", "192k"])
    );
}
