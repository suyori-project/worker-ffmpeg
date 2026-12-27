//! Dynamic VOD HLS FFmpeg runner argument builder.
use std::path::Path;

use suyori_contracts::suyori::common::v1::{DeliveryMode, DeliveryMode::*, HardwareAccelKind};

use crate::{DEFAULT_HLS_SEGMENT_SECS, hls::HlsStreamKind, plan::normalize_codec_name};

use super::{encoder, input_args};

/// Parameters for spawning a single generation of a dynamic VOD HLS runner.
pub(crate) struct HlsRunnerInvocation<'a> {
    pub input_port: u16,
    pub stream_kind: HlsStreamKind,
    pub source_audio_ordinal: usize,
    pub mode: DeliveryMode,
    pub hw_accel: HardwareAccelKind,
    pub vaapi_device: &'a str,
    pub source_video_codec: &'a str,
    pub max_video_bitrate_kbps: Option<u32>,
    pub scale_height: Option<u32>,
    pub tone_map: bool,
    pub max_channels: u32,
    pub start_position_seconds: f64,
    pub seek_target_seconds: f64,
    pub start_number: usize,
    pub split_times: &'a [f64],
    pub init_filename: &'a str,
    pub playlist_filename: &'a str,
    pub output_dir: &'a Path,
}

/// Build shell-free arguments for an exact-boundary VOD HLS fMP4 runner generation.
pub(crate) fn hls_runner_args(
    spec: &HlsRunnerInvocation<'_>,
    fonts: Option<&crate::assets::Extraction>,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".into(),
        "-loglevel".into(),
        "error".into(),
        "-nostdin".into(),
        "-y".into(),
        "-filter_threads".into(),
        "2".into(),
    ];

    match spec.stream_kind {
        HlsStreamKind::Audio(_) => append_audio_only_args(&mut args, spec),
        HlsStreamKind::Muxed | HlsStreamKind::Video => {
            append_video_or_muxed_args(&mut args, spec, fonts);
        }
    }

    append_segment_muxer_args(&mut args, spec);
    args
}

fn append_audio_only_args(args: &mut Vec<String>, spec: &HlsRunnerInvocation<'_>) {
    let copy_audio = spec.mode == DELIVERY_MODE_LOSSLESS_REMUX;
    let seeking = spec.start_number > 0 && spec.start_position_seconds > 0.0;

    if seeking {
        if copy_audio {
            let pre_seek = (spec.start_position_seconds - 0.1).max(0.0);
            args.extend(["-ss".into(), format!("{pre_seek:.6}")]);
        } else {
            args.extend(["-ss".into(), format!("{:.6}", spec.start_position_seconds)]);
        }
    }

    args.extend(input_args(spec.input_port));
    args.push("-copyts".into());
    args.extend(["-avoid_negative_ts".into(), "disabled".into()]);
    args.extend([
        "-map".into(),
        format!("0:a:{}", spec.source_audio_ordinal),
        "-vn".into(),
        "-sn".into(),
        "-dn".into(),
    ]);

    if copy_audio {
        if seeking {
            args.extend([
                "-ss".into(),
                format!("{:.6}", spec.start_position_seconds),
                "-output_ts_offset".into(),
                format!("{:.6}", spec.start_position_seconds),
            ]);
        }
        args.extend(["-c:a".into(), "copy".into()]);
    } else {
        if spec.start_number == 0 {
            // Trim the first 32ms on gen_0 so AAC's -1024-sample priming frame
            // lands at a non-negative tfdt while preserving -copyts A/V sync.
            args.extend(["-af".into(), "atrim=start=0.032".into()]);
        }
        args.extend(["-c:a".into(), "aac".into(), "-b:a".into(), "192k".into()]);
        if (1..=2).contains(&spec.max_channels) {
            args.extend(["-ac".into(), spec.max_channels.to_string()]);
        }
    }
}

fn append_video_or_muxed_args(
    args: &mut Vec<String>,
    spec: &HlsRunnerInvocation<'_>,
    fonts: Option<&crate::assets::Extraction>,
) {
    let video_transcode = spec.mode == DELIVERY_MODE_VIDEO_TRANSCODE;
    let muxed = spec.stream_kind == HlsStreamKind::Muxed;
    let (init, encode) = encoder(
        spec.hw_accel,
        spec.vaapi_device,
        spec.scale_height,
        spec.tone_map,
    );
    if video_transcode {
        args.extend(init);
        if spec.start_position_seconds > 0.0 {
            args.extend(["-ss".into(), format!("{:.6}", spec.start_position_seconds)]);
        }
    } else if spec.start_number > 0 && spec.start_position_seconds > 0.0 {
        args.push("-noaccurate_seek".into());
        args.extend(["-ss".into(), format!("{:.6}", spec.seek_target_seconds)]);
    }
    if let Some(assets) = fonts {
        assets.dump_fonts(args, spec.output_dir);
    }
    args.extend(input_args(spec.input_port));
    if !video_transcode {
        // Keep a unified timestamp base across gen 0 (t=0) and seek generations.
        args.push("-copyts".into());
    }
    // Prevent avoid_negative_ts from shifting only gen 0 (t=0) by an extra
    // B-frame reorder delay relative to seek generations.
    args.extend(["-avoid_negative_ts".into(), "disabled".into()]);
    if muxed {
        args.extend(["-map".into(), "0:V:0".into(), "-map".into(), "0:a:0".into()]);
    } else {
        args.extend([
            "-map".into(),
            "0:V:0".into(),
            "-an".into(),
            "-sn".into(),
            "-dn".into(),
        ]);
    }
    if video_transcode {
        args.extend(encode);
        // Disable B-frame reordering in fragmented empty_moov HLS transcode so
        // video PTS matches playlist boundaries and audio/ASS timestamps without
        // an elst edit list (eliminates +83ms reorder shift + lookahead latency).
        args.extend(["-bf".into(), "0".into()]);
        args.extend(["-threads".into(), "4".into()]);
        if let Some(kbps) = spec.max_video_bitrate_kbps.filter(|b| *b > 0) {
            args.extend([
                "-b:v".into(),
                format!("{kbps}k"),
                "-maxrate".into(),
                format!("{kbps}k"),
                "-bufsize".into(),
                format!("{}k", kbps.saturating_mul(2)),
            ]);
        }
        args.extend([
            "-force_key_frames".into(),
            format!("expr:gte(t,n_forced*{DEFAULT_HLS_SEGMENT_SECS})"),
        ]);
    } else {
        args.extend(["-c:v".into(), "copy".into()]);
        if normalize_codec_name(spec.source_video_codec) == "hevc" {
            args.extend(["-tag:v".into(), "hvc1".into()]);
        }
    }
    if muxed {
        if spec.mode == DELIVERY_MODE_LOSSLESS_REMUX {
            args.extend(["-c:a".into(), "copy".into()]);
        } else {
            if spec.start_number == 0 {
                // Trim the first 32ms on gen_0 so AAC's -1024-sample priming frame
                // lands at a non-negative tfdt while preserving -copyts A/V sync.
                args.extend(["-af".into(), "atrim=start=0.032".into()]);
            }
            args.extend(["-c:a".into(), "aac".into(), "-b:a".into(), "192k".into()]);
            if (1..=2).contains(&spec.max_channels) {
                args.extend(["-ac".into(), spec.max_channels.to_string()]);
            }
        }
    }
    if video_transcode && spec.start_position_seconds > 0.0 {
        args.extend([
            "-output_ts_offset".into(),
            format!("{:.6}", spec.start_position_seconds),
        ]);
    }
}

fn append_segment_muxer_args(args: &mut Vec<String>, spec: &HlsRunnerInvocation<'_>) {
    args.extend([
        "-f".into(),
        "segment".into(),
        "-segment_format".into(),
        "mp4".into(),
        "-segment_format_options".into(),
        "movflags=+frag_keyframe+empty_moov+default_base_moof+frag_discont+delay_moov".into(),
        "-segment_header_filename".into(),
        spec.output_dir
            .join(spec.init_filename)
            .to_string_lossy()
            .into_owned(),
        "-individual_header_trailer".into(),
        "0".into(),
        "-segment_list".into(),
        spec.output_dir
            .join(spec.playlist_filename)
            .to_string_lossy()
            .into_owned(),
        "-segment_list_type".into(),
        "m3u8".into(),
        "-segment_list_flags".into(),
        "+live".into(),
        "-segment_start_number".into(),
        spec.start_number.to_string(),
    ]);
    if spec.split_times.is_empty() {
        args.extend(["-segment_time".into(), "86400".into()]);
    } else {
        let joined = spec
            .split_times
            .iter()
            .map(|t| format!("{t:.6}"))
            .collect::<Vec<_>>()
            .join(",");
        args.extend([
            "-segment_time_delta".into(),
            "0.05".into(),
            "-segment_times".into(),
            joined,
        ]);
    }
    args.push(
        spec.output_dir
            .join(spec.stream_kind.segment_pattern())
            .to_string_lossy()
            .into_owned(),
    );
}
