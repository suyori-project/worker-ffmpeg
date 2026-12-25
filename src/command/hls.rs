//! Dynamic VOD HLS FFmpeg runner argument builder.
use std::path::Path;

use suyori_contracts::suyori::common::v1::{DeliveryMode, DeliveryMode::*, HardwareAccelKind};

use crate::{DEFAULT_HLS_SEGMENT_SECS, plan::normalize_codec_name};

use super::{encoder, input_args};

/// Parameters for spawning a single generation of a dynamic VOD HLS runner.
pub(crate) struct HlsRunnerInvocation<'a> {
    pub input_port: u16,
    pub mode: DeliveryMode,
    pub hw_accel: HardwareAccelKind,
    pub vaapi_device: &'a str,
    pub source_video_codec: &'a str,
    pub max_video_bitrate_kbps: Option<u32>,
    pub scale_height: Option<u32>,
    pub tone_map: bool,
    pub max_channels: u32,
    pub start_position_seconds: f64,
    pub start_number: usize,
    pub init_filename: &'a str,
    pub playlist_filename: &'a str,
    pub output_dir: &'a Path,
}

/// Build shell-free arguments for a dynamic VOD HLS fMP4 runner generation.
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
    let video = spec.mode == DELIVERY_MODE_VIDEO_TRANSCODE;
    let (init, encode) = encoder(
        spec.hw_accel,
        spec.vaapi_device,
        spec.scale_height,
        spec.tone_map,
    );
    if video {
        args.extend(init);
    }
    if spec.start_position_seconds > 0.0 {
        if !video {
            args.push("-noaccurate_seek".into());
        }
        args.extend(["-ss".into(), format!("{:.6}", spec.start_position_seconds)]);
    }
    if let Some(assets) = fonts {
        assets.dump_fonts(&mut args, spec.output_dir);
    }
    args.extend(input_args(spec.input_port));
    if !video && spec.start_position_seconds > 0.0 {
        args.push("-copyts".into());
    }
    args.extend(["-map".into(), "0:V:0".into(), "-map".into(), "0:a:0".into()]);
    if video {
        args.extend(encode);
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
    if spec.mode == DELIVERY_MODE_LOSSLESS_REMUX {
        args.extend(["-c:a".into(), "copy".into()]);
    } else {
        args.extend(["-c:a".into(), "aac".into(), "-b:a".into(), "192k".into()]);
        if (1..=2).contains(&spec.max_channels) {
            args.extend(["-ac".into(), spec.max_channels.to_string()]);
        }
    }
    if video && spec.start_position_seconds > 0.0 {
        args.extend([
            "-output_ts_offset".into(),
            format!("{:.6}", spec.start_position_seconds),
        ]);
    }
    args.extend([
        "-hls_segment_options".into(),
        "movflags=+frag_discont".into(),
        "-f".into(),
        "hls".into(),
        "-hls_time".into(),
        DEFAULT_HLS_SEGMENT_SECS.to_string(),
        "-hls_playlist_type".into(),
        "event".into(),
        "-hls_flags".into(),
        "independent_segments+temp_file".into(),
        "-hls_segment_type".into(),
        "fmp4".into(),
        "-hls_fmp4_init_filename".into(),
        spec.init_filename.into(),
        "-start_number".into(),
        spec.start_number.to_string(),
        "-hls_segment_filename".into(),
        spec.output_dir
            .join("seg_%05d.m4s")
            .to_string_lossy()
            .into_owned(),
        spec.output_dir
            .join(spec.playlist_filename)
            .to_string_lossy()
            .into_owned(),
    ]);
    args
}
