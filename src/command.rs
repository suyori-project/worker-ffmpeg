//! Deterministic FFmpeg invocations. No upstream URL or header enters argv.
mod hls;

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use suyori_contracts::suyori::common::v1::{
    DeliveryMode, DeliveryMode::*, HardwareAccelKind, HardwareAccelKind::*,
};
use tokio::process::Command;

use crate::{
    DEFAULT_HLS_SEGMENT_SECS, OutputFormat, WorkerFfmpegConfig, plan::normalize_codec_name,
};

pub(crate) use hls::{HlsRunnerInvocation, hls_runner_args};

/// The loopback relay is the only URL accepted by the subprocess. Do not let
/// an upstream playlist or a nested resource select another protocol.
pub(crate) fn input_args(port: u16) -> Vec<String> {
    vec![
        "-protocol_whitelist".into(),
        "http,tcp".into(),
        "-format_whitelist".into(),
        "matroska,webm,mov,mp4,m4a,3gp,3g2,mj2,mpegts,avi,ogg".into(),
        "-i".into(),
        format!("http://127.0.0.1:{port}/input"),
    ]
}

/// Parameters needed by the encoder after source validation and policy selection.
pub struct FfmpegInvocation<'a> {
    /// Port of a worker-owned, session-specific HTTP relay.
    pub input_port: u16,
    /// Policy-selected mode.
    pub mode: DeliveryMode,
    /// Output format supported by the client.
    pub output: OutputFormat,
    /// A verified hardware encoder or software.
    pub hw_accel: HardwareAccelKind,
    /// VA-API / QSV device path.
    pub vaapi_device: &'a str,
    /// Optional output bitrate ceiling in kbps.
    pub max_video_bitrate_kbps: Option<u32>,
    /// Target height if downscaling is required.
    pub scale_height: Option<u32>,
    /// Whether HDR needs to be mapped to SDR during a video transcode.
    pub tone_map: bool,
    /// Requested maximum audio channels, zero means unspecified.
    pub max_channels: u32,
    /// Seek offset in seconds.
    pub start_position_seconds: f64,
    /// Private output directory.
    pub output_dir: &'a Path,
}

pub(super) fn encoder(
    kind: HardwareAccelKind,
    device: &str,
    scale: Option<u32>,
    tonemap: bool,
) -> (Vec<String>, Vec<String>) {
    let mut init = Vec::new();
    let mut filters = Vec::new();
    if tonemap {
        filters.push("zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=tonemap=hable:desat=0,zscale=t=bt709:m=bt709:r=tv".into());
    }
    if let Some(height) = scale {
        filters.push(format!("scale=-2:{}", height & !1));
    }
    let (name, preset) = match kind {
        HARDWARE_ACCEL_KIND_VAAPI => {
            init.extend(["-vaapi_device".into(), device.into()]);
            filters.push("format=nv12,hwupload".into());
            ("h264_vaapi", None)
        }
        HARDWARE_ACCEL_KIND_QSV => {
            init.extend(["-qsv_device".into(), device.into()]);
            filters.push("format=nv12".into());
            ("h264_qsv", None)
        }
        HARDWARE_ACCEL_KIND_NVENC => {
            filters.push("format=yuv420p".into());
            ("h264_nvenc", Some("p4"))
        }
        _ => {
            filters.push("format=yuv420p".into());
            ("libx264", Some("veryfast"))
        }
    };
    let mut args = vec!["-vf".into(), filters.join(","), "-c:v".into(), name.into()];
    if let Some(value) = preset {
        args.extend(["-preset".into(), value.into()]);
    }
    (init, args)
}

/// Always decouple subtitle sidecar extraction across all transform modes so
/// subtitles extract at network speed from `t=0.0` independent of media seeks.
pub(crate) fn should_decouple_subtitles(
    _mode: DeliveryMode,
    assets: &crate::assets::Extraction,
) -> bool {
    assets.has_subtitles()
}

/// Build shell-free arguments for a validated transform.
pub fn build_ffmpeg_args(spec: &FfmpegInvocation<'_>) -> Vec<String> {
    session_args(spec, &crate::assets::Extraction::default(), None)
}

/// Build shell-free arguments for lightweight full-episode subtitle-only sidecar
/// extraction anchored at `t=0.0`, writing into staged `.part` files.
pub(crate) fn subtitle_args(
    input_port: u16,
    output_dir: &Path,
    assets: &crate::assets::Extraction,
) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".into(),
        "-loglevel".into(),
        "error".into(),
        "-nostdin".into(),
        "-y".into(),
        "-vn".into(),
        "-an".into(),
        "-dn".into(),
    ];
    args.extend(input_args(input_port));
    assets.map_subtitles_staged(&mut args, output_dir);
    args
}

pub(crate) fn session_args(
    spec: &FfmpegInvocation<'_>,
    assets: &crate::assets::Extraction,
    source_video_codec: Option<&str>,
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
        args.extend(["-ss".into(), format!("{:.3}", spec.start_position_seconds)]);
    }
    assets.dump_fonts(&mut args, spec.output_dir);
    args.extend(input_args(spec.input_port));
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
    } else {
        args.extend(["-c:v".into(), "copy".into()]);
        if matches!(
            spec.output,
            OutputFormat::Mp4 | OutputFormat::FragmentedMp4 | OutputFormat::HlsFmp4
        ) && source_video_codec.is_some_and(|c| normalize_codec_name(c) == "hevc")
        {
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

    match spec.output {
        OutputFormat::Matroska => {
            if video {
                args.extend(["-force_key_frames".into(), "expr:gte(t,n_forced*2)".into()]);
            }
            args.extend(
                [
                    "-map",
                    "0:s?",
                    "-map",
                    "0:t?",
                    "-c:s",
                    "copy",
                    "-c:t",
                    "copy",
                    "-map_chapters",
                    "0",
                    "-flush_packets",
                    "1",
                    "-f",
                    "matroska",
                ]
                .map(str::to_owned),
            );
        }
        OutputFormat::Webm => {
            if video {
                args.extend(["-force_key_frames".into(), "expr:gte(t,n_forced*2)".into()]);
            }
            args.extend([
                "-flush_packets".into(),
                "1".into(),
                "-f".into(),
                "webm".into(),
            ]);
        }
        OutputFormat::Mp4 | OutputFormat::FragmentedMp4 => {
            if video {
                args.extend(["-force_key_frames".into(), "expr:gte(t,n_forced*2)".into()]);
            }
            args.extend(
                [
                    "-map_chapters",
                    "0",
                    "-movflags",
                    "+frag_keyframe+delay_moov+default_base_moof",
                    "-flush_packets",
                    "1",
                    "-f",
                    "mp4",
                ]
                .map(str::to_owned),
            );
        }
        OutputFormat::Hls | OutputFormat::HlsFmp4 => {
            if video {
                args.extend([
                    "-force_key_frames".into(),
                    format!("expr:gte(t,n_forced*{DEFAULT_HLS_SEGMENT_SECS})"),
                ]);
            }
            args.extend([
                "-f".into(),
                "hls".into(),
                "-hls_time".into(),
                DEFAULT_HLS_SEGMENT_SECS.to_string(),
                "-hls_playlist_type".into(),
                "event".into(),
                "-hls_flags".into(),
                "independent_segments+temp_file".into(),
            ]);
            if spec.output == OutputFormat::HlsFmp4 {
                args.extend([
                    "-hls_segment_type".into(),
                    "fmp4".into(),
                    "-hls_fmp4_init_filename".into(),
                    "init.mp4".into(),
                    "-hls_segment_filename".into(),
                    spec.output_dir
                        .join("seg_%05d.m4s")
                        .to_string_lossy()
                        .into_owned(),
                ]);
            } else {
                args.extend([
                    "-hls_segment_filename".into(),
                    spec.output_dir
                        .join("seg_%05d.ts")
                        .to_string_lossy()
                        .into_owned(),
                ]);
            }
        }
    }
    args.push(
        spec.output_dir
            .join(spec.output.filename())
            .to_string_lossy()
            .into_owned(),
    );
    if !should_decouple_subtitles(spec.mode, assets) {
        assets.map_subtitles(&mut args, spec.output_dir);
    }
    args
}

pub(crate) async fn available_encoders(config: &WorkerFfmpegConfig) -> Vec<HardwareAccelKind> {
    let mut usable = Vec::new();
    for &kind in &config.hw_accel {
        let (init, args) = encoder(kind, &config.vaapi_device, None, false);
        let mut command = Command::new(&config.ffmpeg_bin);
        command
            .args([
                "-nostdin",
                "-hide_banner",
                "-loglevel",
                "error",
                "-filter_threads",
                "1",
            ])
            .args(init)
            .args([
                "-f",
                "lavfi",
                "-i",
                "color=s=128x128:d=0.1",
                "-frames:v",
                "1",
            ])
            .args(args)
            .args(["-threads", "1", "-f", "null", "-"]);
        if success(&mut command).await {
            usable.push(kind);
        }
    }
    usable
}

pub(crate) async fn success(command: &mut Command) -> bool {
    let status = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .status();
    matches!(tokio::time::timeout(Duration::from_secs(4), status).await, Ok(Ok(result)) if result.success())
}

#[cfg(test)]
mod tests;
