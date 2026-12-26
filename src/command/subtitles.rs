//! FFmpeg command builders for single-pass and resume-anchored two-pass
//! decoupled subtitle extraction.
use std::path::Path;

use super::input_args;
use crate::assets::{
    BACKFILL_OVERLAP_SECS, Extraction, RESUME_SUBTITLE_LOOKBACK_SECS,
    RESUME_SUBTITLE_THRESHOLD_SECS,
};

/// Build shell-free arguments for lightweight full-episode subtitle-only sidecar
/// extraction anchored at `t=0.0`, writing into staged `.part` files.
pub(crate) fn subtitle_args(
    input_port: u16,
    output_dir: &Path,
    assets: &Extraction,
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

/// Build shell-free arguments for Pass 1 of a resume-anchored subtitle extract
/// (`max(0.0, start - 20.0) -> EOF`), preserving original timestamps via
/// `-copyts` and flushing packets immediately into staged `.part` files.
pub(crate) fn subtitle_resume_args(
    input_port: u16,
    output_dir: &Path,
    assets: &Extraction,
    start_position_seconds: f64,
) -> Vec<String> {
    let seek = (start_position_seconds - RESUME_SUBTITLE_LOOKBACK_SECS).max(0.0);
    let mut args = vec![
        "-hide_banner".into(),
        "-loglevel".into(),
        "error".into(),
        "-nostdin".into(),
        "-y".into(),
        "-noaccurate_seek".into(),
        "-ss".into(),
        format!("{seek:.3}"),
    ];
    args.extend(input_args(input_port));
    args.extend(["-copyts".into(), "-vn".into(), "-an".into(), "-dn".into()]);
    assets.map_subtitles_staged(&mut args, output_dir);
    args
}

/// Build shell-free arguments for Pass 2 backfill (`0.0 -> start + 5.0`),
/// writing into staged `.backfill` files while Pass 1 `.part` remains readable.
pub(crate) fn subtitle_backfill_args(
    input_port: u16,
    output_dir: &Path,
    assets: &Extraction,
    start_position_seconds: f64,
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
    assets.map_subtitles_backfill(
        &mut args,
        output_dir,
        start_position_seconds + BACKFILL_OVERLAP_SECS,
    );
    args
}

/// Select single-pass (`start <= 10.0s`) or resume-anchored Pass 1 (`start > 10.0s`).
pub(crate) fn subtitle_pass1_args(
    input_port: u16,
    output_dir: &Path,
    assets: &Extraction,
    start_position_seconds: f64,
) -> Vec<String> {
    if start_position_seconds > RESUME_SUBTITLE_THRESHOLD_SECS {
        subtitle_resume_args(input_port, output_dir, assets, start_position_seconds)
    } else {
        subtitle_args(input_port, output_dir, assets)
    }
}
