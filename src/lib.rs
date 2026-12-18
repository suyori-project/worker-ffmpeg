//! Optional out-of-process FFmpeg playback transform worker plugin for Suyori.
//!
//! Implements `suyori.plugin.v1.PluginService` and
//! `suyori.plugin.v1.PlaybackTransformPluginService` (`manifest id: worker_ffmpeg`).
//!
//! Suyori core prefers direct play and CDN redirects first. When a client requires
//! container remuxing, audio-only transcoding, or last-resort hardware-accelerated
//! video transcoding, this worker plans the highest-fidelity feasible transform,
//! constructs a deterministic shell-free FFmpeg argument vector, enforces session
//! concurrency limits, and manages active transform sessions.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;

use suyori_contracts::CONTRACT_VERSION;
use suyori_contracts::buffa::{EnumValue, MessageField};
use suyori_contracts::buffa_types::google::protobuf::{Struct, value};
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, Router, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode, HardwareAccelKind, HdrProfile, MediaDomain,
};
use suyori_contracts::suyori::plugin::v1::{
    GetTransformCapabilitiesRequest, GetTransformCapabilitiesResponse, MediaStreamDescriptor,
    PlanTransformRequest, PlanTransformResponse, PlaybackTransformPluginService,
    PlaybackTransformPluginServiceExt, PluginCategory, PluginManifest,
    StartTransformSessionRequest, StartTransformSessionResponse, StopTransformSessionRequest,
    StopTransformSessionResponse, TransformCapabilities, TransformPolicyLimits,
};
use suyori_plugin_sdk::{
    ConfigValidation, HealthReport, ManifestBuilder, PluginLifecycle, PluginServer,
};
use thiserror::Error;
use tokio::process::{Child, Command};
use tokio::sync::Mutex;
use url::Url;
use uuid::Uuid;

/// Plugin manifest identifier registered with Suyori core.
pub const PLUGIN_ID: &str = "worker_ffmpeg";

/// Default `ffmpeg` binary name invoked via `tokio::process::Command`.
pub const DEFAULT_FFMPEG_BIN: &str = "ffmpeg";

/// Default public base URL used to build session playlist and stream URLs.
pub const DEFAULT_PUBLIC_BASE_URL: &str = "http://127.0.0.1:8081";

/// Default maximum number of concurrent transform sessions.
pub const DEFAULT_MAX_CONCURRENT_SESSIONS: u32 = 4;

/// Default VA-API render device path on Linux hosts.
pub const DEFAULT_VAAPI_DEVICE: &str = "/dev/dri/renderD128";

/// Default HLS segment duration in seconds for video transcode output.
pub const DEFAULT_HLS_SEGMENT_SECS: u32 = 6;

/// Errors returned while loading configuration or validating worker inputs.
#[derive(Debug, Error)]
pub enum WorkerFfmpegError {
    /// Invalid configuration parameter.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// Invalid or disallowed media source URL.
    #[error("invalid source stream URL: {0}")]
    InvalidSourceUrl(String),
}

/// Runtime configuration for [`WorkerFfmpegPlugin`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFfmpegConfig {
    /// Path or executable name for the external `ffmpeg` binary (`FFMPEG_BIN`).
    pub ffmpeg_bin: String,
    /// Public base URL used to assemble `playlist_or_stream_url` (`SUYORI_WORKER_PUBLIC_BASE_URL`).
    pub public_base_url: String,
    /// Ordered hardware accelerator capabilities (`SUYORI_WORKER_HW_ACCEL`).
    pub hw_accel: Vec<HardwareAccelKind>,
    /// Maximum concurrent transform sessions (`SUYORI_WORKER_MAX_SESSIONS`).
    pub max_concurrent_sessions: u32,
    /// Render node device path for VA-API encoding (`SUYORI_WORKER_VAAPI_DEVICE`).
    pub vaapi_device: String,
    /// Ephemeral base directory for per-session output streams and HLS segments.
    pub work_dir: PathBuf,
    /// Whether `StartTransformSession` spawns real `ffmpeg` child processes.
    ///
    /// Defaults to `true` in production binaries and `false` via [`Self::dry_run`] for tests.
    pub spawn_processes: bool,
}

impl Default for WorkerFfmpegConfig {
    fn default() -> Self {
        Self {
            ffmpeg_bin: DEFAULT_FFMPEG_BIN.to_owned(),
            public_base_url: DEFAULT_PUBLIC_BASE_URL.to_owned(),
            hw_accel: vec![HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE],
            max_concurrent_sessions: DEFAULT_MAX_CONCURRENT_SESSIONS,
            vaapi_device: DEFAULT_VAAPI_DEVICE.to_owned(),
            work_dir: std::env::temp_dir().join("suyori-worker-ffmpeg"),
            spawn_processes: true,
        }
    }
}

impl WorkerFfmpegConfig {
    /// Construct a dry-run configuration suitable for tests (`spawn_processes = false`).
    pub fn dry_run() -> Self {
        Self {
            spawn_processes: false,
            ..Self::default()
        }
    }

    /// Load configuration from environment variables.
    ///
    /// Supported variables:
    /// - `FFMPEG_BIN` (default `ffmpeg`)
    /// - `SUYORI_WORKER_PUBLIC_BASE_URL` (default `http://127.0.0.1:8081`)
    /// - `SUYORI_WORKER_HW_ACCEL` (comma-separated `none`, `vaapi`, `qsv`, `nvenc`; default `none`)
    /// - `SUYORI_WORKER_MAX_SESSIONS` (positive integer; default `4`)
    /// - `SUYORI_WORKER_VAAPI_DEVICE` (default `/dev/dri/renderD128`)
    /// - `SUYORI_WORKER_WORK_DIR` (default `<temp_dir>/suyori-worker-ffmpeg`)
    /// - `SUYORI_WORKER_SPAWN_PROCESSES` (`true`/`false`; default `true`)
    pub fn from_env() -> Result<Self, WorkerFfmpegError> {
        let mut config = Self::default();

        if let Ok(bin) = std::env::var("FFMPEG_BIN") {
            let trimmed = bin.trim();
            if trimmed.is_empty() {
                return Err(WorkerFfmpegError::Config(
                    "FFMPEG_BIN must not be empty".into(),
                ));
            }
            config.ffmpeg_bin = trimmed.to_owned();
        }

        if let Ok(base_url) = std::env::var("SUYORI_WORKER_PUBLIC_BASE_URL") {
            let trimmed = base_url.trim().trim_end_matches('/');
            validate_http_base_url(trimmed)?;
            config.public_base_url = trimmed.to_owned();
        }

        if let Ok(raw_hw) = std::env::var("SUYORI_WORKER_HW_ACCEL") {
            config.hw_accel = parse_hw_accel_list(&raw_hw)?;
        }

        if let Ok(raw_max) = std::env::var("SUYORI_WORKER_MAX_SESSIONS") {
            let parsed: u32 = raw_max.trim().parse().map_err(|_| {
                WorkerFfmpegError::Config(
                    "SUYORI_WORKER_MAX_SESSIONS must be a positive integer".into(),
                )
            })?;
            if parsed == 0 {
                return Err(WorkerFfmpegError::Config(
                    "SUYORI_WORKER_MAX_SESSIONS must be at least 1".into(),
                ));
            }
            config.max_concurrent_sessions = parsed;
        }

        if let Ok(dev) = std::env::var("SUYORI_WORKER_VAAPI_DEVICE") {
            let trimmed = dev.trim();
            if trimmed.is_empty() {
                return Err(WorkerFfmpegError::Config(
                    "SUYORI_WORKER_VAAPI_DEVICE must not be empty".into(),
                ));
            }
            config.vaapi_device = trimmed.to_owned();
        }

        if let Ok(dir) = std::env::var("SUYORI_WORKER_WORK_DIR") {
            let trimmed = dir.trim();
            if trimmed.is_empty() {
                return Err(WorkerFfmpegError::Config(
                    "SUYORI_WORKER_WORK_DIR must not be empty".into(),
                ));
            }
            config.work_dir = PathBuf::from(trimmed);
        }

        if let Ok(raw_spawn) = std::env::var("SUYORI_WORKER_SPAWN_PROCESSES") {
            config.spawn_processes = parse_env_bool("SUYORI_WORKER_SPAWN_PROCESSES", &raw_spawn)?;
        }

        config.validate()?;
        Ok(config)
    }

    /// Validate invariants on an in-memory configuration.
    pub fn validate(&self) -> Result<(), WorkerFfmpegError> {
        if self.ffmpeg_bin.trim().is_empty() {
            return Err(WorkerFfmpegError::Config(
                "ffmpeg_bin must not be empty".into(),
            ));
        }
        validate_http_base_url(&self.public_base_url)?;
        if self.max_concurrent_sessions == 0 {
            return Err(WorkerFfmpegError::Config(
                "max_concurrent_sessions must be at least 1".into(),
            ));
        }
        if self.hw_accel.is_empty() {
            return Err(WorkerFfmpegError::Config(
                "hw_accel must declare at least one accelerator (use `none` for software)".into(),
            ));
        }
        if self
            .hw_accel
            .contains(&HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED)
        {
            return Err(WorkerFfmpegError::Config(
                "hw_accel must not contain HARDWARE_ACCEL_KIND_UNSPECIFIED".into(),
            ));
        }
        if self.vaapi_device.trim().is_empty() {
            return Err(WorkerFfmpegError::Config(
                "vaapi_device must not be empty".into(),
            ));
        }
        Ok(())
    }

    fn normalized_hw_accel(&self) -> Vec<HardwareAccelKind> {
        let mut list: Vec<HardwareAccelKind> = self
            .hw_accel
            .iter()
            .copied()
            .filter(|k| *k != HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED)
            .collect();
        if list.is_empty() {
            list.push(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE);
        }
        list
    }
}

/// Parse a single hardware acceleration string (`none`, `vaapi`, `qsv`, `nvenc`).
pub fn parse_hw_accel(raw: &str) -> Result<HardwareAccelKind, WorkerFfmpegError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "none" | "software" | "cpu" => Ok(HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE),
        "vaapi" => Ok(HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI),
        "qsv" => Ok(HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV),
        "nvenc" | "cuda" => Ok(HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC),
        other => Err(WorkerFfmpegError::Config(format!(
            "unsupported hardware accelerator `{other}` (expected one of: none, vaapi, qsv, nvenc)"
        ))),
    }
}

/// Parse a comma-separated list of hardware acceleration values, preserving order and deduplicating.
pub fn parse_hw_accel_list(raw: &str) -> Result<Vec<HardwareAccelKind>, WorkerFfmpegError> {
    let mut parsed = Vec::new();
    for item in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let kind = parse_hw_accel(item)?;
        if !parsed.contains(&kind) {
            parsed.push(kind);
        }
    }
    if parsed.is_empty() {
        return Err(WorkerFfmpegError::Config(
            "SUYORI_WORKER_HW_ACCEL must contain at least one of: none, vaapi, qsv, nvenc".into(),
        ));
    }
    Ok(parsed)
}

/// Deterministic output of [`plan_transform`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransformPlan {
    /// Whether a policy-compliant transform mode is feasible.
    pub feasible: bool,
    /// Selected delivery mode when feasible, or `DELIVERY_MODE_UNSPECIFIED` when not feasible.
    pub planned_mode: DeliveryMode,
    /// Selected hardware accelerator (`HARDWARE_ACCEL_KIND_NONE` for remux/audio-transcode).
    pub planned_hw_accel: HardwareAccelKind,
    /// Human-readable rationale explaining the selection or rejection.
    pub reason: String,
}

/// Evaluate `MediaStreamDescriptor`, `ClientCapabilities`, and `TransformPolicyLimits`
/// to select the highest-fidelity feasible transform mode.
///
/// Cascade order:
/// 1. `DELIVERY_MODE_LOSSLESS_REMUX` (copies video, audio, ASS subtitles, fonts, chapters, HDR)
/// 2. `DELIVERY_MODE_AUDIO_TRANSCODE` (copies video, HDR, and ASS subtitles untouched; transcodes audio)
/// 3. `DELIVERY_MODE_VIDEO_TRANSCODE` (last resort, using highest-priority matching HW accelerator)
///
/// Strictly enforces `limits.preserve_hdr_metadata` (blocks HDR-to-SDR video transcoding) and
/// `limits.preserve_ass_subtitles` (blocks HLS video transcoding when the client cannot consume
/// ASS/SSA subtitles without burn-in).
pub fn plan_transform(
    source_stream: &MediaStreamDescriptor,
    client: &ClientCapabilities,
    limits: &TransformPolicyLimits,
    available_hw_accel: &[HardwareAccelKind],
) -> TransformPlan {
    let source_hdr = normalized_hdr_profile(source_stream.hdr_profile);
    let source_is_hdr = is_hdr_profile(source_hdr);

    let video_codec_ok = matches_codec(&client.video_codecs, &source_stream.video_codec);
    let height_ok = client.max_height == 0
        || source_stream.height == 0
        || source_stream.height <= client.max_height;
    let hdr_ok = client_supports_hdr(client, source_hdr);
    let video_ok = video_codec_ok && height_ok && hdr_ok;
    let audio_ok = matches_codec(&client.audio_codecs, &source_stream.audio_codec);

    // Step 1: Prefer lossless container remux when video + audio are already client-compatible.
    // If lossless remux was explicitly disallowed, fall through to audio transcode next.
    if video_ok && audio_ok && limits.allow_lossless_remux {
        return TransformPlan {
            feasible: true,
            planned_mode: DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            planned_hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            reason: format!(
                "lossless remux preserves video ({}), audio ({}), ASS subtitles, fonts, chapters, and HDR metadata",
                display_or_unknown(&source_stream.video_codec),
                display_or_unknown(&source_stream.audio_codec)
            ),
        };
    }

    // Step 2: Audio-only transcode when video + HDR + height are client-compatible.
    if video_ok && limits.allow_audio_transcode {
        return TransformPlan {
            feasible: true,
            planned_mode: DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
            planned_hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            reason: format!(
                "audio-only transcode copies video ({}), HDR metadata, and ASS subtitles untouched while transcoding audio ({}) to AAC",
                display_or_unknown(&source_stream.video_codec),
                display_or_unknown(&source_stream.audio_codec)
            ),
        };
    }

    // Step 3: Last-resort video transcode with highest-priority matching hardware accelerator.
    if !limits.allow_video_transcode {
        let mut missing = Vec::new();
        if video_ok && audio_ok && !limits.allow_lossless_remux {
            missing.push("allow_lossless_remux=false");
        }
        if video_ok && !limits.allow_audio_transcode {
            missing.push("allow_audio_transcode=false");
        }
        if !video_ok {
            missing.push("client requires video transcode");
        }
        missing.push("allow_video_transcode=false");
        return TransformPlan {
            feasible: false,
            planned_mode: DeliveryMode::DELIVERY_MODE_UNSPECIFIED,
            planned_hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            reason: format!(
                "no policy-permitted transform mode available ({})",
                missing.join(", ")
            ),
        };
    }

    if limits.preserve_hdr_metadata && source_is_hdr {
        return TransformPlan {
            feasible: false,
            planned_mode: DeliveryMode::DELIVERY_MODE_UNSPECIFIED,
            planned_hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            reason: format!(
                "video transcode rejected: preserve_hdr_metadata=true prevents re-encoding {:?} stream to SDR",
                source_hdr
            ),
        };
    }

    if limits.preserve_ass_subtitles && !client_supports_ass_sidecar(client) {
        return TransformPlan {
            feasible: false,
            planned_mode: DeliveryMode::DELIVERY_MODE_UNSPECIFIED,
            planned_hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            reason: "video transcode rejected: preserve_ass_subtitles=true requires client ASS/SSA subtitle support without burn-in".into(),
        };
    }

    let selected_hw = select_highest_priority_hw_accel(available_hw_accel);
    TransformPlan {
        feasible: true,
        planned_mode: DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
        planned_hw_accel: selected_hw,
        reason: format!(
            "last-resort video transcode to HLS using {}",
            hw_accel_label(selected_hw)
        ),
    }
}

/// Pure input specification for [`build_ffmpeg_args`].
#[derive(Debug, Clone)]
pub struct FfmpegInvocation<'a> {
    /// Input media stream descriptor (URL, optional headers, dimensions).
    pub source_stream: &'a MediaStreamDescriptor,
    /// Selected transform delivery mode.
    pub mode: DeliveryMode,
    /// Selected hardware accelerator for `DELIVERY_MODE_VIDEO_TRANSCODE`.
    pub hw_accel: HardwareAccelKind,
    /// VA-API render device path (used when `hw_accel == HARDWARE_ACCEL_KIND_VAAPI`).
    pub vaapi_device: &'a str,
    /// Optional video bitrate ceiling in kbps (`TransformPolicyLimits.max_video_bitrate_kbps`).
    pub max_video_bitrate_kbps: Option<u32>,
    /// Optional maximum output video height (`ClientCapabilities.max_height`).
    pub max_height: u32,
    /// Seek offset in seconds (`StartTransformSessionRequest.start_position_seconds`).
    pub start_position_seconds: f64,
    /// Session output directory path.
    pub output_dir: &'a Path,
}

/// Build a pure, deterministic FFmpeg argument vector with zero shell interpolation.
///
/// The returned `Vec<String>` is intended to be passed directly to
/// `tokio::process::Command::args(...)` without invoking any shell.
pub fn build_ffmpeg_args(spec: &FfmpegInvocation<'_>) -> Vec<String> {
    let mut args = vec![
        "-hide_banner".to_owned(),
        "-loglevel".to_owned(),
        "warning".to_owned(),
        "-nostdin".to_owned(),
        "-y".to_owned(),
    ];

    if spec.mode == DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE {
        match spec.hw_accel {
            HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI => {
                args.extend([
                    "-hwaccel".to_owned(),
                    "vaapi".to_owned(),
                    "-hwaccel_device".to_owned(),
                    spec.vaapi_device.to_owned(),
                    "-hwaccel_output_format".to_owned(),
                    "vaapi".to_owned(),
                ]);
            }
            HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV => {
                args.extend([
                    "-hwaccel".to_owned(),
                    "qsv".to_owned(),
                    "-hwaccel_output_format".to_owned(),
                    "qsv".to_owned(),
                ]);
            }
            HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC => {
                args.extend([
                    "-hwaccel".to_owned(),
                    "cuda".to_owned(),
                    "-hwaccel_output_format".to_owned(),
                    "cuda".to_owned(),
                ]);
            }
            HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE
            | HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED => {}
        }
    }

    if spec.start_position_seconds.is_finite() && spec.start_position_seconds > 0.0 {
        args.push("-ss".to_owned());
        args.push(format!("{:.3}", spec.start_position_seconds));
    }

    if !spec.source_stream.required_headers.is_empty() {
        let mut header_entries: Vec<(&String, &String)> =
            spec.source_stream.required_headers.iter().collect();
        header_entries.sort_by_key(|(a, _)| *a);
        let mut formatted = String::new();
        for (k, v) in header_entries {
            let clean_k = sanitize_header_fragment(k);
            let clean_v = sanitize_header_fragment(v);
            if !clean_k.is_empty() {
                formatted.push_str(&clean_k);
                formatted.push_str(": ");
                formatted.push_str(&clean_v);
                formatted.push_str("\r\n");
            }
        }
        if !formatted.is_empty() {
            args.push("-headers".to_owned());
            args.push(formatted);
        }
    }

    args.push("-i".to_owned());
    args.push(spec.source_stream.stream_url.clone());

    match spec.mode {
        DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX => {
            args.extend([
                "-c:v".to_owned(),
                "copy".to_owned(),
                "-c:a".to_owned(),
                "copy".to_owned(),
                "-c:s".to_owned(),
                "copy".to_owned(),
                "-map".to_owned(),
                "0".to_owned(),
                "-map_chapters".to_owned(),
                "0".to_owned(),
                "-f".to_owned(),
                "matroska".to_owned(),
                spec.output_dir
                    .join("remux.mkv")
                    .to_string_lossy()
                    .into_owned(),
            ]);
        }
        DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE => {
            args.extend([
                "-map".to_owned(),
                "0".to_owned(),
                "-c:v".to_owned(),
                "copy".to_owned(),
                "-c:a".to_owned(),
                "aac".to_owned(),
                "-b:a".to_owned(),
                "192k".to_owned(),
                "-c:s".to_owned(),
                "copy".to_owned(),
                "-map_chapters".to_owned(),
                "0".to_owned(),
                "-f".to_owned(),
                "matroska".to_owned(),
                spec.output_dir
                    .join("audio.mkv")
                    .to_string_lossy()
                    .into_owned(),
            ]);
        }
        DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
        | DeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT
        | DeliveryMode::DELIVERY_MODE_DIRECT_STREAM
        | DeliveryMode::DELIVERY_MODE_UNSPECIFIED => {
            let needs_scale = spec.max_height > 0
                && spec.source_stream.height > 0
                && spec.source_stream.height > spec.max_height;

            match spec.hw_accel {
                HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI => {
                    if needs_scale {
                        args.push("-vf".to_owned());
                        args.push(format!("scale_vaapi=w=-2:h={}", spec.max_height));
                    }
                    args.extend(["-c:v".to_owned(), "h264_vaapi".to_owned()]);
                }
                HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV => {
                    if needs_scale {
                        args.push("-vf".to_owned());
                        args.push(format!("scale_qsv=w=-2:h={}", spec.max_height));
                    }
                    args.extend(["-c:v".to_owned(), "h264_qsv".to_owned()]);
                }
                HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC => {
                    if needs_scale {
                        args.push("-vf".to_owned());
                        args.push(format!("scale_cuda=w=-2:h={}", spec.max_height));
                    }
                    args.extend([
                        "-c:v".to_owned(),
                        "h264_nvenc".to_owned(),
                        "-preset".to_owned(),
                        "p4".to_owned(),
                    ]);
                }
                HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE
                | HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED => {
                    if needs_scale {
                        args.push("-vf".to_owned());
                        args.push(format!("scale=-2:{}", spec.max_height));
                    }
                    args.extend([
                        "-c:v".to_owned(),
                        "libx264".to_owned(),
                        "-preset".to_owned(),
                        "veryfast".to_owned(),
                        "-pix_fmt".to_owned(),
                        "yuv420p".to_owned(),
                    ]);
                }
            }

            if let Some(kbps) = spec.max_video_bitrate_kbps.filter(|&k| k > 0) {
                args.extend([
                    "-b:v".to_owned(),
                    format!("{kbps}k"),
                    "-maxrate".to_owned(),
                    format!("{kbps}k"),
                    "-bufsize".to_owned(),
                    format!("{}k", kbps.saturating_mul(2)),
                ]);
            }

            let segment_pattern = spec
                .output_dir
                .join("seg_%05d.ts")
                .to_string_lossy()
                .into_owned();
            let playlist_path = spec
                .output_dir
                .join("index.m3u8")
                .to_string_lossy()
                .into_owned();

            args.extend([
                "-c:a".to_owned(),
                "aac".to_owned(),
                "-b:a".to_owned(),
                "192k".to_owned(),
                "-sn".to_owned(),
                "-f".to_owned(),
                "hls".to_owned(),
                "-hls_time".to_owned(),
                DEFAULT_HLS_SEGMENT_SECS.to_string(),
                "-hls_playlist_type".to_owned(),
                "event".to_owned(),
                "-hls_segment_filename".to_owned(),
                segment_pattern,
                playlist_path,
            ]);
        }
    }

    args
}

#[derive(Debug)]
struct ActiveTransformSession {
    mode: DeliveryMode,
    hw_accel: HardwareAccelKind,
    argv: Vec<String>,
    session_dir: PathBuf,
    created_dir: bool,
    child: Option<Child>,
}

#[derive(Debug)]
struct Inner {
    config: WorkerFfmpegConfig,
    manifest: PluginManifest,
    sessions: Mutex<HashMap<String, ActiveTransformSession>>,
}

/// Suyori `PLUGIN_CATEGORY_PLAYBACK_TRANSFORM` worker implementing
/// `PluginLifecycle` and `PlaybackTransformPluginService`.
#[derive(Debug, Clone)]
pub struct WorkerFfmpegPlugin {
    inner: Arc<Inner>,
}

impl WorkerFfmpegPlugin {
    /// Construct a validated [`WorkerFfmpegPlugin`], returning an error on invalid config.
    pub fn try_new(config: WorkerFfmpegConfig) -> Result<Self, WorkerFfmpegError> {
        config.validate()?;
        Ok(Self::new(config))
    }

    /// Construct a [`WorkerFfmpegPlugin`] infallibly for mounting onto a ConnectRPC router.
    pub fn new(config: WorkerFfmpegConfig) -> Self {
        let manifest = build_manifest();
        Self {
            inner: Arc::new(Inner {
                config,
                manifest,
                sessions: Mutex::new(HashMap::new()),
            }),
        }
    }

    /// Return the current number of active tracked transform sessions.
    pub async fn active_session_count(&self) -> usize {
        let mut sessions = self.inner.sessions.lock().await;
        reap_exited_sessions(&mut sessions);
        sessions.len()
    }

    /// Inspect the deterministic FFmpeg argv captured for an active session.
    pub async fn session_argv(&self, session_id: &str) -> Option<Vec<String>> {
        let sessions = self.inner.sessions.lock().await;
        sessions.get(session_id).map(|s| s.argv.clone())
    }
}

/// Assemble a [`PluginServer`] pre-registered with `PluginService` and
/// `PlaybackTransformPluginService`.
pub fn build_server(config: WorkerFfmpegConfig) -> PluginServer {
    let worker = WorkerFfmpegPlugin::new(config);
    build_server_from_plugin(worker)
}

/// Assemble a [`PluginServer`] from an existing [`WorkerFfmpegPlugin`] handle.
pub fn build_server_from_plugin(worker: WorkerFfmpegPlugin) -> PluginServer {
    PluginServer::with_lifecycle(worker.clone())
        .register(move |router| Arc::new(worker).register(router))
}

/// Build an in-memory ConnectRPC [`Router`] exposing both `PluginService` and
/// `PlaybackTransformPluginService` for mounting in `plugin-runner` or tests.
pub fn build_router(config: WorkerFfmpegConfig) -> Router {
    build_server(config).into_router()
}

/// Build the validated [`PluginManifest`] for `worker_ffmpeg`.
pub fn build_manifest() -> PluginManifest {
    ManifestBuilder::new(
        PLUGIN_ID,
        "FFmpeg Playback Transform Worker",
        env!("CARGO_PKG_VERSION"),
        "AGPL-3.0-or-later",
    )
    .category(PluginCategory::PLUGIN_CATEGORY_PLAYBACK_TRANSFORM)
    .domain(MediaDomain::MEDIA_DOMAIN_ANIME)
    .domain(MediaDomain::MEDIA_DOMAIN_SHOW)
    .domain(MediaDomain::MEDIA_DOMAIN_MOVIE)
    .supports_batching(false)
    .build()
    .unwrap_or_else(|_| PluginManifest {
        id: PLUGIN_ID.to_owned(),
        name: "FFmpeg Playback Transform Worker".to_owned(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        contract_version: CONTRACT_VERSION.to_owned(),
        license_spdx: "AGPL-3.0-or-later".to_owned(),
        categories: vec![EnumValue::from(
            PluginCategory::PLUGIN_CATEGORY_PLAYBACK_TRANSFORM,
        )],
        supported_domains: vec![
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_ANIME),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_SHOW),
            EnumValue::from(MediaDomain::MEDIA_DOMAIN_MOVIE),
        ],
        egress_hosts_hint: Vec::new(),
        supports_batching: false,
        ..Default::default()
    })
}

impl PluginLifecycle for WorkerFfmpegPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.inner.manifest
    }

    async fn health_check(&self) -> HealthReport {
        let active = self.active_session_count().await;
        let max = self.inner.config.max_concurrent_sessions;
        let hw_summary = self
            .inner
            .config
            .normalized_hw_accel()
            .into_iter()
            .map(hw_accel_label)
            .collect::<Vec<_>>()
            .join(",");

        let report = if let Err(err) = self.inner.config.validate() {
            HealthReport::unhealthy(format!("invalid worker configuration: {err}"))
        } else if !self.inner.config.spawn_processes {
            HealthReport::degraded(
                "worker running in dry-run planning mode; ffmpeg process spawning is disabled",
            )
        } else {
            let ffmpeg_check = Command::new(&self.inner.config.ffmpeg_bin)
                .arg("-version")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
            match ffmpeg_check {
                Ok(status) if status.success() => {
                    if let Err(err) = std::fs::create_dir_all(&self.inner.config.work_dir) {
                        HealthReport::unhealthy(format!(
                            "work_dir `{}` is not writable: {err}",
                            self.inner.config.work_dir.display()
                        ))
                    } else if active >= max as usize {
                        HealthReport::degraded(
                            "worker at maximum concurrent transform session capacity",
                        )
                    } else {
                        HealthReport::healthy("ffmpeg binary verified and worker ready")
                    }
                }
                Ok(status) => HealthReport::unhealthy(format!(
                    "ffmpeg binary `{}` exited with status {status}",
                    self.inner.config.ffmpeg_bin
                )),
                Err(err) => HealthReport::unhealthy(format!(
                    "ffmpeg binary `{}` unavailable: {err}",
                    self.inner.config.ffmpeg_bin
                )),
            }
        };

        report
            .with_detail("active_sessions", active.to_string())
            .with_detail("max_concurrent_sessions", max.to_string())
            .with_detail("hw_accel", hw_summary)
            .with_detail(
                "spawn_processes",
                self.inner.config.spawn_processes.to_string(),
            )
    }

    async fn validate_config(&self, config: Option<&Struct>) -> ConfigValidation {
        let mut validation = ConfigValidation::ok();
        let Some(cfg) = config else {
            if let Err(err) = self.inner.config.validate() {
                validation = validation.with_error(err.to_string());
            }
            return validation;
        };

        if let Some(bin_val) = cfg.fields.get("ffmpeg_bin") {
            match &bin_val.kind {
                Some(value::Kind::StringValue(bin)) if !bin.trim().is_empty() => {}
                _ => {
                    validation =
                        validation.with_error("ffmpeg_bin must be a non-empty binary path or name");
                }
            }
        }

        if let Some(url_val) = cfg.fields.get("public_base_url") {
            match &url_val.kind {
                Some(value::Kind::StringValue(raw)) => {
                    if let Err(err) = validate_http_base_url(raw.trim()) {
                        validation = validation.with_error(err.to_string());
                    }
                }
                _ => {
                    validation =
                        validation.with_error("public_base_url must be a valid http/https URL");
                }
            }
        }

        if let Some(max_val) = cfg.fields.get("max_concurrent_sessions") {
            match &max_val.kind {
                Some(value::Kind::NumberValue(n))
                    if n.is_finite() && *n >= 1.0 && n.fract() == 0.0 => {}
                _ => {
                    validation =
                        validation.with_error("max_concurrent_sessions must be a positive integer");
                }
            }
        }

        if let Some(hw_val) = cfg.fields.get("hw_accel") {
            match &hw_val.kind {
                Some(value::Kind::StringValue(raw)) => {
                    if let Err(err) = parse_hw_accel_list(raw) {
                        validation = validation.with_error(err.to_string());
                    }
                }
                Some(value::Kind::ListValue(list)) => {
                    if list.values.is_empty() {
                        validation = validation.with_error("hw_accel list must not be empty");
                    }
                    for item in &list.values {
                        match &item.kind {
                            Some(value::Kind::StringValue(s)) => {
                                if let Err(err) = parse_hw_accel(s) {
                                    validation = validation.with_error(err.to_string());
                                }
                            }
                            _ => {
                                validation = validation.with_error(
                                    "hw_accel entries must be strings (none, vaapi, qsv, nvenc)",
                                );
                            }
                        }
                    }
                }
                _ => {
                    validation = validation.with_error(
                        "hw_accel must be a comma-separated string or list of accelerator names",
                    );
                }
            }
        }

        validation
    }
}

impl PlaybackTransformPluginService for WorkerFfmpegPlugin {
    async fn get_transform_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>> {
        let active_sessions = u32::try_from(self.active_session_count().await).unwrap_or(u32::MAX);
        let hardware_accel = self
            .inner
            .config
            .normalized_hw_accel()
            .into_iter()
            .map(EnumValue::from)
            .collect();

        Ok(Response::new(GetTransformCapabilitiesResponse {
            capabilities: MessageField::some(TransformCapabilities {
                supported_modes: vec![
                    EnumValue::from(DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX),
                    EnumValue::from(DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE),
                    EnumValue::from(DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE),
                ],
                hardware_accel,
                preserves_ass_subtitles: true,
                preserves_embedded_fonts: true,
                preserves_chapters: true,
                preserves_hdr_metadata: true,
                max_concurrent_sessions: self.inner.config.max_concurrent_sessions,
                active_sessions,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn plan_transform<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, PlanTransformRequest>,
    ) -> ServiceResult<impl Encodable<PlanTransformResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let source_stream = req
            .source_stream
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("source_stream is required"))?;
        validate_source_stream_url(&source_stream.stream_url)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;

        let client = req.client.into_option().unwrap_or_default();
        let limits = req.limits.into_option().unwrap_or_default();
        let available_hw = self.inner.config.normalized_hw_accel();
        let plan = plan_transform(&source_stream, &client, &limits, &available_hw);

        Ok(Response::new(PlanTransformResponse {
            feasible: plan.feasible,
            planned_mode: EnumValue::from(plan.planned_mode),
            planned_hw_accel: EnumValue::from(plan.planned_hw_accel),
            reason: plan.reason,
            ..Default::default()
        }))
    }

    async fn start_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let source_stream = req
            .source_stream
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("source_stream is required"))?;
        validate_source_stream_url(&source_stream.stream_url)
            .map_err(|err| ConnectError::invalid_argument(err.to_string()))?;

        if !req.start_position_seconds.is_finite() || req.start_position_seconds < 0.0 {
            return Err(ConnectError::invalid_argument(
                "start_position_seconds must be finite and non-negative",
            ));
        }

        let client = req.client.into_option().unwrap_or_default();
        let limits = req.limits.into_option().unwrap_or_default();
        let available_hw = self.inner.config.normalized_hw_accel();
        let plan = plan_transform(&source_stream, &client, &limits, &available_hw);

        if !plan.feasible {
            return Err(ConnectError::failed_precondition(plan.reason));
        }

        let session_id = Uuid::now_v7().to_string();
        let session_dir = self.inner.config.work_dir.join(&session_id);
        let argv = build_ffmpeg_args(&FfmpegInvocation {
            source_stream: &source_stream,
            mode: plan.planned_mode,
            hw_accel: plan.planned_hw_accel,
            vaapi_device: &self.inner.config.vaapi_device,
            max_video_bitrate_kbps: limits.max_video_bitrate_kbps,
            max_height: client.max_height,
            start_position_seconds: req.start_position_seconds,
            output_dir: &session_dir,
        });

        let mut sessions = self.inner.sessions.lock().await;
        reap_exited_sessions(&mut sessions);

        let max_sessions = self.inner.config.max_concurrent_sessions as usize;
        if sessions.len() >= max_sessions {
            return Err(ConnectError::resource_exhausted(format!(
                "worker at maximum concurrent sessions ({}/{})",
                sessions.len(),
                max_sessions
            )));
        }

        let (child, created_dir) = if self.inner.config.spawn_processes {
            tokio::fs::create_dir_all(&session_dir)
                .await
                .map_err(|err| {
                    ConnectError::internal(format!(
                        "failed to create session output directory: {err}"
                    ))
                })?;

            match Command::new(&self.inner.config.ffmpeg_bin)
                .args(&argv)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
            {
                Ok(child) => (Some(child), true),
                Err(err) => {
                    let _ = tokio::fs::remove_dir_all(&session_dir).await;
                    return Err(ConnectError::unavailable(format!(
                        "failed to spawn `{}`: {err}",
                        self.inner.config.ffmpeg_bin
                    )));
                }
            }
        } else {
            (None, false)
        };

        let playlist_or_stream_url = build_session_output_url(
            &self.inner.config.public_base_url,
            &session_id,
            plan.planned_mode,
        );

        let mut headers = HashMap::new();
        headers.insert("Cache-Control".to_owned(), "no-store".to_owned());

        tracing::info!(
            session_id = %session_id,
            mode = ?plan.planned_mode,
            hw_accel = %hw_accel_label(plan.planned_hw_accel),
            spawn_processes = self.inner.config.spawn_processes,
            active_sessions = sessions.len() + 1,
            "started playback transform session"
        );

        sessions.insert(
            session_id.clone(),
            ActiveTransformSession {
                mode: plan.planned_mode,
                hw_accel: plan.planned_hw_accel,
                argv,
                session_dir,
                created_dir,
                child,
            },
        );

        Ok(Response::new(StartTransformSessionResponse {
            transform_session_id: session_id,
            active_mode: EnumValue::from(plan.planned_mode),
            playlist_or_stream_url,
            headers: headers.into_iter().collect(),
            ..Default::default()
        }))
    }

    async fn stop_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, StopTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StopTransformSessionResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let session_id = req.transform_session_id.trim();
        if session_id.is_empty() {
            return Err(ConnectError::invalid_argument(
                "transform_session_id is required",
            ));
        }

        let removed = {
            let mut sessions = self.inner.sessions.lock().await;
            sessions.remove(session_id)
        };

        if let Some(mut session) = removed {
            if let Some(mut child) = session.child.take() {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
            if session.created_dir {
                let _ = tokio::fs::remove_dir_all(&session.session_dir).await;
            }
            tracing::info!(
                session_id = %session_id,
                mode = ?session.mode,
                hw_accel = %hw_accel_label(session.hw_accel),
                "stopped playback transform session"
            );
        }

        Ok(Response::new(StopTransformSessionResponse::default()))
    }
}

fn reap_exited_sessions(sessions: &mut HashMap<String, ActiveTransformSession>) {
    sessions.retain(|session_id, session| match &mut session.child {
        Some(child) => match child.try_wait() {
            Ok(Some(status)) => {
                tracing::info!(
                    session_id = %session_id,
                    status = %status,
                    "reaped exited ffmpeg transform process"
                );
                false
            }
            Ok(None) => true,
            Err(_) => false,
        },
        None => true,
    });
}

fn build_session_output_url(base_url: &str, session_id: &str, mode: DeliveryMode) -> String {
    let base = base_url.trim_end_matches('/');
    let leaf = match mode {
        DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX => "remux.mkv",
        DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE => "audio.mkv",
        DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
        | DeliveryMode::DELIVERY_MODE_DIRECT_REDIRECT
        | DeliveryMode::DELIVERY_MODE_DIRECT_STREAM
        | DeliveryMode::DELIVERY_MODE_UNSPECIFIED => "index.m3u8",
    };
    format!("{base}/sessions/{session_id}/{leaf}")
}

fn select_highest_priority_hw_accel(available: &[HardwareAccelKind]) -> HardwareAccelKind {
    for &kind in available {
        if matches!(
            kind,
            HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC
                | HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV
                | HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI
        ) {
            return kind;
        }
    }
    HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE
}

fn hw_accel_label(kind: HardwareAccelKind) -> &'static str {
    match kind {
        HardwareAccelKind::HARDWARE_ACCEL_KIND_VAAPI => "vaapi",
        HardwareAccelKind::HARDWARE_ACCEL_KIND_QSV => "qsv",
        HardwareAccelKind::HARDWARE_ACCEL_KIND_NVENC => "nvenc",
        HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE
        | HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED => "none",
    }
}

fn normalized_hdr_profile(raw: EnumValue<HdrProfile>) -> HdrProfile {
    match raw.as_known() {
        Some(HdrProfile::HDR_PROFILE_UNSPECIFIED) | None => HdrProfile::HDR_PROFILE_SDR,
        Some(other) => other,
    }
}

fn is_hdr_profile(profile: HdrProfile) -> bool {
    matches!(
        profile,
        HdrProfile::HDR_PROFILE_HDR10
            | HdrProfile::HDR_PROFILE_HDR10_PLUS
            | HdrProfile::HDR_PROFILE_DOLBY_VISION
            | HdrProfile::HDR_PROFILE_HLG
    )
}

fn client_supports_hdr(client: &ClientCapabilities, required: HdrProfile) -> bool {
    if client.hdr_profiles.is_empty() {
        return required == HdrProfile::HDR_PROFILE_SDR;
    }
    client
        .hdr_profiles
        .iter()
        .any(|p| normalized_hdr_profile(*p) == required)
}

fn client_supports_ass_sidecar(client: &ClientCapabilities) -> bool {
    if client.subtitle_formats.is_empty() {
        return true;
    }
    client
        .subtitle_formats
        .iter()
        .any(|fmt| fmt.eq_ignore_ascii_case("ass") || fmt.eq_ignore_ascii_case("ssa"))
}

fn matches_codec(supported: &[String], required: &str) -> bool {
    let target = required.trim();
    if target.is_empty() || supported.is_empty() {
        return false;
    }
    supported
        .iter()
        .any(|candidate| codec_alias_matches(candidate, target))
}

fn codec_alias_matches(candidate: &str, target: &str) -> bool {
    normalize_codec_name(candidate) == normalize_codec_name(target)
}

fn normalize_codec_name(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "h264" | "avc" | "avc1" | "x264" => "h264".to_owned(),
        "h265" | "hevc" | "hev1" | "hvc1" | "x265" => "hevc".to_owned(),
        "av01" | "av1" => "av1".to_owned(),
        "ac-3" | "ac3" => "ac3".to_owned(),
        "e-ac-3" | "ec-3" | "eac3" => "eac3".to_owned(),
        other => other.to_owned(),
    }
}

fn display_or_unknown(value: &str) -> &str {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        "unknown"
    } else {
        trimmed
    }
}

fn sanitize_header_fragment(raw: &str) -> String {
    raw.chars()
        .filter(|&c| c != '\r' && c != '\n' && c != '\0')
        .collect::<String>()
        .trim()
        .to_owned()
}

fn validate_http_base_url(raw: &str) -> Result<(), WorkerFfmpegError> {
    let parsed = Url::parse(raw).map_err(|err| {
        WorkerFfmpegError::Config(format!("invalid public_base_url `{raw}`: {err}"))
    })?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(WorkerFfmpegError::Config(format!(
            "public_base_url `{raw}` must be an http:// or https:// URL with a host"
        )));
    }
    Ok(())
}

fn validate_source_stream_url(raw: &str) -> Result<(), WorkerFfmpegError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(WorkerFfmpegError::InvalidSourceUrl(
            "stream_url must not be empty".into(),
        ));
    }
    if trimmed.starts_with('-') {
        return Err(WorkerFfmpegError::InvalidSourceUrl(
            "stream_url must not start with `-`".into(),
        ));
    }
    if trimmed.contains(['\0', '\r', '\n']) {
        return Err(WorkerFfmpegError::InvalidSourceUrl(
            "stream_url must not contain control characters".into(),
        ));
    }
    if trimmed.starts_with('/') {
        return Ok(());
    }
    let parsed = Url::parse(trimmed)
        .map_err(|err| WorkerFfmpegError::InvalidSourceUrl(format!("malformed URL: {err}")))?;
    match parsed.scheme() {
        "http" | "https" if parsed.host_str().is_some() => Ok(()),
        "file" => Ok(()),
        scheme => Err(WorkerFfmpegError::InvalidSourceUrl(format!(
            "unsupported stream URL scheme `{scheme}`"
        ))),
    }
}

fn parse_env_bool(name: &str, raw: &str) -> Result<bool, WorkerFfmpegError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => Err(WorkerFfmpegError::Config(format!(
            "{name} must be a boolean (`true`/`false`), got `{other}`"
        ))),
    }
}
