//! Worker configuration and origin policy.
use std::env;
use std::path::PathBuf;

use suyori_contracts::suyori::common::v1::HardwareAccelKind;
use thiserror::Error;
use url::Url;

/// Default executable used to process media.
pub const DEFAULT_FFMPEG_BIN: &str = "ffmpeg";
/// URL prefix for the public, signed media routes.
pub const DEFAULT_PUBLIC_BASE_URL: &str = "http://127.0.0.1:8081";
/// Number of transform slots, including pending starts.
pub const DEFAULT_MAX_CONCURRENT_SESSIONS: u32 = 4;
/// Default VA-API device on Linux.
pub const DEFAULT_VAAPI_DEVICE: &str = "/dev/dri/renderD128";
/// Target HLS segment duration.
pub const DEFAULT_HLS_SEGMENT_SECS: u32 = 4;
/// Default per-session output scratch budget (8 GiB).
pub const DEFAULT_MAX_OUTPUT_BYTES: u64 = 8 * 1024 * 1024 * 1024;
/// Recommended minimum per-session output budget for full-length episodes (1 GiB).
///
/// A 24-minute stream at 4+ Mbps produces >= 700 MiB before muxing overhead or sidecars.
pub const RECOMMENDED_MIN_OUTPUT_BYTES: u64 = 1024 * 1024 * 1024;
/// Hard lower bound accepted for `SUYORI_WORKER_MAX_OUTPUT_BYTES` (1 KiB).
pub const MIN_OUTPUT_BYTES: u64 = 1024;
/// Hard upper bound accepted for `SUYORI_WORKER_MAX_OUTPUT_BYTES` (1 TiB).
pub const MAX_OUTPUT_BYTES: u64 = 1 << 40;

/// Invalid operator configuration. Never includes URLs supplied by clients.
#[derive(Debug, Error)]
pub enum WorkerFfmpegError {
    /// A setting has a missing or invalid value.
    #[error("invalid configuration: {0}")]
    Config(String),
}

use WorkerFfmpegError::Config;

/// Runtime settings. Input media is fetched exclusively from the configured
/// internal media-relay origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerFfmpegConfig {
    /// FFmpeg executable name or absolute path.
    pub ffmpeg_bin: String,
    /// FFprobe executable name or absolute path.
    pub ffprobe_bin: String,
    /// Browser-facing HTTP(S) prefix, including any reverse proxy path.
    pub public_base_url: String,
    /// Exact authorized internal media-relay HTTP(S) origin, including any non-default port.
    pub media_relay_origin: String,
    /// Encoder priority, with `none` permitting software fallback.
    pub hw_accel: Vec<HardwareAccelKind>,
    /// Maximum number of running and ready sessions.
    pub max_concurrent_sessions: u32,
    /// Render node for VA-API and QSV.
    pub vaapi_device: String,
    /// Dedicated per-worker scratch area, never shared between replicas.
    pub work_dir: PathBuf,
    /// Lifetime of a signed session in seconds.
    pub session_ttl_secs: u64,
    /// Maximum wait for usable output.
    pub startup_timeout_secs: u64,
    /// Per-session ceiling for temporary output bytes.
    pub max_output_bytes: u64,
}

impl Default for WorkerFfmpegConfig {
    fn default() -> Self {
        Self {
            ffmpeg_bin: DEFAULT_FFMPEG_BIN.into(),
            ffprobe_bin: "ffprobe".into(),
            public_base_url: DEFAULT_PUBLIC_BASE_URL.into(),
            media_relay_origin: String::new(),
            hw_accel: vec![HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE],
            max_concurrent_sessions: DEFAULT_MAX_CONCURRENT_SESSIONS,
            vaapi_device: DEFAULT_VAAPI_DEVICE.into(),
            work_dir: env::temp_dir().join("suyori-worker-ffmpeg"),
            session_ttl_secs: 14400,
            startup_timeout_secs: 120,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
        }
    }
}

impl WorkerFfmpegConfig {
    /// Load deployment settings. An unset relay origin fails closed at startup.
    pub fn from_env() -> Result<Self, WorkerFfmpegError> {
        let mut config = Self::default();
        for (name, dest) in [
            ("FFMPEG_BIN", &mut config.ffmpeg_bin),
            ("FFPROBE_BIN", &mut config.ffprobe_bin),
            ("SUYORI_WORKER_VAAPI_DEVICE", &mut config.vaapi_device),
            ("SUYORI_WORKER_PUBLIC_BASE_URL", &mut config.public_base_url),
            ("SUYORI_MEDIA_RELAY_ORIGIN", &mut config.media_relay_origin),
        ] {
            if let Ok(value) = env::var(name) {
                *dest = value.trim().to_owned();
            }
        }
        if let Some(dir) = env::var_os("SUYORI_WORKER_WORK_DIR") {
            config.work_dir = dir.into();
        }
        if env::var_os("SUYORI_WORKER_ALLOWED_ORIGINS").is_some() {
            return Err(Config(
                "remove SUYORI_WORKER_ALLOWED_ORIGINS; configure a single SUYORI_MEDIA_RELAY_ORIGIN"
                    .into(),
            ));
        }
        if let Ok(raw) = env::var("SUYORI_WORKER_HW_ACCEL") {
            config.hw_accel = parse_hw_accel_list(&raw)?;
        }
        if let Ok(value) = env::var("SUYORI_WORKER_MAX_SESSIONS") {
            config.max_concurrent_sessions = value
                .parse()
                .map_err(|_| Config("invalid maximum session count".into()))?;
        }
        for (name, dest) in [
            (
                "SUYORI_WORKER_SESSION_TTL_SECS",
                &mut config.session_ttl_secs,
            ),
            (
                "SUYORI_WORKER_STARTUP_TIMEOUT_SECS",
                &mut config.startup_timeout_secs,
            ),
            (
                "SUYORI_WORKER_MAX_OUTPUT_BYTES",
                &mut config.max_output_bytes,
            ),
        ] {
            if let Ok(value) = env::var(name) {
                *dest = value
                    .parse()
                    .map_err(|_| Config(format!("invalid {name}")))?;
            }
        }
        if env::var_os("SUYORI_WORKER_SPAWN_PROCESSES").is_some() {
            return Err(Config(
                "remove SUYORI_WORKER_SPAWN_PROCESSES; dry runs are not supported".into(),
            ));
        }
        config.validate()?;
        Ok(config)
    }

    /// Check limits and reject ambiguous origin, path, and credential settings.
    pub fn validate(&self) -> Result<(), WorkerFfmpegError> {
        if self.ffmpeg_bin.trim().is_empty()
            || self.ffprobe_bin.trim().is_empty()
            || self.vaapi_device.trim().is_empty()
            || !self.work_dir.is_absolute()
            || self.work_dir.parent().is_none()
        {
            return Err(Config(
                "set executable names, a device and a dedicated absolute scratch directory".into(),
            ));
        }
        if !(1..=1024).contains(&self.max_concurrent_sessions)
            || !(1..=604800).contains(&self.session_ttl_secs)
            || !(1..=3600).contains(&self.startup_timeout_secs)
            || !(MIN_OUTPUT_BYTES..=MAX_OUTPUT_BYTES).contains(&self.max_output_bytes)
        {
            return Err(Config(
                "session, startup or scratch limits out of range".into(),
            ));
        }
        if self.hw_accel.is_empty()
            || self
                .hw_accel
                .contains(&HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED)
        {
            return Err(Config("configure a supported accelerator or none".into()));
        }
        validate_http_base_url(&self.public_base_url)?;
        validate_relay_origin(&self.media_relay_origin)?;
        Ok(())
    }

    /// Returns `true` when `max_output_bytes` is below [`RECOMMENDED_MIN_OUTPUT_BYTES`].
    pub fn is_output_budget_low(&self) -> bool {
        self.max_output_bytes < RECOMMENDED_MIN_OUTPUT_BYTES
    }

    /// Emit a startup warning if `SUYORI_WORKER_MAX_OUTPUT_BYTES` is too low for
    /// standard full-length episodes (24-min 4+ Mbps streams >= 700 MiB).
    pub fn warn_if_low_output_budget(&self) {
        if self.is_output_budget_low() {
            tracing::warn!(
                max_output_bytes = self.max_output_bytes,
                recommended_min_bytes = RECOMMENDED_MIN_OUTPUT_BYTES,
                "SUYORI_WORKER_MAX_OUTPUT_BYTES is below recommended 1 GiB minimum; full-length episodes (>= 700 MiB) may terminate prematurely"
            );
        }
    }

    pub(crate) fn allows(&self, url: &Url) -> bool {
        validate_relay_origin(&self.media_relay_origin)
            .is_ok_and(|relay| relay.origin() == url.origin())
    }
}

pub(crate) fn validate_relay_origin(raw: &str) -> Result<Url, WorkerFfmpegError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(Config("set SUYORI_MEDIA_RELAY_ORIGIN".into()));
    }
    if trimmed.contains(',') {
        return Err(Config(
            "SUYORI_MEDIA_RELAY_ORIGIN must be a single HTTP(S) origin".into(),
        ));
    }
    let parsed = validate_http_base_url(trimmed)?;
    if parsed.path() != "/" {
        return Err(Config("media relay origin cannot include paths".into()));
    }
    Ok(parsed)
}

pub(crate) fn validate_http_base_url(raw: &str) -> Result<Url, WorkerFfmpegError> {
    Url::parse(raw)
        .ok()
        .filter(|u| {
            matches!(u.scheme(), "https" | "http")
                && u.host_str().is_some()
                && u.username().is_empty()
                && u.password().is_none()
                && u.query().is_none()
                && u.fragment().is_none()
        })
        .ok_or_else(|| {
            Config("expected an HTTP(S) URL without credentials, query or fragment".into())
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_config() -> WorkerFfmpegConfig {
        WorkerFfmpegConfig {
            media_relay_origin: "http://media-relay:8080".into(),
            ..Default::default()
        }
    }

    #[test]
    fn default_output_budget_supports_multi_gib_episodes() {
        let cfg = valid_config();
        assert_eq!(cfg.max_output_bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(RECOMMENDED_MIN_OUTPUT_BYTES, 1024 * 1024 * 1024);
        assert!(!cfg.is_output_budget_low());
        assert!(cfg.validate().is_ok());

        let low = WorkerFfmpegConfig {
            max_output_bytes: 512 * 1024 * 1024,
            ..valid_config()
        };
        assert!(low.is_output_budget_low());
        assert!(low.validate().is_ok());

        let min_ok = WorkerFfmpegConfig {
            max_output_bytes: MIN_OUTPUT_BYTES,
            ..valid_config()
        };
        assert!(min_ok.is_output_budget_low());
        assert!(min_ok.validate().is_ok());

        let too_low = WorkerFfmpegConfig {
            max_output_bytes: MIN_OUTPUT_BYTES - 1,
            ..valid_config()
        };
        assert!(too_low.validate().is_err());

        let too_high = WorkerFfmpegConfig {
            max_output_bytes: MAX_OUTPUT_BYTES + 1,
            ..valid_config()
        };
        assert!(too_high.validate().is_err());
    }
}
