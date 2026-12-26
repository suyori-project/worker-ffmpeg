//! Health depends on real executables, a usable encoder and writable storage.
use std::process::Stdio;
use std::time::Duration;

use suyori_contracts::buffa_types::google::protobuf::{Struct, value};
use suyori_contracts::suyori::common::v1::MediaDomain;
use suyori_contracts::suyori::plugin::v1::{PluginCategory, PluginManifest};
use suyori_plugin_sdk::{ConfigValidation, HealthReport, ManifestBuilder, PluginLifecycle};
use tokio::process::Command;

use crate::{PLUGIN_ID, WorkerFfmpegPlugin, command::success, config::*};

pub(crate) fn build_manifest() -> Result<PluginManifest, WorkerFfmpegError> {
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
    .map_err(|e| WorkerFfmpegError::Config(e.to_string()))
}

pub(crate) async fn tools_available(cfg: &WorkerFfmpegConfig) -> bool {
    let mut ffmpeg = Command::new(&cfg.ffmpeg_bin);
    let mut ffprobe = Command::new(&cfg.ffprobe_bin);
    let (encoder, probe) = tokio::join!(
        success(ffmpeg.arg("-version")),
        success(ffprobe.arg("-version"))
    );
    encoder && probe
}

/// Parse the FFmpeg major release integer from `ffmpeg -version` stdout.
///
/// Recognizes release prefixes (`5.1.9-0+deb12u1`, `6.1.1`, `n7.1.1`, `9.0.2`)
/// and returns `None` for git master snapshots (`N-117412-g...`), date builds,
/// or silent test shims (which default to modern FFmpeg >= 6.0 behavior).
pub(crate) fn parse_ffmpeg_major_version(output: &str) -> Option<u32> {
    let first_line = output.lines().next()?.trim();
    let rest = first_line.strip_prefix("ffmpeg version ")?;
    let token = rest.split_whitespace().next()?;
    let numeric = token.strip_prefix('n').unwrap_or(token);
    let digits_end = numeric
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(numeric.len());
    if digits_end == 0 {
        return None;
    }
    let after = &numeric[digits_end..];
    if !after.is_empty() && !after.starts_with('.') {
        return None;
    }
    numeric[..digits_end].parse::<u32>().ok()
}

/// Probe `cfg.ffmpeg_bin -version` once per plugin instance to detect whether
/// FFmpeg requires absolute `-f segment -segment_times` (FFmpeg < 6.0).
pub(crate) async fn detect_ffmpeg_major_version(cfg: &WorkerFfmpegConfig) -> Option<u32> {
    let output = tokio::time::timeout(
        Duration::from_secs(4),
        Command::new(&cfg.ffmpeg_bin)
            .arg("-version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_ffmpeg_major_version(&stdout)
}

impl PluginLifecycle for WorkerFfmpegPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.inner.manifest
    }

    async fn health_check(&self) -> HealthReport {
        let cfg = &self.inner.config;
        let active = self.active_session_count();
        let max = cfg.max_concurrent_sessions;
        let report = if !self.tools_available().await {
            HealthReport::unhealthy("ffmpeg or ffprobe unavailable")
        } else if tokio::fs::create_dir_all(&cfg.work_dir).await.is_err()
            || tempfile::tempfile_in(&cfg.work_dir).is_err()
        {
            HealthReport::unhealthy("scratch directory is not writable")
        } else if self.available_encoders().await.is_empty() {
            HealthReport::unhealthy("no configured H.264 encoder passed a frame probe")
        } else if active >= max as usize {
            HealthReport::degraded("at maximum concurrent transform capacity")
        } else {
            HealthReport::healthy("media tools and scratch storage ready")
        };
        report
            .with_detail("active_sessions", active.to_string())
            .with_detail("max_concurrent_sessions", max.to_string())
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

        if cfg.fields.contains_key("allowed_origins") {
            validation = validation
                .with_error("remove allowed_origins; configure a single media_relay_origin");
        }

        if let Some(relay_val) = cfg.fields.get("media_relay_origin") {
            match &relay_val.kind {
                Some(value::Kind::StringValue(raw)) => {
                    if let Err(err) = validate_relay_origin(raw) {
                        validation = validation.with_error(err.to_string());
                    }
                }
                _ => {
                    validation = validation
                        .with_error("media_relay_origin must be a single valid http/https origin");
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

#[cfg(test)]
mod tests {
    use super::parse_ffmpeg_major_version;

    #[test]
    fn parses_standard_and_prefixed_ffmpeg_major_versions_and_ignores_git_or_empty() {
        assert_eq!(
            parse_ffmpeg_major_version(
                "ffmpeg version 5.1.9-0+deb12u1 Copyright (c) 2000-2026 the FFmpeg developers\nbuilt with gcc 12"
            ),
            Some(5)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version 4.4.4 Copyright (c) 2000-2023"),
            Some(4)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version 6.1.1 Copyright (c) 2000-2024"),
            Some(6)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version n7.1.1 Copyright (c) 2000-2025"),
            Some(7)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version n7.1-12-gabcdef Copyright (c) 2000-2025"),
            Some(7)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version 8.0 Copyright (c) 2000-2025"),
            Some(8)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version 9.0.2 Copyright (c) 2000-2026"),
            Some(9)
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version N-117412-gabc123 Copyright (c) 2000-2025"),
            None
        );
        assert_eq!(
            parse_ffmpeg_major_version("ffmpeg version 2024-01-01-git-abc123 Copyright"),
            None
        );
        assert_eq!(parse_ffmpeg_major_version(""), None);
    }
}
