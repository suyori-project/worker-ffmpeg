//! Health depends on real executables, a usable encoder and writable storage.
use suyori_contracts::buffa_types::google::protobuf::{Struct, value};
use suyori_contracts::suyori::common::v1::MediaDomain;
use suyori_contracts::suyori::plugin::v1::{PluginCategory, PluginManifest};
use suyori_plugin_sdk::{ConfigValidation, HealthReport, ManifestBuilder, PluginLifecycle};
use tokio::process::Command;

use crate::{
    PLUGIN_ID, WorkerFfmpegPlugin,
    command::{available_encoders, success},
    config::*,
};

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

impl PluginLifecycle for WorkerFfmpegPlugin {
    fn manifest(&self) -> &PluginManifest {
        &self.inner.manifest
    }

    async fn health_check(&self) -> HealthReport {
        let cfg = &self.inner.config;
        let active = self.active_session_count();
        let max = cfg.max_concurrent_sessions;
        let report = if !tools_available(cfg).await {
            HealthReport::unhealthy("ffmpeg or ffprobe unavailable")
        } else if tokio::fs::create_dir_all(&cfg.work_dir).await.is_err()
            || tempfile::tempfile_in(&cfg.work_dir).is_err()
        {
            HealthReport::unhealthy("scratch directory is not writable")
        } else if available_encoders(cfg).await.is_empty() {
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
