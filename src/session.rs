//! A session owns its temporary files and running work. Dropping or closing
//! an in-flight start or a published session releases all of them cleanly.
mod handle;
mod hls_start;
mod progressive_start;
mod startup;
pub(crate) use handle::Session;

use std::process::Stdio;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::plugin::v1::{
    StartTransformSessionRequest, StartTransformSessionResponse,
};
use tempfile::TempDir;
use tokio::process::Command;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::{sleep, timeout};

use crate::{
    Inner, OutputFormat, WorkerFfmpegConfig, WorkerFfmpegPlugin,
    assets::Extraction,
    diagnostics::StartRejectionContext,
    plan::{accepts_depth, format_depth_limit, is_hdr_profile, normalize_codec_name},
    plan_transform,
    probe::Probe,
    source::Upstream,
};

impl WorkerFfmpegPlugin {
    pub(crate) fn reserve_session(&self) -> Result<OwnedSemaphorePermit, ConnectError> {
        self.inner
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|error| {
                self.inner.metrics.rejected_playback(error);
                let max = self.inner.config.max_concurrent_sessions;
                let active = self.active_session_count();
                ConnectError::resource_exhausted(format!(
                    "transform capacity reached ({active}/{max} slots in use)"
                ))
            })
    }

    pub(crate) fn reserve_preview(&self) -> Result<OwnedSemaphorePermit, ConnectError> {
        self.inner
            .preview_slots
            .clone()
            .try_acquire_owned()
            .map_err(|error| {
                self.inner.metrics.rejected_preview(error);
                let max = self.inner.config.max_concurrent_sessions;
                let active = max as usize - self.inner.preview_slots.available_permits();
                ConnectError::resource_exhausted(format!(
                    "preview capacity reached ({active}/{max} slots in use)"
                ))
            })
    }

    pub(crate) async fn publish(&self, id: String, session: Session) -> Result<(), ConnectError> {
        let evicted = {
            let mut sessions = self.inner.sessions.lock().await;
            if self.inner.slots.is_closed() || session.expires <= Instant::now() {
                drop(sessions);
                session.close().await;
                return Err(ConnectError::unavailable("session no longer available"));
            }
            let max_cached = (self.inner.config.max_concurrent_sessions as usize)
                .saturating_mul(16)
                .max(64);
            let evicted = if sessions.len() >= max_cached {
                sessions
                    .iter()
                    .filter(|(_, s)| !s.is_preview_only())
                    .min_by_key(|(_, s)| s.last_accessed_ms())
                    .map(|(k, _)| k.clone())
                    .and_then(|oldest| sessions.remove(&oldest))
            } else {
                None
            };
            sessions.insert(id, session);
            self.inner.reaper.get_or_init(|| {
                tokio::spawn(reap(Arc::downgrade(&self.inner)));
            });
            evicted
        };
        if let Some(old) = evicted {
            old.close().await;
        }
        Ok(())
    }

    pub(crate) async fn start(
        &self,
        req: StartTransformSessionRequest,
        diag: &mut StartRejectionContext,
    ) -> Result<StartTransformSessionResponse, ConnectError> {
        if !req.start_position_seconds.is_finite() || req.start_position_seconds < 0.0 {
            return Err(ConnectError::invalid_argument("invalid start position"));
        }
        let cfg = &self.inner.config;
        let source = req
            .source_stream
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("source_stream required"))?;
        let upstream = Upstream::validate(source, cfg)?;
        let permit = self.reserve_session()?;
        timeout(
            Duration::from_secs(cfg.startup_timeout_secs),
            self.prepare(req, upstream, permit, diag),
        )
        .await
        .map_err(|_| {
            ConnectError::deadline_exceeded(format!(
                "transform startup timed out after {}s",
                cfg.startup_timeout_secs
            ))
        })?
    }

    async fn prepare(
        &self,
        req: StartTransformSessionRequest,
        upstream: Upstream,
        permit: OwnedSemaphorePermit,
        diag: &mut StartRejectionContext,
    ) -> Result<StartTransformSessionResponse, ConnectError> {
        let cfg = &self.inner.config;
        let client = req
            .client
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("client required"))?;
        diag.client_max_bit_depth = Some(client.max_bit_depth);
        diag.client_platform = Some(client.platform.clone());
        diag.client_player_engine = Some(client.player_engine.clone());
        let mut limits = req
            .limits
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("limits required"))?;
        diag.allow_video_transcode = Some(limits.allow_video_transcode);
        diag.preserve_hdr_metadata = Some(limits.preserve_hdr_metadata);
        diag.preserve_ass_subtitles = Some(limits.preserve_ass_subtitles);
        let declared_size = req.source_stream.as_option().map_or(0, |s| s.size_bytes);
        let source_expiry = req
            .source_stream
            .as_option()
            .and_then(|s| s.expires_at.as_option())
            .and_then(|stamp| {
                if !(0..=253402300799).contains(&stamp.seconds)
                    || !(0..1_000_000_000).contains(&stamp.nanos)
                {
                    return None;
                }
                UNIX_EPOCH.checked_add(Duration::new(stamp.seconds as u64, stamp.nanos as u32))
            });
        let cache_key = upstream.probe_cache_key();
        let cached = self.inner.probe_cache.get(&cache_key, declared_size).await;
        let cache_hit = cached.is_some();
        diag.probe_cache_hit = Some(cache_hit);
        self.inner.metrics.observe_probe_cache(cache_hit);
        let relay = Arc::new(upstream.relay().await?);
        let may_use_hls = client
            .direct_containers
            .iter()
            .any(|c| c.eq_ignore_ascii_case("hls"));
        let speculative_keyframes = if cached.is_none()
            && may_use_hls
            && self
                .inner
                .probe_cache
                .get_keyframes(&cache_key, declared_size)
                .await
                .is_none()
        {
            let port = relay.port;
            Some(AbortOnDrop::new(tokio::spawn(async move {
                crate::hls::keyframes::extract_keyframes_from_relay(port).await
            })))
        } else {
            None
        };
        let input = match cached {
            Some(probe) => probe,
            None => Arc::new(Probe::source(cfg, relay.port).await?),
        };
        let mut media = input.describe()?;
        let source_video = input.video()?;
        let source_depth = source_video.bit_depth();
        let probed_source_hdr = source_video.dynamic_range().0;
        diag.source_codec = Some(media.video_codec.clone());
        diag.source_bit_depth = source_depth;
        if let Some(hdr) = req
            .source_stream
            .as_option()
            .and_then(|s| s.hdr_profile.as_known())
            .filter(|h| is_hdr_profile(*h))
        {
            // Never silently demote an HDR hint when a container omits transfer tags.
            media.hdr_profile = hdr.into();
        }
        if !accepts_depth(&client, &media.video_codec, source_depth) {
            limits.allow_lossless_remux = false;
            limits.allow_audio_transcode = false;
            if !limits.allow_video_transcode {
                let depth_label = source_depth
                    .map(|d| format!("{d}-bit"))
                    .unwrap_or_else(|| "unknown bit-depth".into());
                return Err(ConnectError::failed_precondition(format!(
                    "video policy rejected: {depth_label} {} exceeds client bit-depth limit ({}) with allow_video_transcode=false",
                    media.video_codec,
                    format_depth_limit(&client, &media.video_codec),
                )));
            }
        }
        if client.max_audio_channels > 0 && input.audio()?.channels > client.max_audio_channels {
            limits.allow_lossless_remux = false;
        }
        let audio_tracks = input.audio_tracks();
        if audio_tracks.len() >= 2 && may_use_hls {
            let primary_codec = normalize_codec_name(&media.audio_codec);
            let all_audio_copyable = audio_tracks.iter().all(|t| {
                normalize_codec_name(&t.codec_name) == primary_codec
                    && (client.max_audio_channels == 0 || t.channels <= client.max_audio_channels)
            });
            if !all_audio_copyable && limits.allow_audio_transcode {
                // Force uniform AAC transcoding across all tracks for glitch-free
                // MSE SourceBuffer switching when tracks differ in codec or exceed channels.
                limits.allow_lossless_remux = false;
            }
        }
        let encoders = if limits.allow_video_transcode {
            self.available_encoders().await
        } else {
            vec![]
        };
        let plan = plan_transform(&media, &client, &limits, &encoders);
        diag.planned_mode = Some(plan.planned_mode);
        let format = plan.output.ok_or_else(|| {
            ConnectError::failed_precondition(format!(
                "video/audio policy rejected: {}",
                plan.reason
            ))
        })?;
        let extraction = Extraction::plan(
            &input,
            &client,
            format,
            limits.preserve_ass_subtitles,
            &cfg.font_budget(),
        )?;
        self.inner
            .metrics
            .dropped_fonts(extraction.degraded_fonts());

        let dir = scratch(cfg).await?;
        if format == OutputFormat::HlsFmp4
            && let Some(total_duration) = input.duration(0.0)
        {
            return self
                .start_hls_vod(
                    dir,
                    relay,
                    cache_key,
                    declared_size,
                    source_expiry,
                    speculative_keyframes,
                    input,
                    total_duration,
                    req.start_position_seconds,
                    media,
                    probed_source_hdr,
                    client,
                    limits,
                    plan,
                    extraction,
                    permit,
                )
                .await;
        }
        drop(speculative_keyframes);
        self.start_progressive(
            dir,
            relay,
            input,
            req.start_position_seconds,
            media,
            probed_source_hdr,
            client,
            limits,
            plan,
            format,
            extraction,
            permit,
        )
        .await
    }
}

pub(super) struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    fn new(handle: tokio::task::JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    pub(super) async fn join(mut self) -> Option<T> {
        self.0.take()?.await.ok()
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

pub(super) fn expiry_timestamp(lifetime: Duration) -> Timestamp {
    Timestamp {
        seconds: (SystemTime::now() + lifetime)
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
        ..Default::default()
    }
}

pub(crate) fn spawn_ffmpeg(
    bin: &str,
    args: &[String],
    label: &str,
) -> Result<tokio::process::Child, ConnectError> {
    Command::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| {
            ConnectError::unavailable(format!(
                "{label} startup failed: cannot execute ffmpeg ({})",
                err.kind()
            ))
        })
}

pub(crate) async fn scratch(cfg: &WorkerFfmpegConfig) -> Result<TempDir, ConnectError> {
    tokio::fs::create_dir_all(&cfg.work_dir)
        .await
        .map_err(|_| ConnectError::internal("cannot create scratch root"))?;
    tempfile::Builder::new()
        .prefix("transform-")
        .tempdir_in(&cfg.work_dir)
        .map_err(|_| ConnectError::internal("cannot allocate session directory"))
}

async fn reap(owner: Weak<Inner>) {
    loop {
        sleep(Duration::from_millis(500)).await;
        let Some(inner) = owner.upgrade() else {
            return;
        };
        let idle_timeout = Duration::from_secs(inner.config.idle_timeout_secs);
        let expired: Vec<_> = {
            let mut sessions = inner.sessions.lock().await;
            let now = Instant::now();
            let ids: Vec<String> = sessions
                .iter()
                .filter(|(_, session)| {
                    session.expires <= now || session.idle_duration() >= idle_timeout
                })
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| sessions.remove(&id))
                .collect()
        };
        for session in expired {
            session.close().await;
        }
    }
}
