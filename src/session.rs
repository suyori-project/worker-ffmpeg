//! A session owns its slot, temporary files and running work. Dropping or
//! closing an in-flight start or a published session releases all of them.
mod handle;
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
    FfmpegInvocation, Inner, WorkerFfmpegConfig, WorkerFfmpegPlugin,
    assets::Extraction,
    command::{available_encoders, session_args, should_decouple_subtitles, subtitle_args},
    diagnostics::StartRejectionContext,
    plan::{accepts_depth, format_depth_limit, is_hdr_profile},
    plan_transform,
    probe::Probe,
    process::{ManagedProcess, Running},
    source::Upstream,
    trickplay::{Preview, Video},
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

    pub(crate) async fn publish(&self, id: String, session: Session) -> Result<(), ConnectError> {
        let mut sessions = self.inner.sessions.lock().await;
        if self.inner.slots.is_closed() || session.expires <= Instant::now() {
            drop(sessions);
            session.close().await;
            return Err(ConnectError::unavailable("session no longer available"));
        }
        sessions.insert(id, session);
        self.inner.reaper.get_or_init(|| {
            tokio::spawn(reap(Arc::downgrade(&self.inner)));
        });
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
        let cache_key = upstream.probe_cache_key();
        let cached = self.inner.probe_cache.get(&cache_key, declared_size).await;
        let cache_hit = cached.is_some();
        diag.probe_cache_hit = Some(cache_hit);
        self.inner.metrics.observe_probe_cache(cache_hit);
        let relay = Arc::new(upstream.relay().await?);
        let input = match cached {
            Some(probe) => probe,
            None => Arc::new(Probe::source(cfg, relay.port).await?),
        };
        let mut media = input.describe()?;
        let source_depth = input.video()?.bit_depth();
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
        let encoders = if limits.allow_video_transcode {
            available_encoders(cfg).await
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
        let decouple_subtitles = should_decouple_subtitles(plan.planned_mode, &extraction);
        let spec = FfmpegInvocation {
            input_port: relay.port,
            mode: plan.planned_mode,
            output: format,
            hw_accel: plan.planned_hw_accel,
            vaapi_device: &cfg.vaapi_device,
            max_video_bitrate_kbps: limits.max_video_bitrate_kbps,
            scale_height: (client.max_height > 0 && media.height > client.max_height)
                .then_some(client.max_height),
            tone_map: media.hdr_profile.as_known().is_some_and(is_hdr_profile),
            max_channels: client.max_audio_channels,
            start_position_seconds: req.start_position_seconds,
            output_dir: dir.path(),
        };
        let child = spawn_ffmpeg(&cfg.ffmpeg_bin, &session_args(&spec, &extraction), "ffmpeg")?;
        let mut process = Running {
            child,
            relay: relay.clone(),
        };
        let mut subtitle_process = if decouple_subtitles {
            let args = subtitle_args(
                relay.port,
                req.start_position_seconds,
                dir.path(),
                &extraction,
            );
            match spawn_ffmpeg(&cfg.ffmpeg_bin, &args, "ffmpeg subtitle") {
                Ok(sub_child) => Some(Running {
                    child: sub_child,
                    relay: relay.clone(),
                }),
                Err(err) => {
                    process.terminate().await;
                    return Err(err);
                }
            }
        } else {
            None
        };

        let ready = match startup::await_ready(
            self,
            &mut process,
            dir.path(),
            format,
            plan.planned_mode,
            &media,
            &client,
            &limits,
            extraction,
            decouple_subtitles,
        )
        .await
        {
            Ok(ready) => ready,
            Err(err) => {
                process.terminate().await;
                if let Some(mut sub) = subtitle_process {
                    sub.terminate().await;
                }
                return Err(err);
            }
        };

        let chapters = input.chapters(req.start_position_seconds);
        let lifetime = Duration::from_secs(cfg.session_ttl_secs);
        let mut output = ready.output;
        output.session_id = ready.id.clone();
        output.stream_url = ready.url.clone();
        output.delivery_mode = plan.planned_mode.into();
        output.container = format.container().into();
        output.supports_byte_range = !ready.running && !format.is_hls();
        if output.supports_byte_range {
            output.size_bytes = ready.file.len();
        }
        output.expires_at = Some(Timestamp {
            seconds: (SystemTime::now() + lifetime)
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64,
            ..Default::default()
        })
        .into();

        let mut session = Session::new(
            dir,
            Instant::now() + lifetime,
            permit,
            format,
            ready.output_state,
            ready.subtitle_state,
            ready.files,
            ready.pending_files,
        );
        let trickplay = input.duration(req.start_position_seconds).map(|duration| {
            let video = Video::Transformed {
                path: session.dir.path().join(format.filename()),
                live: ready.running.then(|| Arc::downgrade(&process.relay)),
                offset: req.start_position_seconds,
            };
            let (preview, sheet, task) = Preview::new(
                cfg,
                duration,
                &ready.base,
                session.dir.path(),
                video,
                self.inner.metrics.lazy_preview.clone(),
            );
            session.preview = Some(preview);
            session.push_task(task);
            sheet
        });
        if let Some(tx) = ready.state_tx {
            let owner = Arc::downgrade(&self.inner);
            let session_id = ready.id.clone();
            let coupled_subtitles = ready.coupled_subtitles;
            session.push_monitor(ManagedProcess::spawn(move |stop_rx| {
                process.monitor(owner, session_id, tx, coupled_subtitles, stop_rx)
            }));
        }
        if let (Some(sub_proc), Some(sub_tx), Some(sub_pending)) = (
            subtitle_process.take(),
            ready.subtitle_tx,
            ready.decoupled_subtitles,
        ) {
            let owner = Arc::downgrade(&self.inner);
            let session_id = ready.id.clone();
            let dir_path = session.dir.path().to_owned();
            let max_output_bytes = cfg.max_output_bytes;
            session.push_monitor(ManagedProcess::spawn(move |stop_rx| {
                sub_proc.monitor_subtitles(
                    owner,
                    session_id,
                    dir_path,
                    max_output_bytes,
                    sub_tx,
                    sub_pending,
                    stop_rx,
                )
            }));
        }
        self.publish(ready.id.clone(), session).await?;
        Ok(StartTransformSessionResponse {
            transform_session_id: ready.id,
            active_mode: plan.planned_mode.into(),
            playlist_or_stream_url: ready.url,
            output_stream: Some(output).into(),
            embedded_subtitles: ready.embedded_subtitles,
            chapters,
            trickplay: trickplay.into(),
            ..Default::default()
        })
    }
}

fn spawn_ffmpeg(
    bin: &str,
    args: &[String],
    label: &str,
) -> Result<tokio::process::Child, ConnectError> {
    Command::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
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
        sleep(Duration::from_secs(1)).await;
        let Some(inner) = owner.upgrade() else {
            return;
        };
        let expired: Vec<_> = {
            let mut sessions = inner.sessions.lock().await;
            let now = Instant::now();
            let ids: Vec<String> = sessions
                .iter()
                .filter(|(_, session)| session.expires <= now)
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
