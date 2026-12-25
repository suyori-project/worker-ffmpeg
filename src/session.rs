//! A session owns its slot, temporary files and running work. Dropping or
//! closing an in-flight start or a published session releases all of them.
use std::process::Stdio;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use suyori_contracts::buffa_types::google::protobuf::Timestamp;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::DeliveryMode;
use suyori_contracts::suyori::plugin::v1::{
    StartTransformSessionRequest, StartTransformSessionResponse,
};
use tempfile::TempDir;
use tokio::process::Command;
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::{
    FfmpegInvocation, Inner, OutputFormat, WorkerFfmpegConfig, WorkerFfmpegPlugin,
    assets::{Extraction, Files},
    command::{available_encoders, session_args},
    diagnostics::StartRejectionContext,
    plan::{accepts_depth, format_depth_limit, is_hdr_profile},
    plan_transform,
    probe::Probe,
    process::Running,
    progressive::{self, OutputState, ReadyProbe},
    source::Upstream,
    trickplay::{Preview, Video},
};

pub(crate) struct Session {
    pub dir: TempDir,
    pub expires: Instant,
    _permit: OwnedSemaphorePermit,
    format: Option<OutputFormat>,
    pub output_state: watch::Receiver<OutputState>,
    stop_tx: Option<oneshot::Sender<()>>,
    monitor: Option<JoinHandle<()>>,
    tasks: Vec<JoinHandle<()>>,
    files: Files,
    pending_subtitles: Files,
    pub preview: Option<Preview>,
}

impl Drop for Session {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Some(monitor) = &self.monitor {
            monitor.abort();
        }
    }
}

impl Session {
    pub(crate) async fn close(mut self) {
        if let Some(stop_tx) = self.stop_tx.take() {
            let _ = stop_tx.send(());
        }
        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
        if let Some(mut monitor) = self.monitor.take()
            && timeout(Duration::from_secs(5), &mut monitor).await.is_err()
        {
            monitor.abort();
            let _ = monitor.await;
        }
        drop(self);
    }

    pub(crate) fn preview_only(
        dir: TempDir,
        permit: OwnedSemaphorePermit,
        expires: Instant,
        files: Files,
    ) -> Self {
        let (_, output_state) = watch::channel(OutputState::Complete);
        Self {
            dir,
            expires,
            _permit: permit,
            format: None,
            output_state,
            stop_tx: None,
            monitor: None,
            tasks: vec![],
            files,
            pending_subtitles: Files::new(),
            preview: None,
        }
    }

    pub fn is_progressive_stream(&self, name: &str) -> bool {
        self.format
            .is_some_and(|fmt| !fmt.is_hls() && name == fmt.filename())
    }

    pub fn pending_subtitle_mime(&self, name: &str) -> Option<&'static str> {
        self.pending_subtitles.get(name).copied()
    }

    pub fn content_type(&self, name: &str) -> Option<&'static str> {
        if let Some(mime) = self.files.get(name) {
            return Some(*mime);
        }
        let format = self.format?;
        if name == format.filename() {
            return Some(match format {
                OutputFormat::Mp4 | OutputFormat::FragmentedMp4 => "video/mp4",
                OutputFormat::Webm => "video/webm",
                OutputFormat::Matroska => "video/x-matroska",
                OutputFormat::Hls | OutputFormat::HlsFmp4 => "application/vnd.apple.mpegurl",
            });
        }
        if format == OutputFormat::Hls && is_numbered_segment(name, ".ts") {
            return Some("video/mp2t");
        }
        if format == OutputFormat::HlsFmp4 {
            if name == "init.mp4" {
                return Some("video/mp4");
            }
            if is_numbered_segment(name, ".m4s") {
                return Some("video/iso.segment");
            }
        }
        None
    }
}

fn is_numbered_segment(name: &str, suffix: &str) -> bool {
    name.strip_prefix("seg_")
        .and_then(|s| s.strip_suffix(suffix))
        .is_some_and(|s| (5..=10).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit()))
}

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
        let relay = upstream.relay().await?;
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
        let child = Command::new(&cfg.ffmpeg_bin)
            .args(session_args(&spec, &extraction))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| {
                ConnectError::unavailable(format!(
                    "ffmpeg startup failed: cannot execute ffmpeg ({})",
                    err.kind()
                ))
            })?;
        let mut process = Running {
            child,
            relay: Arc::new(relay),
        };
        let startup = async {
            let mut running = true;
            let mut ready_probe: Option<ReadyProbe> = None;
            loop {
                if process.finished(dir.path(), cfg.max_output_bytes).await? {
                    running = false;
                    break;
                }
                if extraction.fonts_ready(dir.path()).await
                    && let Some(target) = progressive::first_playable(format, dir.path()).await
                {
                    ready_probe = Some(target);
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }

            let path = dir.path().join(format.filename());
            let file = tokio::fs::metadata(&path).await.map_err(|_| {
                ConnectError::data_loss("ffmpeg startup failed: no output produced")
            })?;
            let produced = match &ready_probe {
                Some(target) => Probe::output_ready(cfg, target).await?,
                None => match format {
                    OutputFormat::Hls => {
                        Probe::output(cfg, &dir.path().join("seg_00000.ts")).await?
                    }
                    OutputFormat::HlsFmp4 => {
                        Probe::output_ready(
                            cfg,
                            &ReadyProbe::Concat {
                                first: dir.path().join("init.mp4"),
                                second: dir.path().join("seg_00000.m4s"),
                                format: "mp4",
                            },
                        )
                        .await?
                    }
                    _ => Probe::output(cfg, &path).await?,
                },
            };
            let output = produced.describe()?;
            let output_depth = produced.video()?.bit_depth();
            if !accepts_depth(&client, &output.video_codec, output_depth) {
                let depth_label = output_depth
                    .map(|d| format!("{d}-bit"))
                    .unwrap_or_else(|| "unknown bit-depth".into());
                return Err(ConnectError::failed_precondition(format!(
                    "video policy rejected: output {depth_label} {} exceeds client bit-depth limit ({})",
                    output.video_codec,
                    format_depth_limit(&client, &output.video_codec),
                )));
            }
            if plan.planned_mode != DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
                && limits.preserve_hdr_metadata
                && media.hdr_profile != output.hdr_profile
            {
                return Err(ConnectError::failed_precondition(
                    "video policy rejected: HDR preservation could not be verified on output stream",
                ));
            }

            let id = Uuid::now_v7().to_string();
            let base = self.session_url(&id)?;
            let url = format!("{base}/{}", format.filename());
            let (fonts, mut files) = extraction.publish_fonts(dir.path(), &base).await?;
            let (embedded_subtitles, pending_subtitles) =
                extraction.prepare_subtitles(&id, &base, fonts);
            let (state_tx, output_state, pending_files, monitor_subtitles) = if running {
                let (tx, rx) = watch::channel(OutputState::Writing);
                let pending_map = pending_subtitles.pending_files();
                (Some(tx), rx, pending_map, Some(pending_subtitles))
            } else {
                files.extend(pending_subtitles.validate_all(dir.path()).await?);
                let (_, rx) = watch::channel(OutputState::Complete);
                (None, rx, Files::new(), None)
            };
            Ok((
                running,
                file,
                output,
                id,
                base,
                url,
                files,
                embedded_subtitles,
                state_tx,
                output_state,
                pending_files,
                monitor_subtitles,
            ))
        }
        .await;
        let (
            running,
            file,
            mut output,
            id,
            base,
            url,
            files,
            embedded_subtitles,
            state_tx,
            output_state,
            pending_files,
            monitor_subtitles,
        ) = match startup {
            Ok(ready) => ready,
            Err(err) => {
                process.terminate().await;
                return Err(err);
            }
        };
        let chapters = input.chapters(req.start_position_seconds);
        let lifetime = Duration::from_secs(cfg.session_ttl_secs);
        output.session_id = id.clone();
        output.stream_url = url.clone();
        output.delivery_mode = plan.planned_mode.into();
        output.container = format.container().into();
        output.supports_byte_range = !running && !format.is_hls();
        if output.supports_byte_range {
            output.size_bytes = file.len();
        }
        output.expires_at = Some(Timestamp {
            seconds: (SystemTime::now() + lifetime)
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64,
            ..Default::default()
        })
        .into();

        let mut session = Session {
            dir,
            expires: Instant::now() + lifetime,
            _permit: permit,
            format: Some(format),
            output_state,
            stop_tx: None,
            monitor: None,
            tasks: vec![],
            files,
            pending_subtitles: pending_files,
            preview: None,
        };
        let trickplay = input.duration(req.start_position_seconds).map(|duration| {
            let video = Video::Transformed {
                path: session.dir.path().join(format.filename()),
                live: running.then(|| Arc::downgrade(&process.relay)),
                offset: req.start_position_seconds,
            };
            let (preview, sheet, task) = Preview::new(
                cfg,
                duration,
                &base,
                session.dir.path(),
                video,
                self.inner.metrics.lazy_preview.clone(),
            );
            session.preview = Some(preview);
            session.tasks.push(task);
            sheet
        });
        if let (Some(tx), Some(subs)) = (state_tx, monitor_subtitles) {
            let (stop_tx, stop_rx) = oneshot::channel();
            session.stop_tx = Some(stop_tx);
            session.monitor = Some(tokio::spawn(process.monitor(
                Arc::downgrade(&self.inner),
                id.clone(),
                tx,
                subs,
                stop_rx,
            )));
        }
        self.publish(id.clone(), session).await?;
        Ok(StartTransformSessionResponse {
            transform_session_id: id,
            active_mode: plan.planned_mode.into(),
            playlist_or_stream_url: url,
            output_stream: Some(output).into(),
            embedded_subtitles,
            chapters,
            trickplay: trickplay.into(),
            ..Default::default()
        })
    }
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
