//! A session owns its slot, temporary files and running work. Dropping an
//! in-flight start or a published session releases all of them.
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
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::{
    FfmpegInvocation, Inner, OutputFormat, WorkerFfmpegConfig, WorkerFfmpegPlugin,
    assets::{Extraction, Files},
    command::{available_encoders, session_args},
    plan::{accepts_depth, is_hdr_profile},
    plan_transform,
    probe::Probe,
    process::Running,
    source::Upstream,
    trickplay::{Preview, Video},
};

pub(crate) struct Session {
    pub dir: TempDir,
    pub expires: Instant,
    _permit: OwnedSemaphorePermit,
    format: Option<OutputFormat>,
    tasks: Vec<JoinHandle<()>>,
    files: Files,
    pub preview: Option<Preview>,
}

impl Drop for Session {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Session {
    pub(crate) fn preview_only(
        dir: TempDir,
        permit: OwnedSemaphorePermit,
        expires: Instant,
        files: Files,
    ) -> Self {
        Self {
            dir,
            expires,
            _permit: permit,
            format: None,
            tasks: vec![],
            files,
            preview: None,
        }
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
                OutputFormat::Hls => "application/vnd.apple.mpegurl",
            });
        }
        if format == OutputFormat::Hls
            && name
                .strip_prefix("seg_")
                .and_then(|s| s.strip_suffix(".ts"))
                .is_some_and(|s| {
                    (5..=10).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
                })
        {
            return Some("video/mp2t");
        }
        None
    }
}

impl WorkerFfmpegPlugin {
    pub(crate) fn reserve_session(&self) -> Result<OwnedSemaphorePermit, ConnectError> {
        self.inner
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|error| {
                self.inner.metrics.rejected_playback(error);
                ConnectError::resource_exhausted("transform capacity reached")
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
            self.prepare(req, upstream, permit),
        )
        .await
        .map_err(|_| ConnectError::deadline_exceeded("transform startup timed out"))?
    }

    async fn prepare(
        &self,
        req: StartTransformSessionRequest,
        upstream: Upstream,
        permit: OwnedSemaphorePermit,
    ) -> Result<StartTransformSessionResponse, ConnectError> {
        let cfg = &self.inner.config;
        let client = req
            .client
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("client required"))?;
        let mut limits = req
            .limits
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("limits required"))?;
        let relay = upstream.relay().await?;
        let input = Probe::source(cfg, relay.port).await?;
        let mut media = input.describe()?;
        if let Some(hdr) = req
            .source_stream
            .as_option()
            .and_then(|s| s.hdr_profile.as_known())
            .filter(|h| is_hdr_profile(*h))
        {
            // Never silently demote an HDR hint when a container omits transfer tags.
            media.hdr_profile = hdr.into();
        }
        if !accepts_depth(&client, &media.video_codec, input.video()?.bit_depth()) {
            limits.allow_lossless_remux = false;
            limits.allow_audio_transcode = false;
            if !limits.allow_video_transcode {
                return Err(ConnectError::failed_precondition(
                    "video copy cannot meet the client bit-depth limit",
                ));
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
        let format = plan
            .output
            .ok_or_else(|| ConnectError::failed_precondition(plan.reason))?;
        let extraction = Extraction::plan(&input, &client, format, limits.preserve_ass_subtitles)?;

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
            .map_err(|_| ConnectError::unavailable("cannot start ffmpeg"))?;
        let mut process = Running {
            child,
            relay: Arc::new(relay),
        };
        let mut running = true;
        loop {
            if process.finished(dir.path(), cfg.max_output_bytes).await? {
                running = false;
                break;
            }
            // Subtitle muxers must flush every cue before a client can fetch a complete sidecar.
            if format == OutputFormat::Hls
                && !extraction.has_subtitles()
                && dir.path().join("index.m3u8").is_file()
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }

        let path = dir.path().join(format.filename());
        let file = tokio::fs::metadata(&path)
            .await
            .map_err(|_| ConnectError::data_loss("no output produced"))?;
        let probe_path = if format == OutputFormat::Hls {
            dir.path().join("seg_00000.ts")
        } else {
            path
        };
        let produced = Probe::output(cfg, &probe_path).await?;
        let mut output = produced.describe()?;
        if !accepts_depth(&client, &output.video_codec, produced.video()?.bit_depth()) {
            return Err(ConnectError::failed_precondition(
                "cannot verify output within the client bit-depth limit",
            ));
        }
        if plan.planned_mode != DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
            && limits.preserve_hdr_metadata
            && media.hdr_profile != output.hdr_profile
        {
            return Err(ConnectError::failed_precondition(
                "HDR preservation could not be verified",
            ));
        }

        let id = Uuid::now_v7().to_string();
        let base = self.session_url(&id)?;
        let url = format!("{base}/{}", format.filename());
        let (embedded_subtitles, files) = extraction.finish(dir.path(), &id, &base).await?;
        let chapters = input.chapters(req.start_position_seconds);
        let lifetime = Duration::from_secs(cfg.session_ttl_secs);
        output.session_id = id.clone();
        output.stream_url = url.clone();
        output.delivery_mode = plan.planned_mode.into();
        output.container = format.container().into();
        output.supports_byte_range = format != OutputFormat::Hls;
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
            tasks: vec![],
            files,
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
        if running {
            session.tasks.push(tokio::spawn(
                process.monitor(Arc::downgrade(&self.inner), id.clone()),
            ));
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
        inner
            .sessions
            .lock()
            .await
            .retain(|_, session| session.expires > Instant::now());
    }
}
