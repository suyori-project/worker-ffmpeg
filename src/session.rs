//! A session owns its slot, temporary files and running work. Dropping an
//! in-flight start or a published session releases all of them.
use std::path::Path;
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
use tokio::process::{Child, Command};
use tokio::sync::OwnedSemaphorePermit;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

use crate::{
    FfmpegInvocation, Inner, OutputFormat, WorkerFfmpegPlugin, build_ffmpeg_args,
    command::available_encoders,
    plan::is_hdr_profile,
    plan_transform,
    probe::Probe,
    source::{Relay, Upstream},
};

pub(crate) struct Session {
    pub dir: TempDir,
    pub expires: Instant,
    _permit: OwnedSemaphorePermit,
    format: OutputFormat,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Session {
    pub fn content_type(&self, name: &str) -> Option<&'static str> {
        if name == self.format.filename() {
            return Some(match self.format {
                OutputFormat::Mp4 => "video/mp4",
                OutputFormat::Webm => "video/webm",
                OutputFormat::Matroska => "video/x-matroska",
                OutputFormat::Hls => "application/vnd.apple.mpegurl",
            });
        }
        if self.format == OutputFormat::Hls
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
        let permit = self
            .inner
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ConnectError::resource_exhausted("transform capacity reached"))?;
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
        if limits.preserve_ass_subtitles
            && format != OutputFormat::Matroska
            && input
                .streams
                .iter()
                .any(|s| matches!(s.codec_name.as_str(), "ass" | "ssa"))
        {
            return Err(ConnectError::failed_precondition(
                "this output cannot retain the embedded ASS track",
            ));
        }

        tokio::fs::create_dir_all(&cfg.work_dir)
            .await
            .map_err(|_| ConnectError::internal("cannot create scratch root"))?;
        let dir = tempfile::Builder::new()
            .prefix("transform-")
            .tempdir_in(&cfg.work_dir)
            .map_err(|_| ConnectError::internal("cannot allocate session directory"))?;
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
            .args(build_ffmpeg_args(&spec))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| ConnectError::unavailable("cannot start ffmpeg"))?;
        let mut process = Running {
            child,
            _relay: relay,
        };
        let mut running = true;
        loop {
            if process.finished(dir.path(), cfg.max_output_bytes).await? {
                running = false;
                break;
            }
            if format == OutputFormat::Hls && dir.path().join("index.m3u8").is_file() {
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
        let mut output = Probe::output(cfg, &probe_path).await?.describe()?;
        if plan.planned_mode != DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
            && limits.preserve_hdr_metadata
            && media.hdr_profile != output.hdr_profile
        {
            return Err(ConnectError::failed_precondition(
                "HDR preservation could not be verified",
            ));
        }

        let id = Uuid::now_v7().to_string();
        let url = format!("{}/{}", self.session_url(&id)?, format.filename());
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
            format,
            tasks: vec![],
        };
        let mut sessions = self.inner.sessions.lock().await;
        if running {
            session.tasks.push(tokio::spawn(
                process.monitor(Arc::downgrade(&self.inner), id.clone()),
            ));
        }
        sessions.insert(id.clone(), session);
        self.inner.reaper.get_or_init(|| {
            tokio::spawn(reap(Arc::downgrade(&self.inner)));
        });
        Ok(StartTransformSessionResponse {
            transform_session_id: id,
            active_mode: plan.planned_mode.into(),
            playlist_or_stream_url: url,
            output_stream: Some(output).into(),
            ..Default::default()
        })
    }
}

struct Running {
    child: Child,
    _relay: Relay,
}

impl Running {
    async fn finished(&mut self, dir: &Path, limit: u64) -> Result<bool, ConnectError> {
        let status = self
            .child
            .try_wait()
            .map_err(|_| ConnectError::internal("ffmpeg wait failed"))?;
        if status.is_some_and(|s| !s.success()) {
            return Err(ConnectError::unavailable(
                "ffmpeg could not transform media",
            ));
        }
        enforce_budget(dir, limit).await?;
        Ok(status.is_some())
    }

    async fn monitor(mut self, owner: Weak<Inner>, id: String) {
        loop {
            sleep(Duration::from_millis(200)).await;
            let Some(inner) = owner.upgrade() else {
                return;
            };
            let Some(path) = inner
                .sessions
                .lock()
                .await
                .get(&id)
                .map(|s| s.dir.path().to_owned())
            else {
                return;
            };
            match self.finished(&path, inner.config.max_output_bytes).await {
                Ok(false) => continue,
                Ok(true) => return,
                Err(_) => {
                    tracing::warn!("ending failed HLS session");
                    inner.sessions.lock().await.remove(&id);
                    return;
                }
            }
        }
    }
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

pub(crate) async fn enforce_budget(path: &Path, limit: u64) -> Result<(), ConnectError> {
    let error = |_| ConnectError::internal("cannot measure session directory");
    let mut files = tokio::fs::read_dir(path).await.map_err(error)?;
    let mut bytes = 0u64;
    while let Some(file) = files.next_entry().await.map_err(error)? {
        match file.metadata().await {
            Ok(meta) => bytes = bytes.saturating_add(meta.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(error(e)),
        }
        if bytes > limit {
            return Err(ConnectError::resource_exhausted(
                "session output exceeded scratch budget",
            ));
        }
    }
    Ok(())
}
