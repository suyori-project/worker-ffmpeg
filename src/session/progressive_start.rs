//! Progressive single-file fallback session startup wiring.
use std::sync::Arc;
use std::time::{Duration, Instant};

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::{ClientCapabilities, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, StartTransformSessionResponse, TransformPolicyLimits,
};
use tempfile::TempDir;
use tokio::sync::OwnedSemaphorePermit;

use crate::{
    FfmpegInvocation, OutputFormat, TransformPlan, WorkerFfmpegPlugin,
    assets::{Extraction, RESUME_SUBTITLE_THRESHOLD_SECS},
    command::{
        session_args, should_decouple_subtitles, subtitle_backfill_args, subtitle_pass1_args,
    },
    plan::is_hdr_profile,
    probe::Probe,
    process::{ManagedProcess, Running, SubtitleBackfill},
    source::Relay,
    trickplay::{Preview, Video},
};

use super::{Session, expiry_timestamp, spawn_ffmpeg, startup};

impl WorkerFfmpegPlugin {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn start_progressive(
        &self,
        dir: TempDir,
        relay: Arc<Relay>,
        input: Arc<Probe>,
        start_position_seconds: f64,
        media: MediaStreamDescriptor,
        probed_source_hdr: Option<HdrProfile>,
        client: ClientCapabilities,
        limits: TransformPolicyLimits,
        plan: TransformPlan,
        format: OutputFormat,
        extraction: Extraction,
        permit: OwnedSemaphorePermit,
    ) -> Result<StartTransformSessionResponse, ConnectError> {
        let cfg = &self.inner.config;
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
            start_position_seconds,
            output_dir: dir.path(),
        };
        let args = session_args(&spec, &extraction, Some(&media.video_codec));
        let child = spawn_ffmpeg(&cfg.ffmpeg_bin, &args, "ffmpeg")?;
        let mut process = Running::new(child, relay.clone());
        let subtitle_backfill = (decouple_subtitles
            && start_position_seconds > RESUME_SUBTITLE_THRESHOLD_SECS)
            .then(|| SubtitleBackfill {
                ffmpeg_bin: cfg.ffmpeg_bin.clone(),
                args: subtitle_backfill_args(
                    relay.port,
                    dir.path(),
                    &extraction,
                    start_position_seconds,
                ),
            });
        let mut subtitle_process = if decouple_subtitles {
            let sub_args =
                subtitle_pass1_args(relay.port, dir.path(), &extraction, start_position_seconds);
            match spawn_ffmpeg(&cfg.ffmpeg_bin, &sub_args, "ffmpeg subtitle") {
                Ok(sub_child) => Some(Running::new(sub_child, relay.clone())),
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
            probed_source_hdr,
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

        let chapters = input.chapters(start_position_seconds);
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
        output.expires_at = Some(expiry_timestamp(lifetime)).into();

        let mut session = Session::new(
            dir,
            Instant::now() + lifetime,
            format,
            None,
            ready.output_state,
            ready.subtitle_state,
            ready.files,
            ready.pending_files,
        );
        let trickplay = input.duration(start_position_seconds).map(|duration| {
            let video = Video::Transformed {
                path: Some(session.dir.path().join(format.filename())),
                live: ready.running.then(|| Arc::downgrade(&process.relay)),
                offset: start_position_seconds,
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
                process.monitor(
                    owner,
                    session_id,
                    tx,
                    coupled_subtitles,
                    Some(permit),
                    stop_rx,
                )
            }));
        } else {
            // Progressive FFmpeg already finished during startup: release compute permit.
            drop(permit);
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
                    subtitle_backfill,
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
