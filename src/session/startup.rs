//! Wait for first playable output fragment, verify stream constraints, and wire asset states.
use std::fs::Metadata;
use std::path::Path;
use std::time::Duration;

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::{ClientCapabilities, DeliveryMode};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, SubtitleTrack, TransformPolicyLimits,
};
use tokio::sync::watch;
use tokio::time::sleep;
use uuid::Uuid;

use crate::{
    OutputFormat, WorkerFfmpegPlugin,
    assets::{Extraction, Files, PendingSubtitles},
    plan::{accepts_depth, format_depth_limit},
    probe::Probe,
    process::Running,
    progressive::{self, OutputState, ReadyProbe},
};

pub(super) struct StartupReady {
    pub running: bool,
    pub file: Metadata,
    pub output: MediaStreamDescriptor,
    pub id: String,
    pub base: String,
    pub url: String,
    pub files: Files,
    pub embedded_subtitles: Vec<SubtitleTrack>,
    pub state_tx: Option<watch::Sender<OutputState>>,
    pub output_state: watch::Receiver<OutputState>,
    pub subtitle_tx: Option<watch::Sender<OutputState>>,
    pub subtitle_state: watch::Receiver<OutputState>,
    pub pending_files: Files,
    pub coupled_subtitles: PendingSubtitles,
    pub decoupled_subtitles: Option<PendingSubtitles>,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn await_ready(
    worker: &WorkerFfmpegPlugin,
    process: &mut Running,
    dir: &Path,
    format: OutputFormat,
    planned_mode: DeliveryMode,
    media: &MediaStreamDescriptor,
    client: &ClientCapabilities,
    limits: &TransformPolicyLimits,
    extraction: Extraction,
    decouple_subtitles: bool,
) -> Result<StartupReady, ConnectError> {
    let cfg = &worker.inner.config;
    let mut running = true;
    let mut ready_probe: Option<ReadyProbe> = None;
    loop {
        if process.finished(dir, cfg.max_output_bytes).await? {
            running = false;
            break;
        }
        if extraction.fonts_ready(dir).await
            && let Some(target) = progressive::first_playable(format, dir).await
        {
            ready_probe = Some(target);
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    let path = dir.join(format.filename());
    let file = tokio::fs::metadata(&path)
        .await
        .map_err(|_| ConnectError::data_loss("ffmpeg startup failed: no output produced"))?;
    let produced = match &ready_probe {
        Some(target) => Probe::output_ready(cfg, target).await?,
        None => match format {
            OutputFormat::Hls => Probe::output(cfg, &dir.join("seg_00000.ts")).await?,
            OutputFormat::HlsFmp4 => {
                Probe::output_ready(
                    cfg,
                    &ReadyProbe::Concat {
                        first: dir.join("init.mp4"),
                        second: dir.join("seg_00000.m4s"),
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
    if !accepts_depth(client, &output.video_codec, output_depth) {
        let depth_label = output_depth
            .map(|d| format!("{d}-bit"))
            .unwrap_or_else(|| "unknown bit-depth".into());
        return Err(ConnectError::failed_precondition(format!(
            "video policy rejected: output {depth_label} {} exceeds client bit-depth limit ({})",
            output.video_codec,
            format_depth_limit(client, &output.video_codec),
        )));
    }
    if planned_mode != DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
        && limits.preserve_hdr_metadata
        && media.hdr_profile != output.hdr_profile
    {
        return Err(ConnectError::failed_precondition(
            "video policy rejected: HDR preservation could not be verified on output stream",
        ));
    }

    let id = Uuid::now_v7().to_string();
    let base = worker.session_url(&id)?;
    let url = format!("{base}/{}", format.filename());
    let (fonts, mut files) = extraction.publish_fonts(dir, &base).await?;
    let (embedded_subtitles, pending_subtitles) = extraction.prepare_subtitles(&id, &base, fonts);
    let (state_tx, output_state) = if running {
        let (tx, rx) = watch::channel(OutputState::Writing);
        (Some(tx), rx)
    } else {
        let (_, rx) = watch::channel(OutputState::Complete);
        (None, rx)
    };
    let (subtitle_tx, subtitle_state, pending_files, coupled_subtitles, decoupled_subtitles) =
        if decouple_subtitles {
            let (tx, rx) = watch::channel(OutputState::Writing);
            let pending_map = pending_subtitles.pending_files();
            (
                Some(tx),
                rx,
                pending_map,
                PendingSubtitles::default(),
                Some(pending_subtitles),
            )
        } else if running {
            let pending_map = pending_subtitles.pending_files();
            (
                None,
                output_state.clone(),
                pending_map,
                pending_subtitles,
                None,
            )
        } else {
            files.extend(pending_subtitles.validate_all(dir).await?);
            (
                None,
                output_state.clone(),
                Files::new(),
                PendingSubtitles::default(),
                None,
            )
        };

    Ok(StartupReady {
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
        subtitle_tx,
        subtitle_state,
        pending_files,
        coupled_subtitles,
        decoupled_subtitles,
    })
}
