//! Dynamic VOD HLS session startup wiring.
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::{ClientCapabilities, DeliveryMode, HdrProfile};
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, StartTransformSessionResponse, TransformPolicyLimits,
};
use tempfile::TempDir;
use tokio::sync::{OwnedSemaphorePermit, watch};
use uuid::Uuid;

use crate::{
    OutputFormat, TransformPlan, WorkerFfmpegPlugin,
    assets::{Extraction, Files, RESUME_SUBTITLE_THRESHOLD_SECS},
    command::{should_decouple_subtitles, subtitle_backfill_args, subtitle_pass1_args},
    hls::{
        HLS_TARGET_SEGMENT_SECS, HlsLaunchParams, HlsSession, VodPlaylist, estimate_hls_bandwidth,
        keyframes, plan_hls_audio_tracks,
    },
    plan::is_hdr_profile,
    probe::Probe,
    probe_cache::ProbeCacheKey,
    process::{ManagedProcess, Running, SubtitleBackfill},
    progressive::{OutputState, ReadyProbe},
    source::Relay,
    trickplay::{Preview, Video},
};

use super::{AbortOnDrop, Session, expiry_timestamp, spawn_ffmpeg, startup};

impl WorkerFfmpegPlugin {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn start_hls_vod(
        &self,
        dir: TempDir,
        relay: Arc<Relay>,
        cache_key: ProbeCacheKey,
        declared_size: u64,
        source_expiry: Option<SystemTime>,
        speculative_keyframes: Option<AbortOnDrop<Option<Vec<f64>>>>,
        input: Arc<Probe>,
        total_duration: f64,
        start_position_seconds: f64,
        media: MediaStreamDescriptor,
        probed_source_hdr: Option<HdrProfile>,
        client: ClientCapabilities,
        limits: TransformPolicyLimits,
        plan: TransformPlan,
        extraction: Extraction,
        permit: OwnedSemaphorePermit,
    ) -> Result<StartTransformSessionResponse, ConnectError> {
        let cfg = &self.inner.config;
        let playlist = if plan.planned_mode == DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE {
            drop(speculative_keyframes);
            VodPlaylist::uniform(total_duration, HLS_TARGET_SEGMENT_SECS)
        } else {
            let kfs = match self
                .inner
                .probe_cache
                .get_keyframes(&cache_key, declared_size)
                .await
            {
                Some(cached) => {
                    drop(speculative_keyframes);
                    cached
                }
                None => {
                    let extracted = match speculative_keyframes {
                        Some(handle) => handle.join().await.flatten(),
                        None => keyframes::extract_keyframes_from_relay(relay.port).await,
                    };
                    let shared = extracted.as_deref().map(Arc::<[f64]>::from);
                    self.inner
                        .probe_cache
                        .insert_keyframes(cache_key, extracted, declared_size, source_expiry)
                        .await;
                    shared
                }
            };
            match kfs {
                Some(kfs) => {
                    VodPlaylist::from_keyframes(total_duration, &kfs, HLS_TARGET_SEGMENT_SECS)
                }
                None => VodPlaylist::uniform(total_duration, HLS_TARGET_SEGMENT_SECS),
            }
        };
        let warm_idx = playlist.segment_for_position(start_position_seconds);
        let use_absolute_segment_times = self.use_absolute_segment_times().await;
        let params = HlsLaunchParams {
            mode: plan.planned_mode,
            hw_accel: plan.planned_hw_accel,
            vaapi_device: cfg.vaapi_device.clone(),
            source_video_codec: media.video_codec.clone(),
            max_video_bitrate_kbps: limits.max_video_bitrate_kbps,
            scale_height: (client.max_height > 0 && media.height > client.max_height)
                .then_some(client.max_height),
            tone_map: media.hdr_profile.as_known().is_some_and(is_hdr_profile),
            max_channels: client.max_audio_channels,
            use_absolute_segment_times,
        };
        let decouple_subtitles = should_decouple_subtitles(plan.planned_mode, &extraction);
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
        let audio_tracks = plan_hls_audio_tracks(&input, plan.planned_mode, &media, &client);
        let multi_audio = audio_tracks.len() >= 2;
        let bandwidth = estimate_hls_bandwidth(
            plan.planned_mode,
            limits.max_video_bitrate_kbps,
            input.bitrate_bps(),
            media.height,
        );
        let (hls_session, warm_seg_path) = HlsSession::start_initial(
            playlist,
            audio_tracks,
            media.width,
            media.height,
            bandwidth,
            warm_idx,
            dir.path().to_owned(),
            cfg.ffmpeg_bin.clone(),
            cfg.max_output_bytes,
            relay.clone(),
            Arc::clone(&self.inner.slots),
            permit,
            params,
            &extraction,
        )
        .await?;

        let init_filename = if multi_audio {
            "init_v.mp4"
        } else {
            "init.mp4"
        };
        let produced = match Probe::output_ready(
            cfg,
            &ReadyProbe::Concat {
                first: dir.path().join(init_filename),
                second: warm_seg_path,
                format: "mp4",
            },
        )
        .await
        {
            Ok(p) => p,
            Err(err) => {
                hls_session.close().await;
                return Err(err);
            }
        };
        let expected_audio_codec = multi_audio.then(|| {
            if plan.planned_mode == DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX {
                media.audio_codec.as_str()
            } else {
                "aac"
            }
        });
        let mut output = match startup::verify_output_with_audio(
            &produced,
            expected_audio_codec,
            plan.planned_mode,
            &media,
            probed_source_hdr,
            &client,
            &limits,
        ) {
            Ok(out) => out,
            Err(err) => {
                hls_session.close().await;
                return Err(err);
            }
        };
        hls_session.set_master_resolution(output.width, output.height);

        let id = Uuid::now_v7().to_string();
        let base = self.session_url(&id)?;
        let url = format!("{base}/index.m3u8");
        let (fonts, files) = match extraction.publish_fonts(dir.path(), &base).await {
            Ok(pub_fonts) => pub_fonts,
            Err(err) => {
                hls_session.close().await;
                return Err(err);
            }
        };
        // Defer subtitle extraction spawn until after `init.mp4` + initial segment
        // verification succeed so Pass 1 does not contend for upstream bandwidth
        // and CPU during initial playback startup.
        let mut subtitle_process = if decouple_subtitles {
            let args =
                subtitle_pass1_args(relay.port, dir.path(), &extraction, start_position_seconds);
            match spawn_ffmpeg(&cfg.ffmpeg_bin, &args, "ffmpeg subtitle") {
                Ok(child) => Some(Running::new(child, relay.clone())),
                Err(err) => {
                    hls_session.close().await;
                    return Err(err);
                }
            }
        } else {
            None
        };
        let (embedded_subtitles, pending_subtitles) =
            extraction.prepare_subtitles(&id, &base, fonts);
        let (_, output_state) = watch::channel(OutputState::Complete);
        let (subtitle_tx, subtitle_state, pending_files, decoupled_subtitles) =
            if decouple_subtitles {
                let (tx, rx) = watch::channel(OutputState::Writing);
                let map = pending_subtitles.pending_files();
                (Some(tx), rx, map, Some(pending_subtitles))
            } else {
                (None, output_state.clone(), Files::new(), None)
            };

        let chapters = input.chapters(0.0);
        let lifetime = Duration::from_secs(cfg.session_ttl_secs);
        output.session_id = id.clone();
        output.stream_url = url.clone();
        output.delivery_mode = plan.planned_mode.into();
        output.container = OutputFormat::HlsFmp4.container().into();
        output.supports_byte_range = false;
        output.expires_at = Some(expiry_timestamp(lifetime)).into();

        let mut session = Session::new(
            dir,
            Instant::now() + lifetime,
            OutputFormat::HlsFmp4,
            Some(Arc::clone(&hls_session)),
            output_state,
            subtitle_state,
            files,
            pending_files,
        );
        let video = Video::Transformed {
            path: None,
            live: Some(Arc::downgrade(hls_session.relay())),
            offset: 0.0,
        };
        let (preview, sheet, task) = Preview::new(
            cfg,
            total_duration,
            &base,
            session.dir.path(),
            video,
            self.inner.metrics.lazy_preview.clone(),
        );
        session.preview = Some(preview);
        session.push_task(task);

        if let (Some(sub_proc), Some(sub_tx), Some(sub_pending)) =
            (subtitle_process.take(), subtitle_tx, decoupled_subtitles)
        {
            let owner = Arc::downgrade(&self.inner);
            let session_id = id.clone();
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
        self.publish(id.clone(), session).await?;
        Ok(StartTransformSessionResponse {
            transform_session_id: id,
            active_mode: plan.planned_mode.into(),
            playlist_or_stream_url: url,
            output_stream: Some(output).into(),
            embedded_subtitles,
            chapters,
            trickplay: Some(sheet).into(),
            ..Default::default()
        })
    }
}
