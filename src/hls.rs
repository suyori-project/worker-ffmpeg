//! On-demand dynamic VOD HLS session controller with random-access seeking.
pub(crate) mod keyframes;
pub(crate) mod playlist;
pub(crate) mod runner;
pub(crate) mod validate;

use std::collections::HashSet;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::{DeliveryMode, HardwareAccelKind};
use tokio::process::Command;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::time::{sleep, timeout};

use crate::{
    assets::Extraction,
    command::{HlsRunnerInvocation, hls_runner_args},
    diagnostics::format_exit_status,
    http::PROGRESSIVE_WAIT_LIMIT,
    process::{StderrRing, enforce_budget},
    source::Relay,
};

pub(crate) use playlist::{HLS_TARGET_SEGMENT_SECS, VodPlaylist};
use runner::{
    ActiveRunner, cleanup_generation_artifacts, cleanup_unready_segments, kill_and_reap,
    listed_ready_segments, reject_if_truncated, segment_file_valid_fmp4,
};
use validate::{InitVideoTrack, parse_init_video_track_file};

const WAIT_WINDOW_SEGMENTS: usize = 3;
const PERMIT_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// Outcome of an on-demand HLS segment lookup.
pub(crate) enum SegmentOutcome {
    Ready(PathBuf),
    RetryLater,
    NotFound,
}

/// Immutable FFmpeg configuration captured at session creation for seek restarts.
#[derive(Clone)]
pub(crate) struct HlsLaunchParams {
    pub mode: DeliveryMode,
    pub hw_accel: HardwareAccelKind,
    pub vaapi_device: String,
    pub source_video_codec: String,
    pub max_video_bitrate_kbps: Option<u32>,
    pub scale_height: Option<u32>,
    pub tone_map: bool,
    pub max_channels: u32,
    pub use_absolute_segment_times: bool,
}

pub(crate) struct HlsRuntimeState {
    pub generation: u64,
    pub runner: Option<ActiveRunner>,
    pub ready_segments: HashSet<usize>,
    pub last_requested_idx: usize,
    pub last_segment_request: Instant,
    pub closed: bool,
    pub last_error: Option<String>,
}

/// Shared on-demand VOD HLS session controller owned by `Session`.
pub(crate) struct HlsSession {
    playlist: Arc<VodPlaylist>,
    init_video: Option<InitVideoTrack>,
    dir: PathBuf,
    ffmpeg_bin: String,
    max_output_bytes: u64,
    relay: Arc<Relay>,
    compute_slots: Arc<Semaphore>,
    params: HlsLaunchParams,
    seek_lock: Mutex<()>,
    state: Arc<Mutex<HlsRuntimeState>>,
    notify: Arc<Notify>,
}

impl HlsSession {
    /// Spawn generation 0 at `warm_idx`, wait for canonical `init.mp4`, fonts,
    /// and atomic completion of `seg_{warm_idx:05}.m4s` (listed in `gen_0.m3u8`),
    /// then return the live controller.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_initial(
        playlist: VodPlaylist,
        warm_idx: usize,
        dir: PathBuf,
        ffmpeg_bin: String,
        max_output_bytes: u64,
        relay: Arc<Relay>,
        compute_slots: Arc<Semaphore>,
        permit: OwnedSemaphorePermit,
        params: HlsLaunchParams,
        extraction: &Extraction,
    ) -> Result<(Arc<Self>, PathBuf), ConnectError> {
        let args = build_runner_args(
            &playlist,
            &params,
            relay.port,
            warm_idx,
            "init.mp4",
            "gen_0.m3u8",
            &dir,
            Some(extraction),
        );
        let mut child = spawn_hls_ffmpeg(&ffmpeg_bin, &args)?;
        let mut stderr = StderrRing::spawn(child.stderr.take());
        let init_path = dir.join("init.mp4");
        let warm_seg_path = dir.join(format!("seg_{warm_idx:05}.m4s"));

        let mut still_running = true;
        loop {
            match child.try_wait() {
                Ok(Some(exit)) if !exit.success() => {
                    let detail = stderr.drain_sanitized().await;
                    cleanup_generation_artifacts(&dir, 0).await;
                    cleanup_unready_segments(&dir, &HashSet::new()).await;
                    let msg = match detail {
                        Some(tail) => format!(
                            "ffmpeg startup failed: process exited with {} ({tail})",
                            format_exit_status(exit)
                        ),
                        None => format!(
                            "ffmpeg startup failed: process exited with {}",
                            format_exit_status(exit)
                        ),
                    };
                    return Err(ConnectError::unavailable(msg));
                }
                Ok(Some(_)) => {
                    still_running = false;
                    break;
                }
                Ok(None) => {}
                Err(_) => return Err(ConnectError::internal("ffmpeg wait failed")),
            }
            if let Err(err) = enforce_budget(&dir, max_output_bytes).await {
                kill_and_reap(&mut child).await;
                cleanup_generation_artifacts(&dir, 0).await;
                cleanup_unready_segments(&dir, &HashSet::new()).await;
                return Err(err);
            }
            let init_ok = tokio::fs::metadata(&init_path)
                .await
                .is_ok_and(|m| m.is_file() && m.len() > 0);
            if init_ok
                && extraction.fonts_ready(&dir).await
                && listed_ready_segments(&dir, 0).await.contains(&warm_idx)
            {
                break;
            }
            sleep(Duration::from_millis(40)).await;
        }

        let mut initial_ready: HashSet<usize> =
            listed_ready_segments(&dir, 0).await.into_iter().collect();
        if !still_running && segment_file_valid_fmp4(&dir, warm_idx).await {
            initial_ready.insert(warm_idx);
        }
        let init_ok = tokio::fs::metadata(&init_path)
            .await
            .is_ok_and(|m| m.is_file() && m.len() > 0);
        let init_video = if init_ok {
            parse_init_video_track_file(&init_path).await
        } else {
            None
        };
        let last_playlist_idx = playlist.segment_count().saturating_sub(1);
        if !still_running
            && let Some(highest) = initial_ready.iter().copied().max()
            && highest < last_playlist_idx
            && reject_if_truncated(&dir, highest, &playlist, init_video.as_ref()).await
        {
            initial_ready.remove(&highest);
        }
        if !init_ok || !initial_ready.contains(&warm_idx) {
            if still_running {
                kill_and_reap(&mut child).await;
            }
            cleanup_generation_artifacts(&dir, 0).await;
            cleanup_unready_segments(&dir, &HashSet::new()).await;
            return Err(ConnectError::data_loss(
                "ffmpeg startup failed: no output produced",
            ));
        }

        let playlist = Arc::new(playlist);
        let notify = Arc::new(Notify::new());
        let state = Arc::new(Mutex::new(HlsRuntimeState {
            generation: 0,
            runner: None,
            ready_segments: initial_ready.clone(),
            last_requested_idx: warm_idx,
            last_segment_request: Instant::now(),
            closed: false,
            last_error: None,
        }));
        if still_running {
            let runner = ActiveRunner::spawn(
                0,
                warm_idx,
                initial_ready,
                Arc::clone(&playlist),
                init_video,
                child,
                stderr,
                permit,
                dir.clone(),
                max_output_bytes,
                Arc::clone(&state),
                Arc::clone(&notify),
            );
            state.lock().await.runner = Some(runner);
        } else {
            // Short clip finished during startup: clean up gen_0 list and release permit.
            cleanup_generation_artifacts(&dir, 0).await;
            cleanup_unready_segments(&dir, &initial_ready).await;
            drop(permit);
        }

        let session = Arc::new(Self {
            playlist,
            init_video,
            dir,
            ffmpeg_bin,
            max_output_bytes,
            relay,
            compute_slots,
            params,
            seek_lock: Mutex::new(()),
            state,
            notify,
        });
        Ok((session, warm_seg_path))
    }

    pub(crate) fn playlist_m3u8(&self) -> &str {
        self.playlist.m3u8()
    }

    pub(crate) fn relay(&self) -> &Arc<Relay> {
        &self.relay
    }

    pub(crate) fn has_segment(&self, idx: usize) -> bool {
        idx < self.playlist.segment_count()
    }

    async fn is_ready(&self, idx: usize) -> Option<bool> {
        let ready = {
            let mut guard = self.state.lock().await;
            if guard.closed {
                return None;
            }
            guard.last_requested_idx = idx;
            guard.last_segment_request = Instant::now();
            guard.ready_segments.contains(&idx)
        };
        if !ready {
            return Some(false);
        }
        if segment_file_valid_fmp4(&self.dir, idx).await {
            return Some(true);
        }
        let _ = tokio::fs::remove_file(self.dir.join(format!("seg_{idx:05}.m4s"))).await;
        self.state.lock().await.ready_segments.remove(&idx);
        Some(false)
    }

    /// Ensure `seg_{idx:05}.m4s` is atomically finalized on disk via fast-path
    /// cache hit, in-window wait, or clean seek/restart of FFmpeg at `boundaries[idx]`.
    pub(crate) async fn ensure_segment(&self, idx: usize, expires: Instant) -> SegmentOutcome {
        if !self.has_segment(idx) || Instant::now() >= expires {
            return SegmentOutcome::NotFound;
        }
        let seg_path = self.dir.join(format!("seg_{idx:05}.m4s"));

        // Fast path: already finalized and tracked in ready_segments.
        match self.is_ready(idx).await {
            None => return SegmentOutcome::NotFound,
            Some(true) => return SegmentOutcome::Ready(seg_path),
            Some(false) => {}
        }

        // Serialize seek restarts via `seek_lock` while never holding `state`
        // across `stop_and_reap` or permit acquisition (prevents supervisor deadlocks).
        {
            let _seek_guard = self.seek_lock.lock().await;
            match self.is_ready(idx).await {
                None => return SegmentOutcome::NotFound,
                Some(true) => return SegmentOutcome::Ready(seg_path),
                Some(false) => {}
            }

            let prev_runner = {
                let mut guard = self.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                let in_window = guard.runner.as_ref().is_some_and(|r| {
                    let runner_pos = r.highest_ready_idx.map_or(r.start_idx, |h| h + 1);
                    idx >= r.start_idx && idx <= runner_pos.saturating_add(WAIT_WINDOW_SEGMENTS)
                });
                if in_window {
                    None
                } else {
                    Some(guard.runner.take())
                }
            };

            if let Some(prev) = prev_runner {
                if let Some(active) = prev {
                    active.stop_and_reap().await;
                }
                let permit = match timeout(
                    PERMIT_WAIT_TIMEOUT,
                    self.compute_slots.clone().acquire_owned(),
                )
                .await
                {
                    Ok(Ok(permit)) => permit,
                    Ok(Err(_)) => return SegmentOutcome::NotFound,
                    Err(_) => return SegmentOutcome::RetryLater,
                };

                if self.playlist.segment_start(idx).is_none() {
                    return SegmentOutcome::NotFound;
                }

                let mut guard = self.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                guard.generation = guard.generation.saturating_add(1);
                let generation = guard.generation;
                let init_name = format!("init_gen_{generation}.mp4");
                let playlist_name = format!("gen_{generation}.m3u8");
                let args = build_runner_args(
                    &self.playlist,
                    &self.params,
                    self.relay.port,
                    idx,
                    &init_name,
                    &playlist_name,
                    &self.dir,
                    None,
                );
                match spawn_hls_ffmpeg(&self.ffmpeg_bin, &args) {
                    Ok(mut child) => {
                        // Any cached segment >= idx will be overwritten in place by
                        // this runner; drop it from ready_segments until finalized.
                        guard.ready_segments.retain(|&s| s < idx);
                        let stderr = StderrRing::spawn(child.stderr.take());
                        guard.last_error = None;
                        guard.runner = Some(ActiveRunner::spawn(
                            generation,
                            idx,
                            HashSet::new(),
                            Arc::clone(&self.playlist),
                            self.init_video,
                            child,
                            stderr,
                            permit,
                            self.dir.clone(),
                            self.max_output_bytes,
                            Arc::clone(&self.state),
                            Arc::clone(&self.notify),
                        ));
                    }
                    Err(err) => {
                        guard.last_error = err.message;
                        return SegmentOutcome::RetryLater;
                    }
                }
            }
        }

        // Wait up to PROGRESSIVE_WAIT_LIMIT (8s) for atomic readiness of seg_{idx:05}.m4s.
        let deadline = expires.min(Instant::now() + PROGRESSIVE_WAIT_LIMIT);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.is_ready(idx).await {
                None => return SegmentOutcome::NotFound,
                Some(true) => return SegmentOutcome::Ready(seg_path),
                Some(false) => {}
            }
            let now = Instant::now();
            if now >= expires {
                return SegmentOutcome::NotFound;
            }
            {
                let guard = self.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                if guard.runner.is_none() {
                    let ready = guard.ready_segments.contains(&idx);
                    drop(guard);
                    if ready && segment_file_valid_fmp4(&self.dir, idx).await {
                        return SegmentOutcome::Ready(seg_path);
                    }
                    if ready {
                        let _ = tokio::fs::remove_file(&seg_path).await;
                        self.state.lock().await.ready_segments.remove(&idx);
                    }
                    // Runner exited prematurely or was stopped before producing
                    // this valid playlist segment; signal retryable 503 so the
                    // next request spawns a fresh runner cleanly at `idx`.
                    return SegmentOutcome::RetryLater;
                }
            }
            if now >= deadline {
                return SegmentOutcome::RetryLater;
            }
            let remaining = deadline.saturating_duration_since(now);
            let _ = timeout(remaining.min(Duration::from_millis(100)), notified).await;
        }
    }

    /// Cleanly terminate and reap any active FFmpeg runner for this session.
    pub(crate) async fn close(&self) {
        let runner = {
            let mut guard = self.state.lock().await;
            guard.closed = true;
            guard.runner.take()
        };
        self.notify.notify_waiters();
        if let Some(active) = runner {
            active.stop_and_reap().await;
        }
    }

    pub(crate) fn signal_stop_sync(&self) {
        if let Ok(mut guard) = self.state.try_lock() {
            guard.closed = true;
            if let Some(runner) = guard.runner.as_mut() {
                runner.signal_stop();
            }
        }
        self.notify.notify_waiters();
    }
}

#[allow(clippy::too_many_arguments)]
fn build_runner_args(
    playlist: &VodPlaylist,
    params: &HlsLaunchParams,
    input_port: u16,
    start_idx: usize,
    init_filename: &str,
    playlist_filename: &str,
    output_dir: &std::path::Path,
    extraction: Option<&Extraction>,
) -> Vec<String> {
    let seg_start = playlist.segment_start(start_idx).unwrap_or(0.0);
    let seek_target = playlist.segment_seek_target(start_idx);
    let splits = if start_idx > 0 && params.use_absolute_segment_times {
        playlist.absolute_split_times(start_idx)
    } else {
        playlist.relative_split_times(start_idx)
    };
    hls_runner_args(
        &HlsRunnerInvocation {
            input_port,
            mode: params.mode,
            hw_accel: params.hw_accel,
            vaapi_device: &params.vaapi_device,
            source_video_codec: &params.source_video_codec,
            max_video_bitrate_kbps: params.max_video_bitrate_kbps,
            scale_height: params.scale_height,
            tone_map: params.tone_map,
            max_channels: params.max_channels,
            start_position_seconds: seg_start,
            seek_target_seconds: seek_target,
            start_number: start_idx,
            split_times: &splits,
            init_filename,
            playlist_filename,
            output_dir,
        },
        extraction,
    )
}

fn spawn_hls_ffmpeg(bin: &str, args: &[String]) -> Result<tokio::process::Child, ConnectError> {
    Command::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|err| {
            ConnectError::unavailable(format!(
                "ffmpeg startup failed: cannot execute ffmpeg ({})",
                err.kind()
            ))
        })
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use suyori_contracts::suyori::common::v1::{DeliveryMode, HardwareAccelKind};

    use super::{HlsLaunchParams, VodPlaylist, build_runner_args};

    fn test_params(mode: DeliveryMode, use_absolute_segment_times: bool) -> HlsLaunchParams {
        HlsLaunchParams {
            mode,
            hw_accel: HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE,
            vaapi_device: "/dev/dri/renderD128".into(),
            source_video_codec: "h264".into(),
            max_video_bitrate_kbps: None,
            scale_height: None,
            tone_map: false,
            max_channels: 2,
            use_absolute_segment_times,
        }
    }

    fn extract_flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.windows(2)
            .find(|w| w[0] == flag)
            .map(|w| w[1].as_str())
    }

    #[test]
    fn build_runner_args_switches_between_absolute_and_relative_segment_times() {
        let playlist = VodPlaylist::uniform(16.0, 4.0);
        assert_eq!(playlist.boundaries(), &[0.0, 4.0, 8.0, 12.0, 16.0]);
        let dir = Path::new("/tmp/hls-split-mode");

        for mode in [
            DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
            DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
        ] {
            // start_idx == 0: identical split points regardless of FFmpeg version.
            let gen0_abs = build_runner_args(
                &playlist,
                &test_params(mode, true),
                5000,
                0,
                "init.mp4",
                "gen_0.m3u8",
                dir,
                None,
            );
            let gen0_rel = build_runner_args(
                &playlist,
                &test_params(mode, false),
                5000,
                0,
                "init.mp4",
                "gen_0.m3u8",
                dir,
                None,
            );
            assert_eq!(
                extract_flag_value(&gen0_abs, "-segment_times"),
                Some("4.000000,8.000000,12.000000")
            );
            assert_eq!(
                extract_flag_value(&gen0_rel, "-segment_times"),
                Some("4.000000,8.000000,12.000000")
            );

            // start_idx == 1: FFmpeg < 6 uses absolute [8.0, 12.0]; FFmpeg >= 6 uses relative [4.0, 8.0].
            let idx1_abs = build_runner_args(
                &playlist,
                &test_params(mode, true),
                5000,
                1,
                "init_gen_1.mp4",
                "gen_1.m3u8",
                dir,
                None,
            );
            let idx1_rel = build_runner_args(
                &playlist,
                &test_params(mode, false),
                5000,
                1,
                "init_gen_1.mp4",
                "gen_1.m3u8",
                dir,
                None,
            );
            assert_eq!(
                extract_flag_value(&idx1_abs, "-segment_times"),
                Some("8.000000,12.000000")
            );
            assert_eq!(
                extract_flag_value(&idx1_rel, "-segment_times"),
                Some("4.000000,8.000000")
            );

            // start_idx == 2: FFmpeg < 6 uses absolute [12.0]; FFmpeg >= 6 uses relative [4.0].
            let idx2_abs = build_runner_args(
                &playlist,
                &test_params(mode, true),
                5000,
                2,
                "init_gen_2.mp4",
                "gen_2.m3u8",
                dir,
                None,
            );
            let idx2_rel = build_runner_args(
                &playlist,
                &test_params(mode, false),
                5000,
                2,
                "init_gen_2.mp4",
                "gen_2.m3u8",
                dir,
                None,
            );
            assert_eq!(
                extract_flag_value(&idx2_abs, "-segment_times"),
                Some("12.000000")
            );
            assert_eq!(
                extract_flag_value(&idx2_rel, "-segment_times"),
                Some("4.000000")
            );

            // Final segment (start_idx == 3): no -segment_times, uses -segment_time 86400.
            let final_abs = build_runner_args(
                &playlist,
                &test_params(mode, true),
                5000,
                3,
                "init_gen_3.mp4",
                "gen_3.m3u8",
                dir,
                None,
            );
            assert_eq!(extract_flag_value(&final_abs, "-segment_times"), None);
            assert_eq!(
                extract_flag_value(&final_abs, "-segment_time"),
                Some("86400")
            );
        }
    }
}
