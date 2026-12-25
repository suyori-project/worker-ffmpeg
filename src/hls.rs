//! On-demand dynamic VOD HLS session controller with random-access seeking.
pub(crate) mod keyframes;
pub(crate) mod playlist;
pub(crate) mod runner;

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
use runner::{ActiveRunner, segment_ready};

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
}

pub(crate) struct HlsRuntimeState {
    pub generation: u64,
    pub runner: Option<ActiveRunner>,
    pub last_requested_idx: usize,
    pub last_segment_request: Instant,
    pub closed: bool,
    pub last_error: Option<String>,
}

/// Shared on-demand VOD HLS session controller owned by `Session`.
pub(crate) struct HlsSession {
    playlist: VodPlaylist,
    dir: PathBuf,
    ffmpeg_bin: String,
    max_output_bytes: u64,
    relay: Arc<Relay>,
    compute_slots: Arc<Semaphore>,
    params: HlsLaunchParams,
    state: Arc<Mutex<HlsRuntimeState>>,
    notify: Arc<Notify>,
}

impl HlsSession {
    /// Spawn generation 0 at `warm_idx`, wait for canonical `init.mp4`, fonts,
    /// and the initial segment `seg_{warm_idx:05}.m4s`, then return the live controller.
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
        let seg_start = playlist.segment_start(warm_idx).unwrap_or(0.0);
        let args = hls_runner_args(
            &HlsRunnerInvocation {
                input_port: relay.port,
                mode: params.mode,
                hw_accel: params.hw_accel,
                vaapi_device: &params.vaapi_device,
                source_video_codec: &params.source_video_codec,
                max_video_bitrate_kbps: params.max_video_bitrate_kbps,
                scale_height: params.scale_height,
                tone_map: params.tone_map,
                max_channels: params.max_channels,
                start_position_seconds: seg_start,
                start_number: warm_idx,
                init_filename: "init.mp4",
                playlist_filename: "gen_0.m3u8",
                output_dir: &dir,
            },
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
                let _ = child.kill().await;
                return Err(err);
            }
            let init_ok = tokio::fs::metadata(&init_path)
                .await
                .is_ok_and(|m| m.is_file() && m.len() > 0);
            if init_ok && extraction.fonts_ready(&dir).await && segment_ready(&dir, warm_idx).await
            {
                break;
            }
            sleep(Duration::from_millis(40)).await;
        }

        let init_ok = tokio::fs::metadata(&init_path)
            .await
            .is_ok_and(|m| m.is_file() && m.len() > 0);
        if !init_ok || !segment_ready(&dir, warm_idx).await {
            if still_running {
                let _ = child.kill().await;
            }
            return Err(ConnectError::data_loss(
                "ffmpeg startup failed: no output produced",
            ));
        }

        let notify = Arc::new(Notify::new());
        let state = Arc::new(Mutex::new(HlsRuntimeState {
            generation: 0,
            runner: None,
            last_requested_idx: warm_idx,
            last_segment_request: Instant::now(),
            closed: false,
            last_error: None,
        }));
        if still_running {
            let runner = ActiveRunner::spawn(
                0,
                warm_idx,
                Some(warm_idx),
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
            // Short clip finished during startup: release compute permit immediately.
            let _ = tokio::fs::remove_file(dir.join("gen_0.m3u8")).await;
            drop(permit);
        }

        let session = Arc::new(Self {
            playlist,
            dir,
            ffmpeg_bin,
            max_output_bytes,
            relay,
            compute_slots,
            params,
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

    /// Ensure `seg_{idx:05}.m4s` is materialized on disk via fast-path cache hit,
    /// in-window wait, or clean seek/restart of FFmpeg at `boundaries[idx]`.
    pub(crate) async fn ensure_segment(&self, idx: usize, expires: Instant) -> SegmentOutcome {
        if !self.has_segment(idx) || Instant::now() >= expires {
            return SegmentOutcome::NotFound;
        }
        let seg_path = self.dir.join(format!("seg_{idx:05}.m4s"));

        // Fast path: already materialized on disk.
        if segment_ready(&self.dir, idx).await {
            let mut guard = self.state.lock().await;
            if guard.closed {
                return SegmentOutcome::NotFound;
            }
            guard.last_requested_idx = idx;
            guard.last_segment_request = Instant::now();
            return SegmentOutcome::Ready(seg_path);
        }

        // Coordinate wait vs seek/restart under lock so concurrent seeks serialize cleanly.
        {
            let mut guard = self.state.lock().await;
            if guard.closed {
                return SegmentOutcome::NotFound;
            }
            guard.last_requested_idx = idx;
            guard.last_segment_request = Instant::now();

            if segment_ready(&self.dir, idx).await {
                return SegmentOutcome::Ready(seg_path);
            }

            let in_window = guard.runner.as_ref().is_some_and(|r| {
                let runner_pos = r.highest_ready_idx.map_or(r.start_idx, |h| h + 1);
                idx >= r.start_idx && idx <= runner_pos.saturating_add(WAIT_WINDOW_SEGMENTS)
            });

            if !in_window {
                // Cleanly stop & reap any previous runner FIRST so its compute permit is freed.
                if let Some(prev) = guard.runner.take() {
                    prev.stop_and_reap().await;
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

                let Some(seg_start) = self.playlist.segment_start(idx) else {
                    return SegmentOutcome::NotFound;
                };
                guard.generation = guard.generation.saturating_add(1);
                let generation = guard.generation;
                let init_name = format!("init_gen_{generation}.mp4");
                let playlist_name = format!("gen_{generation}.m3u8");
                let args = hls_runner_args(
                    &HlsRunnerInvocation {
                        input_port: self.relay.port,
                        mode: self.params.mode,
                        hw_accel: self.params.hw_accel,
                        vaapi_device: &self.params.vaapi_device,
                        source_video_codec: &self.params.source_video_codec,
                        max_video_bitrate_kbps: self.params.max_video_bitrate_kbps,
                        scale_height: self.params.scale_height,
                        tone_map: self.params.tone_map,
                        max_channels: self.params.max_channels,
                        start_position_seconds: seg_start,
                        start_number: idx,
                        init_filename: &init_name,
                        playlist_filename: &playlist_name,
                        output_dir: &self.dir,
                    },
                    None,
                );
                match spawn_hls_ffmpeg(&self.ffmpeg_bin, &args) {
                    Ok(mut child) => {
                        let stderr = StderrRing::spawn(child.stderr.take());
                        guard.last_error = None;
                        guard.runner = Some(ActiveRunner::spawn(
                            generation,
                            idx,
                            None,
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

        // Wait up to PROGRESSIVE_WAIT_LIMIT (8s) for atomic appearance of seg_{idx:05}.m4s.
        let deadline = expires.min(Instant::now() + PROGRESSIVE_WAIT_LIMIT);
        loop {
            let notified = self.notify.notified();
            if segment_ready(&self.dir, idx).await {
                return SegmentOutcome::Ready(seg_path);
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
                    // Runner exited; double-check disk once more.
                    drop(guard);
                    if segment_ready(&self.dir, idx).await {
                        return SegmentOutcome::Ready(seg_path);
                    }
                    return SegmentOutcome::NotFound;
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
