//! Background supervisor, read-ahead cap, and sliding disk eviction for VOD HLS runners.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Child;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, oneshot};
use tokio::time::{sleep, timeout};

use crate::process::{StderrRing, enforce_budget};

use super::HlsRuntimeState;

/// Maximum segments retained on disk in the sliding window around `last_requested_idx`.
pub(crate) const MAX_RETAINED_SEGMENTS: usize = 24;
/// Stop FFmpeg read-ahead once generated segments pass `last_requested_idx + READ_AHEAD_CAP`.
pub(crate) const READ_AHEAD_CAP: usize = 12;
/// Stop an idle FFmpeg runner when no segment request arrives for this duration.
pub(crate) const RUNNER_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) struct ActiveRunner {
    pub generation: u64,
    pub start_idx: usize,
    pub highest_ready_idx: Option<usize>,
    stop_tx: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl ActiveRunner {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn spawn(
        generation: u64,
        start_idx: usize,
        initial_ready: Option<usize>,
        child: Child,
        stderr: StderrRing,
        permit: OwnedSemaphorePermit,
        dir: PathBuf,
        max_output_bytes: u64,
        state: Arc<Mutex<HlsRuntimeState>>,
        notify: Arc<Notify>,
    ) -> Self {
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(supervise_runner(
            generation,
            start_idx,
            initial_ready,
            child,
            stderr,
            permit,
            dir,
            max_output_bytes,
            state,
            notify,
            stop_rx,
        ));
        Self {
            generation,
            start_idx,
            highest_ready_idx: initial_ready,
            stop_tx: Some(stop_tx),
            task: Some(task),
        }
    }

    pub(crate) fn signal_stop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }

    pub(crate) async fn stop_and_reap(mut self) {
        self.signal_stop();
        if let Some(mut task) = self.task.take()
            && timeout(Duration::from_secs(5), &mut task).await.is_err()
        {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for ActiveRunner {
    fn drop(&mut self) {
        self.signal_stop();
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn supervise_runner(
    generation: u64,
    start_idx: usize,
    mut highest_ready: Option<usize>,
    mut child: Child,
    mut stderr: StderrRing,
    permit: OwnedSemaphorePermit,
    dir: PathBuf,
    max_output_bytes: u64,
    state: Arc<Mutex<HlsRuntimeState>>,
    notify: Arc<Notify>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let _permit = permit;
    loop {
        tokio::select! {
            _ = &mut stop_rx => {
                kill_and_reap(&mut child).await;
                cleanup_generation_artifacts(&dir, generation).await;
                notify.notify_waiters();
                return;
            }
            _ = sleep(Duration::from_millis(50)) => {}
        }

        // Advance highest contiguous ready segment produced by this generation.
        let mut next_probe = highest_ready.map_or(start_idx, |h| h + 1);
        let mut progressed = false;
        while segment_ready(&dir, next_probe).await {
            highest_ready = Some(next_probe);
            next_probe += 1;
            progressed = true;
        }

        let (last_req, idle_elapsed, closed) = {
            let mut guard = state.lock().await;
            if let Some(runner) = guard.runner.as_mut()
                && runner.generation == generation
            {
                runner.highest_ready_idx = highest_ready;
            }
            (
                guard.last_requested_idx,
                guard.last_segment_request.elapsed(),
                guard.closed,
            )
        };
        if progressed {
            notify.notify_waiters();
        }

        evict_sliding_window(&dir, last_req, highest_ready).await;

        if closed {
            kill_and_reap(&mut child).await;
            cleanup_generation_artifacts(&dir, generation).await;
            notify.notify_waiters();
            return;
        }

        if let Err(err) = enforce_budget(&dir, max_output_bytes).await {
            kill_and_reap(&mut child).await;
            cleanup_generation_artifacts(&dir, generation).await;
            let mut guard = state.lock().await;
            guard.last_error = err.message;
            if guard
                .runner
                .as_ref()
                .is_some_and(|r| r.generation == generation)
            {
                guard.runner = None;
            }
            notify.notify_waiters();
            return;
        }

        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    let detail = stderr.drain_sanitized().await;
                    let mut guard = state.lock().await;
                    guard.last_error = Some(match detail {
                        Some(tail) => format!("hls runner exited ({status}): {tail}"),
                        None => format!("hls runner exited ({status})"),
                    });
                }
                // Drain any final segments renamed right as FFmpeg exited.
                while segment_ready(&dir, next_probe).await {
                    next_probe += 1;
                }
                cleanup_generation_artifacts(&dir, generation).await;
                let mut guard = state.lock().await;
                if guard
                    .runner
                    .as_ref()
                    .is_some_and(|r| r.generation == generation)
                {
                    guard.runner = None;
                }
                notify.notify_waiters();
                return;
            }
            Ok(None) => {}
            Err(_) => {
                kill_and_reap(&mut child).await;
                cleanup_generation_artifacts(&dir, generation).await;
                notify.notify_waiters();
                return;
            }
        }

        let ahead_limit =
            highest_ready.is_some_and(|h| h >= last_req.saturating_add(READ_AHEAD_CAP));
        if ahead_limit || idle_elapsed >= RUNNER_IDLE_TIMEOUT {
            kill_and_reap(&mut child).await;
            cleanup_generation_artifacts(&dir, generation).await;
            let mut guard = state.lock().await;
            if guard
                .runner
                .as_ref()
                .is_some_and(|r| r.generation == generation)
            {
                guard.runner = None;
            }
            notify.notify_waiters();
            return;
        }
    }
}

pub(crate) async fn segment_ready(dir: &Path, idx: usize) -> bool {
    let path = dir.join(format!("seg_{idx:05}.m4s"));
    tokio::fs::metadata(&path)
        .await
        .is_ok_and(|meta| meta.is_file() && meta.len() > 0)
}

pub(crate) fn parse_segment_index(name: &str) -> Option<usize> {
    name.strip_prefix("seg_")?
        .strip_suffix(".m4s")?
        .parse::<usize>()
        .ok()
}

async fn kill_and_reap(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill().await;
    }
    let _ = timeout(Duration::from_secs(2), child.wait()).await;
}

async fn cleanup_generation_artifacts(dir: &Path, generation: u64) {
    let _ = tokio::fs::remove_file(dir.join(format!("gen_{generation}.m3u8"))).await;
    let _ = tokio::fs::remove_file(dir.join(format!("gen_{generation}.m3u8.tmp"))).await;
    if generation > 0 {
        let _ = tokio::fs::remove_file(dir.join(format!("init_gen_{generation}.mp4"))).await;
        let _ = tokio::fs::remove_file(dir.join(format!("init_gen_{generation}.mp4.tmp"))).await;
    }
}

async fn evict_sliding_window(dir: &Path, anchor: usize, newest: Option<usize>) {
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return;
    };
    let mut segments: Vec<(usize, PathBuf)> = Vec::new();
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        if let Some(name_str) = name.to_str()
            && let Some(idx) = parse_segment_index(name_str)
        {
            segments.push((idx, entry.path()));
        }
    }
    if segments.len() <= MAX_RETAINED_SEGMENTS {
        return;
    }
    // Keep segments closest to the active playback/read-ahead window; evict farthest first.
    let protect_high = newest.unwrap_or(anchor);
    segments.sort_by_key(|&(idx, _)| {
        if idx >= anchor.saturating_sub(2) && idx <= protect_high {
            0usize
        } else {
            idx.abs_diff(anchor).saturating_add(1)
        }
    });
    for (_, path) in segments.into_iter().skip(MAX_RETAINED_SEGMENTS) {
        let _ = tokio::fs::remove_file(path).await;
    }
}
