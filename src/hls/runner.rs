//! Background supervisor, read-ahead cap, atomic readiness tracking, and sliding
//! disk eviction for VOD HLS runners.
use std::collections::HashSet;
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
        initial_ready: HashSet<usize>,
        child: Child,
        stderr: StderrRing,
        permit: OwnedSemaphorePermit,
        dir: PathBuf,
        max_output_bytes: u64,
        state: Arc<Mutex<HlsRuntimeState>>,
        notify: Arc<Notify>,
    ) -> Self {
        let highest = initial_ready.iter().copied().max();
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(supervise_runner(
            generation,
            initial_ready,
            highest,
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
            highest_ready_idx: highest,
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
    mut local_ready: HashSet<usize>,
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
                finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
                return;
            }
            _ = sleep(Duration::from_millis(50)) => {}
        }

        // Advance ready segments strictly from gen_N.m3u8 (appended only after
        // FFmpeg closes seg_XXXXX.m4s).
        let (newly_ready, progressed) =
            sync_listed_segments(&dir, generation, &mut local_ready, &mut highest_ready).await;

        let (last_req, idle_elapsed, closed, evicted) = {
            let mut guard = state.lock().await;
            guard.ready_segments.extend(newly_ready);
            if let Some(runner) = guard.runner.as_mut()
                && runner.generation == generation
            {
                runner.highest_ready_idx = highest_ready;
            }
            let last_req = guard.last_requested_idx;
            let idle_elapsed = guard.last_segment_request.elapsed();
            let closed = guard.closed;
            let evicted = pick_eviction_victims(&mut guard.ready_segments, last_req, highest_ready);
            (last_req, idle_elapsed, closed, evicted)
        };
        for idx in evicted {
            let _ = tokio::fs::remove_file(dir.join(format!("seg_{idx:05}.m4s"))).await;
        }
        if progressed {
            notify.notify_waiters();
        }

        if closed {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
            return;
        }

        if let Err(err) = enforce_budget(&dir, max_output_bytes).await {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, generation, &state, &notify, err.message).await;
            return;
        }

        match child.try_wait() {
            Ok(Some(status)) => {
                if status.success() {
                    // Re-parse gen_N.m3u8 once more so the final closed segment is recorded
                    // before gen_N.m3u8 is cleaned up.
                    let (final_new, _) = sync_listed_segments(
                        &dir,
                        generation,
                        &mut local_ready,
                        &mut highest_ready,
                    )
                    .await;
                    if !final_new.is_empty() {
                        let mut guard = state.lock().await;
                        guard.ready_segments.extend(final_new);
                        if let Some(runner) = guard.runner.as_mut()
                            && runner.generation == generation
                        {
                            runner.highest_ready_idx = highest_ready;
                        }
                    }
                    finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
                } else {
                    let detail = stderr.drain_sanitized().await;
                    let msg = match detail {
                        Some(tail) => format!("hls runner exited ({status}): {tail}"),
                        None => format!("hls runner exited ({status})"),
                    };
                    finish_runner_cleanup(&dir, generation, &state, &notify, Some(msg)).await;
                }
                return;
            }
            Ok(None) => {}
            Err(_) => {
                kill_and_reap(&mut child).await;
                finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
                return;
            }
        }

        let ahead_limit =
            highest_ready.is_some_and(|h| h >= last_req.saturating_add(READ_AHEAD_CAP));
        if ahead_limit || idle_elapsed >= RUNNER_IDLE_TIMEOUT {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
            return;
        }
    }
}

async fn finish_runner_cleanup(
    dir: &Path,
    generation: u64,
    state: &Arc<Mutex<HlsRuntimeState>>,
    notify: &Arc<Notify>,
    last_error: Option<String>,
) {
    let ready_snapshot = {
        let mut guard = state.lock().await;
        if let Some(msg) = last_error {
            guard.last_error = Some(msg);
        }
        if guard
            .runner
            .as_ref()
            .is_some_and(|r| r.generation == generation)
        {
            guard.runner = None;
        }
        guard.ready_segments.clone()
    };
    cleanup_generation_artifacts(dir, generation).await;
    cleanup_unready_segments(dir, &ready_snapshot).await;
    notify.notify_waiters();
}

async fn sync_listed_segments(
    dir: &Path,
    generation: u64,
    local_ready: &mut HashSet<usize>,
    highest_ready: &mut Option<usize>,
) -> (Vec<usize>, bool) {
    let listed = listed_ready_segments(dir, generation).await;
    let mut newly_ready = Vec::new();
    for idx in listed {
        if local_ready.insert(idx) {
            newly_ready.push(idx);
            *highest_ready = Some(highest_ready.map_or(idx, |h| h.max(idx)));
        }
    }
    let progressed = !newly_ready.is_empty();
    (newly_ready, progressed)
}

/// Return every segment index listed in `gen_{generation}.m3u8` whose
/// `seg_XXXXX.m4s` file exists and is non-empty on disk.
pub(crate) async fn listed_ready_segments(dir: &Path, generation: u64) -> Vec<usize> {
    let playlist_path = dir.join(format!("gen_{generation}.m3u8"));
    let Ok(contents) = tokio::fs::read_to_string(&playlist_path).await else {
        return Vec::new();
    };
    let mut ready = Vec::new();
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some(name) = Path::new(line).file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if let Some(idx) = parse_segment_index(name)
            && segment_file_nonempty(dir, idx).await
        {
            ready.push(idx);
        }
    }
    ready
}

pub(crate) async fn segment_file_nonempty(dir: &Path, idx: usize) -> bool {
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

pub(crate) async fn kill_and_reap(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill().await;
    }
    let _ = timeout(Duration::from_secs(2), child.wait()).await;
}

pub(crate) async fn cleanup_generation_artifacts(dir: &Path, generation: u64) {
    let _ = tokio::fs::remove_file(dir.join(format!("gen_{generation}.m3u8"))).await;
    let _ = tokio::fs::remove_file(dir.join(format!("gen_{generation}.m3u8.tmp"))).await;
    if generation > 0 {
        let _ = tokio::fs::remove_file(dir.join(format!("init_gen_{generation}.mp4"))).await;
        let _ = tokio::fs::remove_file(dir.join(format!("init_gen_{generation}.mp4.tmp"))).await;
    }
}

/// Remove any in-flight or orphaned `seg_XXXXX.m4s` file on disk that is not in
/// `ready` so partially written segments can never be served later.
pub(crate) async fn cleanup_unready_segments(dir: &Path, ready: &HashSet<usize>) {
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        if let Some(name_str) = name.to_str()
            && let Some(idx) = parse_segment_index(name_str)
            && !ready.contains(&idx)
        {
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }
}

fn pick_eviction_victims(
    ready_segments: &mut HashSet<usize>,
    anchor: usize,
    newest: Option<usize>,
) -> Vec<usize> {
    if ready_segments.len() <= MAX_RETAINED_SEGMENTS {
        return Vec::new();
    }
    let protect_high = newest.unwrap_or(anchor);
    let mut indices: Vec<usize> = ready_segments.iter().copied().collect();
    indices.sort_by_key(|&idx| {
        if idx >= anchor.saturating_sub(2) && idx <= protect_high {
            0usize
        } else {
            idx.abs_diff(anchor).saturating_add(1)
        }
    });
    let victims: Vec<usize> = indices.into_iter().skip(MAX_RETAINED_SEGMENTS).collect();
    for &idx in &victims {
        ready_segments.remove(&idx);
    }
    victims
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn atomic_readiness_requires_playlist_entry_and_cleans_unready_partials() {
        let dir = tempfile::tempdir().unwrap();
        // In-flight seg_00001.m4s written to disk BEFORE gen_0.m3u8 lists it must NOT be ready.
        tokio::fs::write(dir.path().join("seg_00000.m4s"), b"moof0mdat0")
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_00001.m4s"), b"partial_in_flight")
            .await
            .unwrap();
        tokio::fs::write(
            dir.path().join("gen_0.m3u8"),
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:6.0,\nseg_00000.m4s\n",
        )
        .await
        .unwrap();

        let listed = listed_ready_segments(dir.path(), 0).await;
        assert_eq!(listed, vec![0]);

        // Stopping early deletes unlisted partial seg_00001.m4s while keeping ready seg_00000.m4s.
        let ready: HashSet<usize> = listed.into_iter().collect();
        cleanup_unready_segments(dir.path(), &ready).await;
        assert!(dir.path().join("seg_00000.m4s").exists());
        assert!(!dir.path().join("seg_00001.m4s").exists());

        // Once FFmpeg closes seg_00001.m4s and appends it to gen_0.m3u8, it becomes ready.
        tokio::fs::write(dir.path().join("seg_00001.m4s"), b"moof1mdat1")
            .await
            .unwrap();
        tokio::fs::write(
            dir.path().join("gen_0.m3u8"),
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:6.0,\nseg_00000.m4s\n#EXTINF:6.0,\nseg_00001.m4s\n",
        )
        .await
        .unwrap();
        assert_eq!(listed_ready_segments(dir.path(), 0).await, vec![0, 1]);
    }

    #[test]
    fn eviction_removes_victims_from_ready_segments_and_protects_active_window() {
        let mut ready: HashSet<usize> = (0..30).collect();
        let victims = pick_eviction_victims(&mut ready, 20, Some(26));
        assert_eq!(victims.len(), 30 - MAX_RETAINED_SEGMENTS);
        assert_eq!(ready.len(), MAX_RETAINED_SEGMENTS);
        for v in &victims {
            assert!(!ready.contains(v));
        }
        // Active anchor window [18..=26] must remain protected.
        for protected in 18..=26 {
            assert!(ready.contains(&protected), "missing {protected}");
        }
    }
}
