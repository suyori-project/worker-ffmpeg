//! Background supervisor, read-ahead cap, atomic readiness tracking, strict
//! ISO-BMFF validation, premature-EOF truncation guard, and sliding disk
//! eviction for VOD HLS runners.
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Child;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, oneshot};
use tokio::time::{sleep, timeout};

use crate::process::{StderrRing, enforce_budget};

use super::validate::{InitVideoTrack, inspect_segment_file, is_truncated_premature_segment};
use super::{HlsRuntimeState, VodPlaylist};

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
        playlist: Arc<VodPlaylist>,
        init_video: Option<InitVideoTrack>,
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
            playlist,
            init_video,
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
    playlist: Arc<VodPlaylist>,
    init_video: Option<InitVideoTrack>,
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

        // Check process exit BEFORE publishing newly listed segments so a
        // truncated trailing segment emitted on premature EOF is never exposed
        // in `ready_segments` prior to validation.
        match child.try_wait() {
            Ok(Some(status)) => {
                handle_runner_exit(
                    status,
                    generation,
                    &dir,
                    &playlist,
                    init_video.as_ref(),
                    &mut local_ready,
                    &mut highest_ready,
                    &mut stderr,
                    &state,
                    &notify,
                )
                .await;
                return;
            }
            Ok(None) => {}
            Err(_) => {
                kill_and_reap(&mut child).await;
                finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
                return;
            }
        }

        // Advance ready segments strictly from gen_N.m3u8 (appended only after
        // FFmpeg closes seg_XXXXX.m4s) with ISO-BMFF structural validation.
        let (newly_ready, progressed) = sync_listed_segments(
            &dir,
            generation,
            &playlist,
            init_video.as_ref(),
            &mut local_ready,
            &mut highest_ready,
        )
        .await;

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

        let ahead_limit =
            highest_ready.is_some_and(|h| h >= last_req.saturating_add(READ_AHEAD_CAP));
        if ahead_limit || idle_elapsed >= RUNNER_IDLE_TIMEOUT {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, generation, &state, &notify, None).await;
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_runner_exit(
    status: std::process::ExitStatus,
    generation: u64,
    dir: &Path,
    playlist: &VodPlaylist,
    init_video: Option<&InitVideoTrack>,
    local_ready: &mut HashSet<usize>,
    highest_ready: &mut Option<usize>,
    stderr: &mut StderrRing,
    state: &Arc<Mutex<HlsRuntimeState>>,
    notify: &Arc<Notify>,
) {
    let last_playlist_idx = playlist.segment_count().saturating_sub(1);
    if !status.success() {
        // Do NOT trust any newly appearing final segment from gen_N.m3u8 on
        // non-zero exit; also reject the highest previously listed segment if
        // it is truncated.
        if let Some(h) = *highest_ready
            && h < last_playlist_idx
            && reject_if_truncated(dir, h, playlist, init_video).await
        {
            local_ready.remove(&h);
            *highest_ready = local_ready.iter().copied().max();
            let mut guard = state.lock().await;
            guard.ready_segments.remove(&h);
            if let Some(runner) = guard.runner.as_mut()
                && runner.generation == generation
            {
                runner.highest_ready_idx = *highest_ready;
            }
        }
        let detail = stderr.drain_sanitized().await;
        let msg = match detail {
            Some(tail) => format!("hls runner exited ({status}): {tail}"),
            None => format!("hls runner exited ({status})"),
        };
        finish_runner_cleanup(dir, generation, state, notify, Some(msg)).await;
        return;
    }

    // Re-parse gen_N.m3u8 for any newly closed segments (validating ISO-BMFF
    // boxes and deleting empty/24-byte mfra-only files immediately), without
    // publishing to shared state until the premature-EOF check completes.
    let (mut final_new, _) = sync_listed_segments(
        dir,
        generation,
        playlist,
        init_video,
        local_ready,
        highest_ready,
    )
    .await;
    let premature_eof = highest_ready.is_none_or(|h| h < last_playlist_idx);
    let mut rejected_idx: Option<usize> = None;

    if premature_eof
        && let Some(h) = *highest_ready
        && reject_if_truncated(dir, h, playlist, init_video).await
    {
        tracing::warn!(
            generation,
            segment_idx = h,
            playlist_segments = playlist.segment_count(),
            "rejected truncated trailing HLS segment after premature runner EOF"
        );
        rejected_idx = Some(h);
        final_new.retain(|&idx| idx != h);
        local_ready.remove(&h);
        *highest_ready = local_ready.iter().copied().max();
    }

    if !final_new.is_empty() || rejected_idx.is_some() {
        let mut guard = state.lock().await;
        if let Some(bad) = rejected_idx {
            guard.ready_segments.remove(&bad);
        }
        guard.ready_segments.extend(final_new);
        if let Some(runner) = guard.runner.as_mut()
            && runner.generation == generation
        {
            runner.highest_ready_idx = *highest_ready;
        }
    }

    let last_error = premature_eof.then(|| {
        format!(
            "hls runner exited prematurely before final segment ({}/{})",
            highest_ready.map_or(0, |h| h + 1),
            playlist.segment_count()
        )
    });
    finish_runner_cleanup(dir, generation, state, notify, last_error).await;
}

/// Inspect `seg_{idx:05}.m4s` against its expected playlist duration; delete it
/// and return `true` if invalid or severely truncated.
pub(crate) async fn reject_if_truncated(
    dir: &Path,
    idx: usize,
    playlist: &VodPlaylist,
    init_video: Option<&InitVideoTrack>,
) -> bool {
    let path = dir.join(format!("seg_{idx:05}.m4s"));
    let expected = playlist.segment_duration(idx).unwrap_or(0.0);
    let truncated = match inspect_segment_file(&path).await {
        None => true,
        Some(stats) => is_truncated_premature_segment(&stats, expected, init_video),
    };
    if truncated {
        let _ = tokio::fs::remove_file(&path).await;
    }
    truncated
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
    playlist: &VodPlaylist,
    init_video: Option<&InitVideoTrack>,
    local_ready: &mut HashSet<usize>,
    highest_ready: &mut Option<usize>,
) -> (Vec<usize>, bool) {
    let listed = listed_ready_segments_checked(
        dir,
        generation,
        Some(local_ready),
        Some((playlist, init_video)),
    )
    .await;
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
/// `seg_XXXXX.m4s` file exists and passes strict ISO-BMFF fMP4 validation.
/// Listed files that fail validation are deleted from disk and excluded.
pub(crate) async fn listed_ready_segments(dir: &Path, generation: u64) -> Vec<usize> {
    listed_ready_segments_checked(dir, generation, None, None).await
}

async fn listed_ready_segments_checked(
    dir: &Path,
    generation: u64,
    already_validated: Option<&HashSet<usize>>,
    truncation_ctx: Option<(&VodPlaylist, Option<&InitVideoTrack>)>,
) -> Vec<usize> {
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
        let Some(idx) = parse_segment_index(name) else {
            continue;
        };
        if already_validated.is_some_and(|set| set.contains(&idx)) {
            continue;
        }
        let path = dir.join(format!("seg_{idx:05}.m4s"));
        let valid = match inspect_segment_file(&path).await {
            None => false,
            Some(stats) => match truncation_ctx {
                Some((playlist, init_video))
                    if idx < playlist.segment_count().saturating_sub(1) =>
                {
                    let expected = playlist.segment_duration(idx).unwrap_or(0.0);
                    !is_truncated_premature_segment(&stats, expected, init_video)
                }
                _ => true,
            },
        };
        if valid {
            ready.push(idx);
        } else if tokio::fs::remove_file(&path).await.is_ok() {
            tracing::warn!(
                generation,
                segment_idx = idx,
                "removed invalid or truncated HLS segment failed ISO-BMFF validation"
            );
        }
    }
    ready
}

pub(crate) async fn segment_file_valid_fmp4(dir: &Path, idx: usize) -> bool {
    let path = dir.join(format!("seg_{idx:05}.m4s"));
    inspect_segment_file(&path).await.is_some()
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
    use crate::hls::validate::{
        build_test_fmp4_segment, build_test_init_mp4, parse_init_video_track,
    };

    #[tokio::test]
    async fn atomic_readiness_requires_valid_fmp4_playlist_entry_and_deletes_invalid_segments() {
        let dir = tempfile::tempdir().unwrap();
        let valid0 = build_test_fmp4_segment(1, 96, 1000, &[0x11; 64]);
        let valid1 = build_test_fmp4_segment(1, 96, 1000, &[0x22; 64]);
        // Exact 24-byte mfra/mfro-only empty trailer.
        let mut mfra_only = Vec::new();
        mfra_only.extend_from_slice(&24u32.to_be_bytes());
        mfra_only.extend_from_slice(b"mfra");
        mfra_only.extend_from_slice(&16u32.to_be_bytes());
        mfra_only.extend_from_slice(b"mfro");
        mfra_only.extend_from_slice(&[0, 0, 0, 0]);
        mfra_only.extend_from_slice(&24u32.to_be_bytes());
        assert_eq!(mfra_only.len(), 24);

        // In-flight seg_00001.m4s written BEFORE gen_0.m3u8 lists it must NOT be ready.
        tokio::fs::write(dir.path().join("seg_00000.m4s"), &valid0)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_00001.m4s"), b"partial_in_flight")
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_00002.m4s"), &mfra_only)
            .await
            .unwrap();
        tokio::fs::write(
            dir.path().join("gen_0.m3u8"),
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_00000.m4s\n#EXTINF:4.0,\nseg_00002.m4s\n",
        )
        .await
        .unwrap();

        let listed = listed_ready_segments(dir.path(), 0).await;
        assert_eq!(listed, vec![0]);
        // Invalid 24-byte mfra-only seg_00002.m4s must be deleted immediately.
        assert!(!dir.path().join("seg_00002.m4s").exists());

        // Stopping early deletes unlisted partial seg_00001.m4s while keeping ready seg_00000.m4s.
        let ready: HashSet<usize> = listed.into_iter().collect();
        cleanup_unready_segments(dir.path(), &ready).await;
        assert!(dir.path().join("seg_00000.m4s").exists());
        assert!(!dir.path().join("seg_00001.m4s").exists());

        // Once FFmpeg closes valid seg_00001.m4s and appends it to gen_0.m3u8, it becomes ready.
        tokio::fs::write(dir.path().join("seg_00001.m4s"), &valid1)
            .await
            .unwrap();
        tokio::fs::write(
            dir.path().join("gen_0.m3u8"),
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_00000.m4s\n#EXTINF:4.0,\nseg_00001.m4s\n",
        )
        .await
        .unwrap();
        assert_eq!(listed_ready_segments(dir.path(), 0).await, vec![0, 1]);
    }

    #[tokio::test]
    async fn premature_truncation_guard_deletes_short_trailing_segment_only() {
        let dir = tempfile::tempdir().unwrap();
        let playlist = VodPlaylist::uniform(20.0, 4.0);
        let init = parse_init_video_track(&build_test_init_mp4(1, 24000, 1000)).unwrap();

        let full_seg = build_test_fmp4_segment(1, 96, 1000, &[0xaa; 64]);
        let truncated_seg = build_test_fmp4_segment(1, 1, 1000, &[0xbb; 32]);
        tokio::fs::write(dir.path().join("seg_00000.m4s"), &full_seg)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_00001.m4s"), &truncated_seg)
            .await
            .unwrap();

        assert!(!reject_if_truncated(dir.path(), 0, &playlist, Some(&init)).await);
        assert!(dir.path().join("seg_00000.m4s").exists());

        assert!(reject_if_truncated(dir.path(), 1, &playlist, Some(&init)).await);
        assert!(!dir.path().join("seg_00001.m4s").exists());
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
