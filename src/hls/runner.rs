//! Background supervisor, read-ahead cap, atomic readiness tracking, strict
//! ISO-BMFF validation, premature-EOF truncation guard, and sliding disk
//! eviction for VOD HLS runners (`Muxed`, `Video`, and per-track `Audio(k)`).
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::process::Child;
use tokio::sync::{Mutex, Notify, OwnedSemaphorePermit, oneshot};
use tokio::time::{sleep, timeout};

use crate::process::{StderrRing, enforce_budget};

use super::validate::{
    InitTrack, inspect_segment_file, is_truncated_premature_segment, read_valid_init_audio_file,
};
use super::{HlsStreamKind, TrackRuntimeState, VodPlaylist};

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
        kind: HlsStreamKind,
        generation: u64,
        start_idx: usize,
        initial_ready: HashSet<usize>,
        playlist: Arc<VodPlaylist>,
        init_track: Option<InitTrack>,
        child: Child,
        stderr: StderrRing,
        permit: Arc<OwnedSemaphorePermit>,
        dir: PathBuf,
        max_output_bytes: u64,
        state: Arc<Mutex<TrackRuntimeState>>,
        notify: Arc<Notify>,
    ) -> Self {
        let highest = initial_ready.iter().copied().max();
        let (stop_tx, stop_rx) = oneshot::channel();
        let task = tokio::spawn(supervise_runner(
            kind,
            generation,
            initial_ready,
            highest,
            playlist,
            init_track,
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
    kind: HlsStreamKind,
    generation: u64,
    mut local_ready: HashSet<usize>,
    mut highest_ready: Option<usize>,
    playlist: Arc<VodPlaylist>,
    mut init_track: Option<InitTrack>,
    mut child: Child,
    mut stderr: StderrRing,
    permit: Arc<OwnedSemaphorePermit>,
    dir: PathBuf,
    max_output_bytes: u64,
    state: Arc<Mutex<TrackRuntimeState>>,
    notify: Arc<Notify>,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let _permit = permit;
    loop {
        tokio::select! {
            _ = &mut stop_rx => {
                kill_and_reap(&mut child).await;
                finish_runner_cleanup(&dir, kind, generation, &state, &notify, None).await;
                return;
            }
            _ = sleep(Duration::from_millis(50)) => {}
        }

        if let HlsStreamKind::Audio(track_idx) = kind
            && init_track.is_none()
            && let Some(published) =
                try_publish_audio_init(&dir, track_idx, generation, &state, &notify).await
        {
            init_track = Some(published);
        }

        // Check process exit BEFORE publishing newly listed segments so a
        // truncated trailing segment emitted on premature EOF is never exposed
        // in `ready_segments` prior to validation.
        match child.try_wait() {
            Ok(Some(status)) => {
                handle_runner_exit(
                    status,
                    kind,
                    generation,
                    &dir,
                    &playlist,
                    &mut init_track,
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
                finish_runner_cleanup(&dir, kind, generation, &state, &notify, None).await;
                return;
            }
        }

        // Advance ready segments strictly from the generation playlist
        // (appended only after FFmpeg closes the segment) with ISO-BMFF
        // structural validation.
        let (newly_ready, progressed) = sync_listed_segments(
            &dir,
            kind,
            generation,
            &playlist,
            init_track.as_ref(),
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
            let _ = tokio::fs::remove_file(dir.join(kind.segment_filename(idx))).await;
        }
        if progressed {
            notify.notify_waiters();
        }

        if closed {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, kind, generation, &state, &notify, None).await;
            return;
        }

        if let Err(err) = enforce_budget(&dir, max_output_bytes).await {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, kind, generation, &state, &notify, err.message).await;
            return;
        }

        let ahead_limit =
            highest_ready.is_some_and(|h| h >= last_req.saturating_add(READ_AHEAD_CAP));
        if ahead_limit || idle_elapsed >= RUNNER_IDLE_TIMEOUT {
            kill_and_reap(&mut child).await;
            finish_runner_cleanup(&dir, kind, generation, &state, &notify, None).await;
            return;
        }
    }
}

/// Atomically publish canonical `init_a{track_idx}.mp4` from the validated
/// generation-scoped `init_a{track_idx}_gen_{generation}.mp4` once per track.
async fn try_publish_audio_init(
    dir: &Path,
    track_idx: usize,
    generation: u64,
    state: &Arc<Mutex<TrackRuntimeState>>,
    notify: &Arc<Notify>,
) -> Option<InitTrack> {
    if let Some(existing) = state.lock().await.init_track {
        return Some(existing);
    }
    let kind = HlsStreamKind::Audio(track_idx);
    let gen_init = dir.join(kind.gen_init_filename(generation));
    let (track, bytes) = read_valid_init_audio_file(&gen_init).await?;

    let tmp_path = dir.join(format!("init_a{track_idx}_pub_{generation}.mp4.tmp"));
    let final_path = dir.join(kind.init_filename());
    if tokio::fs::write(&tmp_path, &bytes).await.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return None;
    }
    if tokio::fs::rename(&tmp_path, &final_path).await.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return None;
    }

    let stored = {
        let mut guard = state.lock().await;
        *guard.init_track.get_or_insert(track)
    };
    notify.notify_waiters();
    Some(stored)
}

#[allow(clippy::too_many_arguments)]
async fn handle_runner_exit(
    status: std::process::ExitStatus,
    kind: HlsStreamKind,
    generation: u64,
    dir: &Path,
    playlist: &VodPlaylist,
    init_track: &mut Option<InitTrack>,
    local_ready: &mut HashSet<usize>,
    highest_ready: &mut Option<usize>,
    stderr: &mut StderrRing,
    state: &Arc<Mutex<TrackRuntimeState>>,
    notify: &Arc<Notify>,
) {
    if let HlsStreamKind::Audio(track_idx) = kind
        && init_track.is_none()
        && let Some(published) =
            try_publish_audio_init(dir, track_idx, generation, state, notify).await
    {
        *init_track = Some(published);
    }

    let last_playlist_idx = playlist.segment_count().saturating_sub(1);
    if !status.success() {
        // Do NOT trust any newly appearing final segment from the generation
        // playlist on non-zero exit; also reject the highest previously listed
        // segment if it is truncated.
        if let Some(h) = *highest_ready
            && h < last_playlist_idx
            && reject_if_truncated(dir, kind, h, playlist, init_track.as_ref()).await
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
        finish_runner_cleanup(dir, kind, generation, state, notify, Some(msg)).await;
        return;
    }

    // Re-parse generation playlist for any newly closed segments (validating
    // ISO-BMFF boxes and deleting empty/24-byte mfra-only files immediately),
    // without publishing to shared state until the premature-EOF check completes.
    let (mut final_new, _) = sync_listed_segments(
        dir,
        kind,
        generation,
        playlist,
        init_track.as_ref(),
        local_ready,
        highest_ready,
    )
    .await;
    let premature_eof = highest_ready.is_none_or(|h| h < last_playlist_idx);
    let mut rejected_idx: Option<usize> = None;

    if premature_eof
        && let Some(h) = *highest_ready
        && reject_if_truncated(dir, kind, h, playlist, init_track.as_ref()).await
    {
        tracing::warn!(
            ?kind,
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
    finish_runner_cleanup(dir, kind, generation, state, notify, last_error).await;
}

/// Inspect a finalized segment against its expected playlist duration; delete
/// it and return `true` if invalid or severely truncated.
pub(crate) async fn reject_if_truncated(
    dir: &Path,
    kind: HlsStreamKind,
    idx: usize,
    playlist: &VodPlaylist,
    init_track: Option<&InitTrack>,
) -> bool {
    let path = dir.join(kind.segment_filename(idx));
    let expected = playlist.segment_duration(idx).unwrap_or(0.0);
    let truncated = match inspect_segment_file(&path).await {
        None => true,
        Some(stats) => is_truncated_premature_segment(&stats, expected, init_track),
    };
    if truncated {
        let _ = tokio::fs::remove_file(&path).await;
    }
    truncated
}

async fn finish_runner_cleanup(
    dir: &Path,
    kind: HlsStreamKind,
    generation: u64,
    state: &Arc<Mutex<TrackRuntimeState>>,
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
    cleanup_generation_artifacts(dir, kind, generation).await;
    cleanup_unready_segments(dir, kind, &ready_snapshot).await;
    notify.notify_waiters();
}

async fn sync_listed_segments(
    dir: &Path,
    kind: HlsStreamKind,
    generation: u64,
    playlist: &VodPlaylist,
    init_track: Option<&InitTrack>,
    local_ready: &mut HashSet<usize>,
    highest_ready: &mut Option<usize>,
) -> (Vec<usize>, bool) {
    let listed = listed_ready_segments_checked(
        dir,
        kind,
        generation,
        Some(local_ready),
        Some((playlist, init_track)),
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

/// Return every segment index listed in `kind.gen_playlist_filename(generation)`
/// whose segment file exists and passes strict ISO-BMFF fMP4 validation.
/// Listed files that fail validation are deleted from disk and excluded.
pub(crate) async fn listed_ready_segments(
    dir: &Path,
    kind: HlsStreamKind,
    generation: u64,
) -> Vec<usize> {
    listed_ready_segments_checked(dir, kind, generation, None, None).await
}

async fn listed_ready_segments_checked(
    dir: &Path,
    kind: HlsStreamKind,
    generation: u64,
    already_validated: Option<&HashSet<usize>>,
    truncation_ctx: Option<(&VodPlaylist, Option<&InitTrack>)>,
) -> Vec<usize> {
    let playlist_path = dir.join(kind.gen_playlist_filename(generation));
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
        let Some(idx) = kind.parse_segment_index(name) else {
            continue;
        };
        if already_validated.is_some_and(|set| set.contains(&idx)) {
            continue;
        }
        let path = dir.join(kind.segment_filename(idx));
        let valid = match inspect_segment_file(&path).await {
            None => false,
            Some(stats) => match truncation_ctx {
                Some((playlist, init_track))
                    if idx < playlist.segment_count().saturating_sub(1) =>
                {
                    let expected = playlist.segment_duration(idx).unwrap_or(0.0);
                    !is_truncated_premature_segment(&stats, expected, init_track)
                }
                _ => true,
            },
        };
        if valid {
            ready.push(idx);
        } else if tokio::fs::remove_file(&path).await.is_ok() {
            tracing::warn!(
                ?kind,
                generation,
                segment_idx = idx,
                "removed invalid or truncated HLS segment failed ISO-BMFF validation"
            );
        }
    }
    ready
}

pub(crate) async fn segment_file_valid_fmp4(dir: &Path, kind: HlsStreamKind, idx: usize) -> bool {
    let path = dir.join(kind.segment_filename(idx));
    inspect_segment_file(&path).await.is_some()
}

pub(crate) async fn kill_and_reap(child: &mut Child) {
    if let Ok(None) = child.try_wait() {
        let _ = child.kill().await;
    }
    let _ = timeout(Duration::from_secs(2), child.wait()).await;
}

pub(crate) async fn cleanup_generation_artifacts(dir: &Path, kind: HlsStreamKind, generation: u64) {
    let playlist_name = kind.gen_playlist_filename(generation);
    let _ = tokio::fs::remove_file(dir.join(&playlist_name)).await;
    let _ = tokio::fs::remove_file(dir.join(format!("{playlist_name}.tmp"))).await;
    if matches!(kind, HlsStreamKind::Audio(_)) || generation > 0 {
        let init_name = kind.gen_init_filename(generation);
        let _ = tokio::fs::remove_file(dir.join(&init_name)).await;
        let _ = tokio::fs::remove_file(dir.join(format!("{init_name}.tmp"))).await;
    }
}

/// Remove any in-flight or orphaned segment file matching `kind` on disk that
/// is not in `ready` so partially written segments can never be served later.
/// Strictly isolated to `kind` so video/audio/other-track segments are never
/// deleted by another runner's cleanup.
pub(crate) async fn cleanup_unready_segments(
    dir: &Path,
    kind: HlsStreamKind,
    ready: &HashSet<usize>,
) {
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        if let Some(name_str) = name.to_str()
            && let Some(idx) = kind.parse_segment_index(name_str)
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
        build_test_audio_init_mp4, build_test_fmp4_segment, build_test_init_mp4,
        parse_init_audio_track, parse_init_video_track,
    };

    #[tokio::test]
    async fn atomic_readiness_requires_valid_fmp4_playlist_entry_and_deletes_invalid_segments() {
        let dir = tempfile::tempdir().unwrap();
        let valid0 = build_test_fmp4_segment(1, 96, 1000, &[0x11; 64]);
        let valid1 = build_test_fmp4_segment(1, 96, 1000, &[0x22; 64]);
        let mut mfra_only = Vec::new();
        mfra_only.extend_from_slice(&24u32.to_be_bytes());
        mfra_only.extend_from_slice(b"mfra");
        mfra_only.extend_from_slice(&16u32.to_be_bytes());
        mfra_only.extend_from_slice(b"mfro");
        mfra_only.extend_from_slice(&[0, 0, 0, 0]);
        mfra_only.extend_from_slice(&24u32.to_be_bytes());
        assert_eq!(mfra_only.len(), 24);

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

        let listed = listed_ready_segments(dir.path(), HlsStreamKind::Muxed, 0).await;
        assert_eq!(listed, vec![0]);
        assert!(!dir.path().join("seg_00002.m4s").exists());

        let ready: HashSet<usize> = listed.into_iter().collect();
        cleanup_unready_segments(dir.path(), HlsStreamKind::Muxed, &ready).await;
        assert!(dir.path().join("seg_00000.m4s").exists());
        assert!(!dir.path().join("seg_00001.m4s").exists());

        tokio::fs::write(dir.path().join("seg_00001.m4s"), &valid1)
            .await
            .unwrap();
        tokio::fs::write(
            dir.path().join("gen_0.m3u8"),
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXTINF:4.0,\nseg_00000.m4s\n#EXTINF:4.0,\nseg_00001.m4s\n",
        )
        .await
        .unwrap();
        assert_eq!(
            listed_ready_segments(dir.path(), HlsStreamKind::Muxed, 0).await,
            vec![0, 1]
        );
    }

    #[tokio::test]
    async fn cleanup_unready_segments_is_strictly_isolated_per_stream_kind() {
        let dir = tempfile::tempdir().unwrap();
        let valid = build_test_fmp4_segment(1, 96, 1000, &[0x11; 64]);
        tokio::fs::write(dir.path().join("seg_v_00000.m4s"), &valid)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_a0_00000.m4s"), &valid)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_a1_00000.m4s"), &valid)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_a1_00001.m4s"), b"partial")
            .await
            .unwrap();

        // Cleaning Audio(1) with ready={0} must remove ONLY seg_a1_00001.m4s
        // and NEVER touch seg_v_00000.m4s or seg_a0_00000.m4s.
        let ready: HashSet<usize> = [0].into_iter().collect();
        cleanup_unready_segments(dir.path(), HlsStreamKind::Audio(1), &ready).await;
        assert!(dir.path().join("seg_v_00000.m4s").exists());
        assert!(dir.path().join("seg_a0_00000.m4s").exists());
        assert!(dir.path().join("seg_a1_00000.m4s").exists());
        assert!(!dir.path().join("seg_a1_00001.m4s").exists());

        // Cleaning Video with empty ready must remove ONLY seg_v_00000.m4s.
        cleanup_unready_segments(dir.path(), HlsStreamKind::Video, &HashSet::new()).await;
        assert!(!dir.path().join("seg_v_00000.m4s").exists());
        assert!(dir.path().join("seg_a0_00000.m4s").exists());
        assert!(dir.path().join("seg_a1_00000.m4s").exists());
    }

    #[tokio::test]
    async fn premature_truncation_guard_deletes_short_trailing_segment_for_video_and_audio() {
        let dir = tempfile::tempdir().unwrap();
        let playlist = VodPlaylist::uniform(20.0, 4.0);
        let init_v = parse_init_video_track(&build_test_init_mp4(1, 24000, 1000)).unwrap();

        let full_seg = build_test_fmp4_segment(1, 96, 1000, &[0xaa; 64]);
        let truncated_seg = build_test_fmp4_segment(1, 1, 1000, &[0xbb; 32]);
        tokio::fs::write(dir.path().join("seg_00000.m4s"), &full_seg)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_00001.m4s"), &truncated_seg)
            .await
            .unwrap();

        assert!(
            !reject_if_truncated(
                dir.path(),
                HlsStreamKind::Muxed,
                0,
                &playlist,
                Some(&init_v)
            )
            .await
        );
        assert!(dir.path().join("seg_00000.m4s").exists());

        assert!(
            reject_if_truncated(
                dir.path(),
                HlsStreamKind::Muxed,
                1,
                &playlist,
                Some(&init_v)
            )
            .await
        );
        assert!(!dir.path().join("seg_00001.m4s").exists());

        // Audio stream truncation guard works identically using soun init metadata.
        let init_a = parse_init_audio_track(&build_test_audio_init_mp4(1, 48000, 1024)).unwrap();
        let full_audio = build_test_fmp4_segment(1, 187, 1024, &[0xcc; 64]);
        let short_audio = build_test_fmp4_segment(1, 10, 1024, &[0xdd; 32]);
        tokio::fs::write(dir.path().join("seg_a0_00000.m4s"), &full_audio)
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("seg_a0_00001.m4s"), &short_audio)
            .await
            .unwrap();

        assert!(
            !reject_if_truncated(
                dir.path(),
                HlsStreamKind::Audio(0),
                0,
                &playlist,
                Some(&init_a)
            )
            .await
        );
        assert!(
            reject_if_truncated(
                dir.path(),
                HlsStreamKind::Audio(0),
                1,
                &playlist,
                Some(&init_a)
            )
            .await
        );
        assert!(dir.path().join("seg_a0_00000.m4s").exists());
        assert!(!dir.path().join("seg_a0_00001.m4s").exists());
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
        for protected in 18..=26 {
            assert!(ready.contains(&protected), "missing {protected}");
        }
    }
}
