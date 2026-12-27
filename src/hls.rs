//! On-demand dynamic VOD HLS session controller with random-access seeking and
//! RFC 8216 multi-audio lazy per-track audio runners.
pub(crate) mod keyframes;
pub(crate) mod playlist;
pub(crate) mod runner;
pub(crate) mod validate;

use std::collections::HashSet;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::{
    Arc, OnceLock, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::{DeliveryMode, HardwareAccelKind};
use suyori_plugin_sdk::axum::body::Bytes;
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

pub(crate) use playlist::{
    HLS_TARGET_SEGMENT_SECS, HlsAudioTrackSpec, HlsStreamKind, VodPlaylist, estimate_hls_bandwidth,
    plan_hls_audio_tracks, render_master_playlist,
};
use runner::{
    ActiveRunner, cleanup_generation_artifacts, cleanup_unready_segments, kill_and_reap,
    listed_ready_segments, reject_if_truncated, segment_file_valid_fmp4,
};
use validate::{InitTrack, parse_init_audio_track_file, parse_init_video_track_file};

const WAIT_WINDOW_SEGMENTS: usize = 3;
const PERMIT_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// Outcome of an on-demand HLS segment or audio init lookup.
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

/// Per-stream mutable runtime state shared between `HlsSession` and `ActiveRunner`.
pub(crate) struct TrackRuntimeState {
    pub generation: u64,
    pub runner: Option<ActiveRunner>,
    pub ready_segments: HashSet<usize>,
    pub last_requested_idx: usize,
    pub last_segment_request: Instant,
    pub closed: bool,
    pub last_error: Option<String>,
    pub init_track: Option<InitTrack>,
}

/// Shared per-session compute-slot lease so a session's video runner and active
/// audio runner share ONE `OwnedSemaphorePermit` and release it automatically
/// once all runners in the session go idle or finish.
struct SessionPermitLease {
    slots: Arc<Semaphore>,
    active: Mutex<Option<Weak<OwnedSemaphorePermit>>>,
}

enum PermitOutcome {
    Acquired(Arc<OwnedSemaphorePermit>),
    TimedOut,
    Closed,
}

impl SessionPermitLease {
    fn new(slots: Arc<Semaphore>, initial: &Arc<OwnedSemaphorePermit>) -> Self {
        Self {
            slots,
            active: Mutex::new(Some(Arc::downgrade(initial))),
        }
    }

    async fn acquire_or_share(&self) -> PermitOutcome {
        if self.slots.is_closed() {
            return PermitOutcome::Closed;
        }
        let mut guard = self.active.lock().await;
        if self.slots.is_closed() {
            return PermitOutcome::Closed;
        }
        if let Some(existing) = guard.as_ref().and_then(Weak::upgrade) {
            return PermitOutcome::Acquired(existing);
        }
        match timeout(PERMIT_WAIT_TIMEOUT, self.slots.clone().acquire_owned()).await {
            Ok(Ok(permit)) => {
                let shared = Arc::new(permit);
                *guard = Some(Arc::downgrade(&shared));
                PermitOutcome::Acquired(shared)
            }
            Ok(Err(_)) => PermitOutcome::Closed,
            Err(_) => PermitOutcome::TimedOut,
        }
    }
}

struct TrackSlot {
    kind: HlsStreamKind,
    state: Arc<Mutex<TrackRuntimeState>>,
    notify: Arc<Notify>,
    seek_lock: Mutex<()>,
}

struct AudioTrackSlot {
    spec: HlsAudioTrackSpec,
    state: Arc<Mutex<TrackRuntimeState>>,
    notify: Arc<Notify>,
}

struct MultiAudioController {
    video_m3u8: String,
    audio_m3u8s: Vec<String>,
    default_width: u32,
    default_height: u32,
    bandwidth: u64,
    master_m3u8: OnceLock<String>,
    slots: Vec<AudioTrackSlot>,
    seek_lock: Mutex<()>,
}

impl MultiAudioController {
    fn set_master_resolution(&self, width: u32, height: u32) {
        let specs: Vec<HlsAudioTrackSpec> = self.slots.iter().map(|s| s.spec.clone()).collect();
        let _ = self.master_m3u8.set(render_master_playlist(
            &specs,
            width,
            height,
            self.bandwidth,
        ));
    }

    fn master_m3u8(&self) -> &str {
        self.master_m3u8.get_or_init(|| {
            let specs: Vec<HlsAudioTrackSpec> = self.slots.iter().map(|s| s.spec.clone()).collect();
            render_master_playlist(
                &specs,
                self.default_width,
                self.default_height,
                self.bandwidth,
            )
        })
    }
}

/// Shared on-demand VOD HLS session controller owned by `Session`.
pub(crate) struct HlsSession {
    playlist: Arc<VodPlaylist>,
    dir: PathBuf,
    ffmpeg_bin: String,
    max_output_bytes: u64,
    relay: Arc<Relay>,
    permit_lease: SessionPermitLease,
    params: HlsLaunchParams,
    primary: TrackSlot,
    audio: Option<MultiAudioController>,
    session_closed: AtomicBool,
}

impl HlsSession {
    /// Spawn generation 0 at `warm_idx`, wait for canonical `init.mp4` (or
    /// `init_v.mp4` in multi-audio mode), fonts, and atomic completion of the
    /// warm segment, then return the live controller.
    ///
    /// In multi-audio mode (`audio_tracks.len() >= 2`), ONLY the demuxed video
    /// runner is spawned at startup; audio tracks start lazily on demand.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn start_initial(
        playlist: VodPlaylist,
        audio_tracks: Vec<HlsAudioTrackSpec>,
        video_width: u32,
        video_height: u32,
        bandwidth: u64,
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
        let multi_audio = audio_tracks.len() >= 2;
        let primary_kind = if multi_audio {
            HlsStreamKind::Video
        } else {
            HlsStreamKind::Muxed
        };
        let init_name = primary_kind.gen_init_filename(0);
        let playlist_name = primary_kind.gen_playlist_filename(0);
        let args = build_runner_args(
            &playlist,
            &params,
            primary_kind,
            0,
            relay.port,
            warm_idx,
            &init_name,
            &playlist_name,
            &dir,
            Some(extraction),
        );
        let mut child = spawn_hls_ffmpeg(&ffmpeg_bin, &args)?;
        let mut stderr = StderrRing::spawn(child.stderr.take());
        let init_path = dir.join(&init_name);
        let warm_seg_path = dir.join(primary_kind.segment_filename(warm_idx));

        let mut still_running = true;
        loop {
            match child.try_wait() {
                Ok(Some(exit)) if !exit.success() => {
                    let detail = stderr.drain_sanitized().await;
                    cleanup_generation_artifacts(&dir, primary_kind, 0).await;
                    cleanup_unready_segments(&dir, primary_kind, &HashSet::new()).await;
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
                cleanup_generation_artifacts(&dir, primary_kind, 0).await;
                cleanup_unready_segments(&dir, primary_kind, &HashSet::new()).await;
                return Err(err);
            }
            let init_ok = tokio::fs::metadata(&init_path)
                .await
                .is_ok_and(|m| m.is_file() && m.len() > 0);
            if init_ok
                && extraction.fonts_ready(&dir).await
                && listed_ready_segments(&dir, primary_kind, 0)
                    .await
                    .contains(&warm_idx)
            {
                break;
            }
            sleep(Duration::from_millis(40)).await;
        }

        let mut initial_ready: HashSet<usize> = listed_ready_segments(&dir, primary_kind, 0)
            .await
            .into_iter()
            .collect();
        if !still_running && segment_file_valid_fmp4(&dir, primary_kind, warm_idx).await {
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
            && reject_if_truncated(&dir, primary_kind, highest, &playlist, init_video.as_ref())
                .await
        {
            initial_ready.remove(&highest);
        }
        if !init_ok || !initial_ready.contains(&warm_idx) {
            if still_running {
                kill_and_reap(&mut child).await;
            }
            cleanup_generation_artifacts(&dir, primary_kind, 0).await;
            cleanup_unready_segments(&dir, primary_kind, &HashSet::new()).await;
            return Err(ConnectError::data_loss(
                "ffmpeg startup failed: no output produced",
            ));
        }

        let playlist = Arc::new(playlist);
        let shared_permit = Arc::new(permit);
        let permit_lease = SessionPermitLease::new(compute_slots, &shared_permit);
        let primary_notify = Arc::new(Notify::new());
        let primary_state = Arc::new(Mutex::new(TrackRuntimeState {
            generation: 0,
            runner: None,
            ready_segments: initial_ready.clone(),
            last_requested_idx: warm_idx,
            last_segment_request: Instant::now(),
            closed: false,
            last_error: None,
            init_track: init_video,
        }));
        if still_running {
            let runner = ActiveRunner::spawn(
                primary_kind,
                0,
                warm_idx,
                initial_ready,
                Arc::clone(&playlist),
                init_video,
                child,
                stderr,
                shared_permit,
                dir.clone(),
                max_output_bytes,
                Arc::clone(&primary_state),
                Arc::clone(&primary_notify),
            );
            primary_state.lock().await.runner = Some(runner);
        } else {
            // Short clip finished during startup: clean up gen_0 list and release permit.
            cleanup_generation_artifacts(&dir, primary_kind, 0).await;
            cleanup_unready_segments(&dir, primary_kind, &initial_ready).await;
            drop(shared_permit);
        }

        let audio = multi_audio.then(|| {
            let video_m3u8 = playlist.render_media_playlist(HlsStreamKind::Video);
            let mut audio_m3u8s = Vec::with_capacity(audio_tracks.len());
            let mut slots = Vec::with_capacity(audio_tracks.len());
            for spec in audio_tracks {
                audio_m3u8s
                    .push(playlist.render_media_playlist(HlsStreamKind::Audio(spec.ordinal)));
                slots.push(AudioTrackSlot {
                    spec,
                    state: Arc::new(Mutex::new(TrackRuntimeState {
                        generation: 0,
                        runner: None,
                        ready_segments: HashSet::new(),
                        last_requested_idx: warm_idx,
                        last_segment_request: Instant::now(),
                        closed: false,
                        last_error: None,
                        init_track: None,
                    })),
                    notify: Arc::new(Notify::new()),
                });
            }
            MultiAudioController {
                video_m3u8,
                audio_m3u8s,
                default_width: video_width,
                default_height: video_height,
                bandwidth,
                master_m3u8: OnceLock::new(),
                slots,
                seek_lock: Mutex::new(()),
            }
        });

        let session = Arc::new(Self {
            playlist,
            dir,
            ffmpeg_bin,
            max_output_bytes,
            relay,
            permit_lease,
            params,
            primary: TrackSlot {
                kind: primary_kind,
                state: primary_state,
                notify: primary_notify,
                seek_lock: Mutex::new(()),
            },
            audio,
            session_closed: AtomicBool::new(false),
        });
        Ok((session, warm_seg_path))
    }

    /// Record verified output video dimensions for the multi-audio master
    /// playlist's `RESOLUTION` attribute before publishing the session.
    pub(crate) fn set_master_resolution(&self, width: u32, height: u32) {
        if let Some(audio) = &self.audio {
            audio.set_master_resolution(width, height);
        }
    }

    pub(crate) fn is_multi_audio(&self) -> bool {
        self.audio.is_some()
    }

    pub(crate) fn audio_track_count(&self) -> usize {
        self.audio.as_ref().map_or(0, |a| a.slots.len())
    }

    /// Look up an HLS playlist by filename (`index.m3u8`, plus `video.m3u8` and
    /// `audio_{k}.m3u8` in multi-audio mode). Returns the playlist bytes and,
    /// for `audio_{k}.m3u8`, the audio track ordinal to lazily prewarm.
    pub(crate) fn playlist_for_name(&self, name: &str) -> Option<(Bytes, Option<usize>)> {
        let Some(audio) = &self.audio else {
            return (name == "index.m3u8").then(|| {
                (
                    Bytes::copy_from_slice(self.playlist.m3u8().as_bytes()),
                    None,
                )
            });
        };
        if name == "index.m3u8" {
            return Some((Bytes::copy_from_slice(audio.master_m3u8().as_bytes()), None));
        }
        if name == "video.m3u8" {
            return Some((Bytes::copy_from_slice(audio.video_m3u8.as_bytes()), None));
        }
        let track_idx = HlsStreamKind::parse_audio_playlist_name(name)?;
        let m3u8 = audio.audio_m3u8s.get(track_idx)?;
        Some((Bytes::copy_from_slice(m3u8.as_bytes()), Some(track_idx)))
    }

    pub(crate) fn relay(&self) -> &Arc<Relay> {
        &self.relay
    }

    pub(crate) fn has_segment(&self, idx: usize) -> bool {
        idx < self.playlist.segment_count()
    }

    pub(crate) fn accepts_stream_kind(&self, kind: HlsStreamKind) -> bool {
        match (&self.audio, kind) {
            (None, HlsStreamKind::Muxed) => true,
            (Some(_), HlsStreamKind::Video) => true,
            (Some(audio), HlsStreamKind::Audio(k)) => k < audio.slots.len(),
            _ => false,
        }
    }

    async fn video_anchor_idx(&self) -> usize {
        self.primary.state.lock().await.last_requested_idx
    }

    /// Non-blocking trigger invoked when `GET audio_{k}.m3u8` is fetched so
    /// track `k` begins producing `init_a{k}.mp4` and segments around the
    /// current video playback anchor immediately in the background.
    pub(crate) fn prewarm_audio_track(self: &Arc<Self>, track_idx: usize) {
        if self.session_closed.load(Ordering::Acquire) || track_idx >= self.audio_track_count() {
            return;
        }
        let this = Arc::clone(self);
        tokio::spawn(async move {
            this.run_audio_prewarm(track_idx).await;
        });
    }

    async fn run_audio_prewarm(&self, track_idx: usize) {
        if self.session_closed.load(Ordering::Acquire) {
            return;
        }
        let Some(audio) = &self.audio else {
            return;
        };
        let Some(slot) = audio.slots.get(track_idx) else {
            return;
        };
        let anchor = self.video_anchor_idx().await;
        let _seek_guard = audio.seek_lock.lock().await;
        if self.session_closed.load(Ordering::Acquire) {
            return;
        }
        {
            let guard = slot.state.lock().await;
            if guard.closed
                || guard.runner.is_some()
                || (guard.init_track.is_some() && guard.ready_segments.contains(&anchor))
            {
                return;
            }
        }
        let _ = self
            .spawn_audio_runner_locked(audio, track_idx, anchor)
            .await;
    }

    /// Ensure canonical `init_a{track_idx}.mp4` is validated and published on
    /// disk, lazily spawning track `track_idx`'s audio runner at the current
    /// video anchor if needed.
    pub(crate) async fn ensure_audio_init(
        &self,
        track_idx: usize,
        expires: Instant,
    ) -> SegmentOutcome {
        if Instant::now() >= expires || self.session_closed.load(Ordering::Acquire) {
            return SegmentOutcome::NotFound;
        }
        let Some(audio) = &self.audio else {
            return SegmentOutcome::NotFound;
        };
        let Some(slot) = audio.slots.get(track_idx) else {
            return SegmentOutcome::NotFound;
        };
        let init_path = self
            .dir
            .join(HlsStreamKind::Audio(track_idx).init_filename());

        match is_audio_init_ready(&slot.state, &init_path).await {
            None => return SegmentOutcome::NotFound,
            Some(true) => return SegmentOutcome::Ready(init_path),
            Some(false) => {}
        }

        {
            let _seek_guard = audio.seek_lock.lock().await;
            match is_audio_init_ready(&slot.state, &init_path).await {
                None => return SegmentOutcome::NotFound,
                Some(true) => return SegmentOutcome::Ready(init_path),
                Some(false) => {}
            }
            let already_running = {
                let guard = slot.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                guard.runner.is_some()
            };
            if !already_running {
                let anchor = self.video_anchor_idx().await;
                if let Some(early) = self
                    .spawn_audio_runner_locked(audio, track_idx, anchor)
                    .await
                {
                    return early;
                }
            }
        }

        let deadline = expires.min(Instant::now() + PROGRESSIVE_WAIT_LIMIT);
        loop {
            let notified = slot.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match is_audio_init_ready(&slot.state, &init_path).await {
                None => return SegmentOutcome::NotFound,
                Some(true) => return SegmentOutcome::Ready(init_path),
                Some(false) => {}
            }
            let now = Instant::now();
            if now >= expires {
                return SegmentOutcome::NotFound;
            }
            {
                let guard = slot.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                if guard.runner.is_none() {
                    let has_init = guard.init_track.is_some();
                    drop(guard);
                    if has_init && file_nonempty(&init_path).await {
                        return SegmentOutcome::Ready(init_path);
                    }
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

    /// Ensure the requested `Muxed`, `Video`, or `Audio(k)` segment at `idx`
    /// is atomically finalized on disk via fast-path cache hit, in-window wait,
    /// or clean seek/restart of FFmpeg at `boundaries[idx]`.
    pub(crate) async fn ensure_segment(
        &self,
        kind: HlsStreamKind,
        idx: usize,
        expires: Instant,
    ) -> SegmentOutcome {
        if !self.accepts_stream_kind(kind)
            || !self.has_segment(idx)
            || Instant::now() >= expires
            || self.session_closed.load(Ordering::Acquire)
        {
            return SegmentOutcome::NotFound;
        }
        match kind {
            HlsStreamKind::Muxed | HlsStreamKind::Video => {
                self.ensure_primary_segment(idx, expires).await
            }
            HlsStreamKind::Audio(track_idx) => {
                self.ensure_audio_segment(track_idx, idx, expires).await
            }
        }
    }

    async fn ensure_primary_segment(&self, idx: usize, expires: Instant) -> SegmentOutcome {
        let kind = self.primary.kind;
        let seg_path = self.dir.join(kind.segment_filename(idx));

        match is_track_segment_ready(&self.dir, kind, &self.primary.state, idx).await {
            None => return SegmentOutcome::NotFound,
            Some(true) => return SegmentOutcome::Ready(seg_path),
            Some(false) => {}
        }

        // Serialize seek restarts via `seek_lock` while never holding `state`
        // across `stop_and_reap` or permit acquisition (prevents supervisor deadlocks).
        {
            let _seek_guard = self.primary.seek_lock.lock().await;
            match is_track_segment_ready(&self.dir, kind, &self.primary.state, idx).await {
                None => return SegmentOutcome::NotFound,
                Some(true) => return SegmentOutcome::Ready(seg_path),
                Some(false) => {}
            }

            let prev_runner = {
                let mut guard = self.primary.state.lock().await;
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
                let permit = match self.permit_lease.acquire_or_share().await {
                    PermitOutcome::Acquired(p) => p,
                    PermitOutcome::TimedOut => return SegmentOutcome::RetryLater,
                    PermitOutcome::Closed => return SegmentOutcome::NotFound,
                };

                if self.playlist.segment_start(idx).is_none() {
                    return SegmentOutcome::NotFound;
                }

                let mut guard = self.primary.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                guard.generation = guard.generation.saturating_add(1);
                let generation = guard.generation;
                let init_name = kind.gen_init_filename(generation);
                let playlist_name = kind.gen_playlist_filename(generation);
                let args = build_runner_args(
                    &self.playlist,
                    &self.params,
                    kind,
                    0,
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
                        guard.last_requested_idx = idx;
                        guard.last_segment_request = Instant::now();
                        let stderr = StderrRing::spawn(child.stderr.take());
                        let init_track = guard.init_track;
                        guard.last_error = None;
                        guard.runner = Some(ActiveRunner::spawn(
                            kind,
                            generation,
                            idx,
                            HashSet::new(),
                            Arc::clone(&self.playlist),
                            init_track,
                            child,
                            stderr,
                            permit,
                            self.dir.clone(),
                            self.max_output_bytes,
                            Arc::clone(&self.primary.state),
                            Arc::clone(&self.primary.notify),
                        ));
                    }
                    Err(err) => {
                        guard.last_error = err.message;
                        return SegmentOutcome::RetryLater;
                    }
                }
            }
        }

        wait_for_track_segment(
            &self.dir,
            kind,
            &self.primary.state,
            &self.primary.notify,
            idx,
            seg_path,
            expires,
        )
        .await
    }

    async fn ensure_audio_segment(
        &self,
        track_idx: usize,
        idx: usize,
        expires: Instant,
    ) -> SegmentOutcome {
        let Some(audio) = &self.audio else {
            return SegmentOutcome::NotFound;
        };
        let Some(slot) = audio.slots.get(track_idx) else {
            return SegmentOutcome::NotFound;
        };
        let kind = HlsStreamKind::Audio(track_idx);
        let seg_path = self.dir.join(kind.segment_filename(idx));

        match is_track_segment_ready(&self.dir, kind, &slot.state, idx).await {
            None => return SegmentOutcome::NotFound,
            Some(true) => return SegmentOutcome::Ready(seg_path),
            Some(false) => {}
        }

        {
            let _seek_guard = audio.seek_lock.lock().await;
            match is_track_segment_ready(&self.dir, kind, &slot.state, idx).await {
                None => return SegmentOutcome::NotFound,
                Some(true) => return SegmentOutcome::Ready(seg_path),
                Some(false) => {}
            }

            let in_window = {
                let guard = slot.state.lock().await;
                if guard.closed {
                    return SegmentOutcome::NotFound;
                }
                guard.runner.as_ref().is_some_and(|r| {
                    let runner_pos = r.highest_ready_idx.map_or(r.start_idx, |h| h + 1);
                    idx >= r.start_idx && idx <= runner_pos.saturating_add(WAIT_WINDOW_SEGMENTS)
                })
            };

            if !in_window
                && let Some(early) = self.spawn_audio_runner_locked(audio, track_idx, idx).await
            {
                return early;
            }
        }

        wait_for_track_segment(
            &self.dir,
            kind,
            &slot.state,
            &slot.notify,
            idx,
            seg_path,
            expires,
        )
        .await
    }

    /// Stop any active audio runner across ALL tracks (enforcing at most ONE
    /// active audio runner per session while preserving prior tracks' ready
    /// files on disk), share/acquire the session compute permit, and spawn a
    /// fresh runner for `track_idx` starting at `start_idx`.
    ///
    /// Caller MUST hold `audio.seek_lock`.
    async fn spawn_audio_runner_locked(
        &self,
        audio: &MultiAudioController,
        track_idx: usize,
        start_idx: usize,
    ) -> Option<SegmentOutcome> {
        // Stop and reap any currently active audio runner (this track OR any other track).
        let mut to_stop = Vec::new();
        for other_slot in &audio.slots {
            let mut guard = other_slot.state.lock().await;
            if guard.closed {
                return Some(SegmentOutcome::NotFound);
            }
            if let Some(active) = guard.runner.take() {
                to_stop.push(active);
            }
        }
        for active in to_stop {
            active.stop_and_reap().await;
        }

        let permit = match self.permit_lease.acquire_or_share().await {
            PermitOutcome::Acquired(p) => p,
            PermitOutcome::TimedOut => return Some(SegmentOutcome::RetryLater),
            PermitOutcome::Closed => return Some(SegmentOutcome::NotFound),
        };

        if self.playlist.segment_start(start_idx).is_none() {
            return Some(SegmentOutcome::NotFound);
        }

        let slot = &audio.slots[track_idx];
        let kind = HlsStreamKind::Audio(track_idx);
        let mut guard = slot.state.lock().await;
        if guard.closed || self.session_closed.load(Ordering::Acquire) {
            return Some(SegmentOutcome::NotFound);
        }
        guard.generation = guard.generation.saturating_add(1);
        let generation = guard.generation;
        let init_name = kind.gen_init_filename(generation);
        let playlist_name = kind.gen_playlist_filename(generation);
        let args = build_runner_args(
            &self.playlist,
            &self.params,
            kind,
            slot.spec.source_audio_ordinal,
            self.relay.port,
            start_idx,
            &init_name,
            &playlist_name,
            &self.dir,
            None,
        );
        match spawn_hls_ffmpeg(&self.ffmpeg_bin, &args) {
            Ok(mut child) => {
                // Segments >= start_idx for this track will be overwritten in
                // place; drop them from ready_segments until re-finalized.
                guard.ready_segments.retain(|&s| s < start_idx);
                guard.last_requested_idx = start_idx;
                guard.last_segment_request = Instant::now();
                let stderr = StderrRing::spawn(child.stderr.take());
                let init_track = guard.init_track;
                guard.last_error = None;
                guard.runner = Some(ActiveRunner::spawn(
                    kind,
                    generation,
                    start_idx,
                    HashSet::new(),
                    Arc::clone(&self.playlist),
                    init_track,
                    child,
                    stderr,
                    permit,
                    self.dir.clone(),
                    self.max_output_bytes,
                    Arc::clone(&slot.state),
                    Arc::clone(&slot.notify),
                ));
                None
            }
            Err(err) => {
                guard.last_error = err.message;
                Some(SegmentOutcome::RetryLater)
            }
        }
    }

    /// Cleanly terminate and reap all active FFmpeg runners for this session.
    pub(crate) async fn close(&self) {
        self.session_closed.store(true, Ordering::Release);
        let mut runners = Vec::new();
        {
            let mut guard = self.primary.state.lock().await;
            guard.closed = true;
            if let Some(active) = guard.runner.take() {
                runners.push(active);
            }
        }
        self.primary.notify.notify_waiters();
        if let Some(audio) = &self.audio {
            for slot in &audio.slots {
                {
                    let mut guard = slot.state.lock().await;
                    guard.closed = true;
                    if let Some(active) = guard.runner.take() {
                        runners.push(active);
                    }
                }
                slot.notify.notify_waiters();
            }
        }
        for active in runners {
            active.stop_and_reap().await;
        }
    }

    pub(crate) fn signal_stop_sync(&self) {
        self.session_closed.store(true, Ordering::Release);
        if let Ok(mut guard) = self.primary.state.try_lock() {
            guard.closed = true;
            if let Some(runner) = guard.runner.as_mut() {
                runner.signal_stop();
            }
        }
        self.primary.notify.notify_waiters();
        if let Some(audio) = &self.audio {
            for slot in &audio.slots {
                if let Ok(mut guard) = slot.state.try_lock() {
                    guard.closed = true;
                    if let Some(runner) = guard.runner.as_mut() {
                        runner.signal_stop();
                    }
                }
                slot.notify.notify_waiters();
            }
        }
    }
}

async fn file_nonempty(path: &std::path::Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .is_ok_and(|m| m.is_file() && m.len() > 0)
}

async fn is_audio_init_ready(
    state: &Arc<Mutex<TrackRuntimeState>>,
    init_path: &std::path::Path,
) -> Option<bool> {
    let has_init = {
        let guard = state.lock().await;
        if guard.closed {
            return None;
        }
        guard.init_track.is_some()
    };
    if !has_init {
        return Some(false);
    }
    if parse_init_audio_track_file(init_path).await.is_some() {
        return Some(true);
    }
    state.lock().await.init_track = None;
    Some(false)
}

async fn is_track_segment_ready(
    dir: &std::path::Path,
    kind: HlsStreamKind,
    state: &Arc<Mutex<TrackRuntimeState>>,
    idx: usize,
) -> Option<bool> {
    let ready = {
        let mut guard = state.lock().await;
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
    if segment_file_valid_fmp4(dir, kind, idx).await {
        return Some(true);
    }
    let _ = tokio::fs::remove_file(dir.join(kind.segment_filename(idx))).await;
    state.lock().await.ready_segments.remove(&idx);
    Some(false)
}

async fn wait_for_track_segment(
    dir: &std::path::Path,
    kind: HlsStreamKind,
    state: &Arc<Mutex<TrackRuntimeState>>,
    notify: &Arc<Notify>,
    idx: usize,
    seg_path: PathBuf,
    expires: Instant,
) -> SegmentOutcome {
    let deadline = expires.min(Instant::now() + PROGRESSIVE_WAIT_LIMIT);
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        match is_track_segment_ready(dir, kind, state, idx).await {
            None => return SegmentOutcome::NotFound,
            Some(true) => return SegmentOutcome::Ready(seg_path),
            Some(false) => {}
        }
        let now = Instant::now();
        if now >= expires {
            return SegmentOutcome::NotFound;
        }
        {
            let guard = state.lock().await;
            if guard.closed {
                return SegmentOutcome::NotFound;
            }
            if guard.runner.is_none() {
                let ready = guard.ready_segments.contains(&idx);
                drop(guard);
                if ready && segment_file_valid_fmp4(dir, kind, idx).await {
                    return SegmentOutcome::Ready(seg_path);
                }
                if ready {
                    let _ = tokio::fs::remove_file(&seg_path).await;
                    state.lock().await.ready_segments.remove(&idx);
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

#[allow(clippy::too_many_arguments)]
fn build_runner_args(
    playlist: &VodPlaylist,
    params: &HlsLaunchParams,
    stream_kind: HlsStreamKind,
    source_audio_ordinal: usize,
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
            stream_kind,
            source_audio_ordinal,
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
    use std::sync::Arc;

    use suyori_contracts::suyori::common::v1::{DeliveryMode, HardwareAccelKind};
    use tokio::sync::Semaphore;

    use super::{
        HlsLaunchParams, HlsStreamKind, PermitOutcome, SessionPermitLease, VodPlaylist,
        build_runner_args,
    };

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

        for kind in [
            HlsStreamKind::Muxed,
            HlsStreamKind::Video,
            HlsStreamKind::Audio(1),
        ] {
            for mode in [
                DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
                DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
                DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE,
            ] {
                let gen0_abs = build_runner_args(
                    &playlist,
                    &test_params(mode, true),
                    kind,
                    1,
                    5000,
                    0,
                    &kind.gen_init_filename(0),
                    &kind.gen_playlist_filename(0),
                    dir,
                    None,
                );
                let gen0_rel = build_runner_args(
                    &playlist,
                    &test_params(mode, false),
                    kind,
                    1,
                    5000,
                    0,
                    &kind.gen_init_filename(0),
                    &kind.gen_playlist_filename(0),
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

                let idx1_abs = build_runner_args(
                    &playlist,
                    &test_params(mode, true),
                    kind,
                    1,
                    5000,
                    1,
                    &kind.gen_init_filename(1),
                    &kind.gen_playlist_filename(1),
                    dir,
                    None,
                );
                let idx1_rel = build_runner_args(
                    &playlist,
                    &test_params(mode, false),
                    kind,
                    1,
                    5000,
                    1,
                    &kind.gen_init_filename(1),
                    &kind.gen_playlist_filename(1),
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

                let idx2_abs = build_runner_args(
                    &playlist,
                    &test_params(mode, true),
                    kind,
                    1,
                    5000,
                    2,
                    &kind.gen_init_filename(2),
                    &kind.gen_playlist_filename(2),
                    dir,
                    None,
                );
                let idx2_rel = build_runner_args(
                    &playlist,
                    &test_params(mode, false),
                    kind,
                    1,
                    5000,
                    2,
                    &kind.gen_init_filename(2),
                    &kind.gen_playlist_filename(2),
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

                let final_abs = build_runner_args(
                    &playlist,
                    &test_params(mode, true),
                    kind,
                    1,
                    5000,
                    3,
                    &kind.gen_init_filename(3),
                    &kind.gen_playlist_filename(3),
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

    #[tokio::test]
    async fn session_permit_lease_shares_single_slot_without_deadlock_and_releases_when_idle() {
        let slots = Arc::new(Semaphore::new(1));
        let initial = Arc::new(slots.clone().try_acquire_owned().unwrap());
        assert_eq!(slots.available_permits(), 0);

        let lease = SessionPermitLease::new(Arc::clone(&slots), &initial);

        // Second runner in the same session shares the single permit immediately.
        let shared = match lease.acquire_or_share().await {
            PermitOutcome::Acquired(p) => p,
            _ => panic!("expected shared permit"),
        };
        assert_eq!(slots.available_permits(), 0);
        assert!(Arc::ptr_eq(&initial, &shared));

        // Dropping the first runner keeps the slot held while the second runs.
        drop(initial);
        assert_eq!(slots.available_permits(), 0);

        // Dropping the last runner returns the slot cleanly to `slots`.
        drop(shared);
        assert_eq!(slots.available_permits(), 1);

        // Subsequent wake-up acquires a fresh permit from `slots`.
        let fresh = match lease.acquire_or_share().await {
            PermitOutcome::Acquired(p) => p,
            _ => panic!("expected fresh permit"),
        };
        assert_eq!(slots.available_permits(), 0);
        drop(fresh);
        assert_eq!(slots.available_permits(), 1);
    }
}
