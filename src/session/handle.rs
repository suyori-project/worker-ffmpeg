//! Owned transform session handle and signed-asset routing metadata.
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use std::time::{Duration, Instant};

use suyori_plugin_sdk::axum::body::Bytes;
use tempfile::TempDir;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::JoinHandle;

use crate::{
    OutputFormat,
    assets::Files,
    hls::{HlsSession, HlsStreamKind},
    process::ManagedProcess,
    progressive::OutputState,
    trickplay::Preview,
};

fn monotonic_epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(Instant::now)
}

fn now_ms() -> u64 {
    monotonic_epoch().elapsed().as_millis() as u64
}

pub(crate) struct HlsPlaylistAsset {
    pub bytes: Bytes,
    pub prewarm: Option<(Arc<HlsSession>, usize)>,
}

pub(crate) struct Session {
    pub dir: TempDir,
    pub expires: Instant,
    last_accessed: AtomicU64,
    _preview_permit: Option<OwnedSemaphorePermit>,
    format: Option<OutputFormat>,
    pub hls: Option<Arc<HlsSession>>,
    pub output_state: watch::Receiver<OutputState>,
    pub subtitle_state: watch::Receiver<OutputState>,
    monitors: Vec<ManagedProcess>,
    tasks: Vec<JoinHandle<()>>,
    files: Files,
    pending_subtitles: Files,
    pub preview: Option<Preview>,
}

impl Drop for Session {
    fn drop(&mut self) {
        if let Some(hls) = &self.hls {
            hls.signal_stop_sync();
        }
        for task in &self.tasks {
            task.abort();
        }
        self.monitors.clear();
    }
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        dir: TempDir,
        expires: Instant,
        format: OutputFormat,
        hls: Option<Arc<HlsSession>>,
        output_state: watch::Receiver<OutputState>,
        subtitle_state: watch::Receiver<OutputState>,
        files: Files,
        pending_subtitles: Files,
    ) -> Self {
        Self {
            dir,
            expires,
            last_accessed: AtomicU64::new(now_ms()),
            _preview_permit: None,
            format: Some(format),
            hls,
            output_state,
            subtitle_state,
            monitors: vec![],
            tasks: vec![],
            files,
            pending_subtitles,
            preview: None,
        }
    }

    pub(crate) fn preview_only(
        dir: TempDir,
        preview_permit: OwnedSemaphorePermit,
        expires: Instant,
        files: Files,
    ) -> Self {
        let (_, output_state) = watch::channel(OutputState::Complete);
        let subtitle_state = output_state.clone();
        Self {
            dir,
            expires,
            last_accessed: AtomicU64::new(now_ms()),
            _preview_permit: Some(preview_permit),
            format: None,
            hls: None,
            output_state,
            subtitle_state,
            monitors: vec![],
            tasks: vec![],
            files,
            pending_subtitles: Files::new(),
            preview: None,
        }
    }

    pub(crate) fn touch(&self) {
        self.last_accessed.store(now_ms(), Relaxed);
    }

    pub(crate) fn last_accessed_ms(&self) -> u64 {
        self.last_accessed.load(Relaxed)
    }

    pub(crate) fn idle_duration(&self) -> Duration {
        Duration::from_millis(now_ms().saturating_sub(self.last_accessed.load(Relaxed)))
    }

    pub(crate) fn is_preview_only(&self) -> bool {
        self._preview_permit.is_some()
    }

    pub(crate) fn push_monitor(&mut self, process: ManagedProcess) {
        self.monitors.push(process);
    }

    pub(crate) fn push_task(&mut self, task: JoinHandle<()>) {
        self.tasks.push(task);
    }

    pub(crate) async fn close(mut self) {
        if let Some(hls) = self.hls.take() {
            hls.close().await;
        }
        for monitor in &mut self.monitors {
            monitor.signal_stop();
        }
        for task in self.tasks.drain(..) {
            task.abort();
            let _ = task.await;
        }
        for monitor in self.monitors.drain(..) {
            monitor.wait_and_reap().await;
        }
        drop(self);
    }

    pub fn is_progressive_stream(&self, name: &str) -> bool {
        self.format
            .is_some_and(|fmt| !fmt.is_hls() && name == fmt.filename())
    }

    pub fn pending_subtitle_mime(&self, name: &str) -> Option<&'static str> {
        self.pending_subtitles.get(name).copied()
    }

    pub fn hls_playlist(&self, name: &str) -> Option<HlsPlaylistAsset> {
        let hls = self.hls.as_ref()?;
        let (bytes, prewarm_track) = hls.playlist_for_name(name)?;
        let prewarm = prewarm_track.map(|track_idx| (Arc::clone(hls), track_idx));
        Some(HlsPlaylistAsset { bytes, prewarm })
    }

    pub fn hls_audio_init(&self, name: &str) -> Option<(Arc<HlsSession>, usize)> {
        let hls = self.hls.as_ref()?;
        if !hls.is_multi_audio() {
            return None;
        }
        let track_idx = HlsStreamKind::parse_audio_init_name(name)?;
        (track_idx < hls.audio_track_count()).then(|| (Arc::clone(hls), track_idx))
    }

    pub fn hls_segment(&self, name: &str) -> Option<(Arc<HlsSession>, HlsStreamKind, usize)> {
        let hls = self.hls.as_ref()?;
        let (kind, idx) = HlsStreamKind::parse_segment_name(name)?;
        (hls.accepts_stream_kind(kind) && hls.has_segment(idx))
            .then(|| (Arc::clone(hls), kind, idx))
    }

    pub fn content_type(&self, name: &str) -> Option<&'static str> {
        if let Some(mime) = self.files.get(name) {
            return Some(*mime);
        }
        let format = self.format?;
        if name == format.filename() {
            return Some(match format {
                OutputFormat::Mp4 | OutputFormat::FragmentedMp4 => "video/mp4",
                OutputFormat::Webm => "video/webm",
                OutputFormat::Matroska => "video/x-matroska",
                OutputFormat::Hls | OutputFormat::HlsFmp4 => "application/vnd.apple.mpegurl",
            });
        }
        if format == OutputFormat::Hls && is_numbered_segment(name, ".ts") {
            return Some("video/mp2t");
        }
        if format == OutputFormat::HlsFmp4 {
            let multi_audio = self.hls.as_ref().is_some_and(|h| h.is_multi_audio());
            if multi_audio {
                if name == "init_v.mp4" {
                    return Some("video/mp4");
                }
            } else {
                if name == "init.mp4" {
                    return Some("video/mp4");
                }
                if is_numbered_segment(name, ".m4s") {
                    return Some("video/iso.segment");
                }
            }
        }
        None
    }
}

fn is_numbered_segment(name: &str, suffix: &str) -> bool {
    name.strip_prefix("seg_")
        .and_then(|s| s.strip_suffix(suffix))
        .is_some_and(|s| (5..=10).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit()))
}
