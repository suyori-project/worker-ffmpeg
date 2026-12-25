//! Owned transform session handle and signed-asset routing metadata.
use std::time::Instant;

use tempfile::TempDir;
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::task::JoinHandle;

use crate::{
    OutputFormat, assets::Files, process::ManagedProcess, progressive::OutputState,
    trickplay::Preview,
};

pub(crate) struct Session {
    pub dir: TempDir,
    pub expires: Instant,
    _permit: OwnedSemaphorePermit,
    format: Option<OutputFormat>,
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
        permit: OwnedSemaphorePermit,
        format: OutputFormat,
        output_state: watch::Receiver<OutputState>,
        subtitle_state: watch::Receiver<OutputState>,
        files: Files,
        pending_subtitles: Files,
    ) -> Self {
        Self {
            dir,
            expires,
            _permit: permit,
            format: Some(format),
            output_state,
            subtitle_state,
            monitors: vec![],
            tasks: vec![],
            files,
            pending_subtitles,
            preview: None,
        }
    }

    pub(crate) fn push_monitor(&mut self, process: ManagedProcess) {
        self.monitors.push(process);
    }

    pub(crate) fn push_task(&mut self, task: JoinHandle<()>) {
        self.tasks.push(task);
    }

    pub(crate) async fn close(mut self) {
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

    pub(crate) fn preview_only(
        dir: TempDir,
        permit: OwnedSemaphorePermit,
        expires: Instant,
        files: Files,
    ) -> Self {
        let (_, output_state) = watch::channel(OutputState::Complete);
        let subtitle_state = output_state.clone();
        Self {
            dir,
            expires,
            _permit: permit,
            format: None,
            output_state,
            subtitle_state,
            monitors: vec![],
            tasks: vec![],
            files,
            pending_subtitles: Files::new(),
            preview: None,
        }
    }

    pub fn is_progressive_stream(&self, name: &str) -> bool {
        self.format
            .is_some_and(|fmt| !fmt.is_hls() && name == fmt.filename())
    }

    pub fn pending_subtitle_mime(&self, name: &str) -> Option<&'static str> {
        self.pending_subtitles.get(name).copied()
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
            if name == "init.mp4" {
                return Some("video/mp4");
            }
            if is_numbered_segment(name, ".m4s") {
                return Some("video/iso.segment");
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
