//! Supervise decoupled single-pass and two-pass (resume + backfill) subtitle
//! extraction processes with clean cancellation and atomic publication.
use std::{
    path::{Path, PathBuf},
    sync::Weak,
    time::Duration,
};

use suyori_contracts::connectrpc::{ConnectError, ErrorCode};
use tokio::{
    sync::{
        oneshot::{self, error::TryRecvError},
        watch,
    },
    time::sleep,
};

use super::Running;
use crate::{Inner, assets::PendingSubtitles, progressive::OutputState, session::spawn_ffmpeg};

/// Configuration for Pass 2 (`0..start+overlap`) backfill after a resume-anchored Pass 1.
pub(crate) struct SubtitleBackfill {
    pub ffmpeg_bin: String,
    pub args: Vec<String>,
}

enum ExitOutcome {
    Completed,
    Stopped,
    Failed(ConnectError),
}

impl Running {
    async fn wait_subtitle_exit(
        &mut self,
        owner: &Weak<Inner>,
        path: &Path,
        max_output_bytes: u64,
        stop_rx: &mut oneshot::Receiver<()>,
    ) -> ExitOutcome {
        loop {
            if !matches!(stop_rx.try_recv(), Err(TryRecvError::Empty)) || owner.upgrade().is_none()
            {
                return ExitOutcome::Stopped;
            }
            match self.finished(path, max_output_bytes).await {
                Ok(false) => {}
                Ok(true) => return ExitOutcome::Completed,
                Err(err) => return ExitOutcome::Failed(err),
            }
            tokio::select! {
                _ = &mut *stop_rx => return ExitOutcome::Stopped,
                _ = sleep(Duration::from_millis(50)) => {}
            }
        }
    }

    /// Supervise a decoupled `-vn -an` subtitle extraction process so sidecar
    /// assets validate, optionally merge with a Pass 2 backfill, rename
    /// atomically, and become ready at network speed.
    #[allow(clippy::too_many_arguments)]
    pub async fn monitor_subtitles(
        mut self,
        owner: Weak<Inner>,
        id: String,
        path: PathBuf,
        max_output_bytes: u64,
        state: watch::Sender<OutputState>,
        pending_subtitles: PendingSubtitles,
        backfill: Option<SubtitleBackfill>,
        mut stop_rx: oneshot::Receiver<()>,
    ) {
        match self
            .wait_subtitle_exit(&owner, &path, max_output_bytes, &mut stop_rx)
            .await
        {
            ExitOutcome::Stopped => {
                self.terminate().await;
                pending_subtitles.cleanup_staged(&path).await;
                let _ = state.send(OutputState::Failed);
                return;
            }
            ExitOutcome::Failed(err) => {
                self.terminate().await;
                pending_subtitles.cleanup_staged(&path).await;
                let _ = state.send(OutputState::Failed);
                tracing::warn!(
                    code = ?err.code,
                    reason = err.message.as_deref().unwrap_or(""),
                    max_output_bytes,
                    "decoupled subtitle extraction failed"
                );
                if err.code == ErrorCode::ResourceExhausted
                    && let Some(inner) = owner.upgrade()
                {
                    inner.sessions.lock().await.remove(&id);
                }
                return;
            }
            ExitOutcome::Completed => {}
        }

        let Some(bf) = backfill else {
            if let Err(err) = pending_subtitles.validate_and_publish(&path).await {
                let _ = state.send(OutputState::Failed);
                tracing::warn!(
                    code = ?err.code,
                    reason = err.message.as_deref().unwrap_or(""),
                    "decoupled subtitle extraction produced invalid sidecars"
                );
            } else {
                let _ = state.send(OutputState::Complete);
            }
            return;
        };

        if !matches!(stop_rx.try_recv(), Err(TryRecvError::Empty)) || owner.upgrade().is_none() {
            pending_subtitles.cleanup_staged(&path).await;
            let _ = state.send(OutputState::Failed);
            return;
        }

        let backfill_child =
            match spawn_ffmpeg(&bf.ffmpeg_bin, &bf.args, "ffmpeg subtitle backfill") {
                Ok(child) => child,
                Err(err) => {
                    tracing::warn!(
                        code = ?err.code,
                        reason = err.message.as_deref().unwrap_or(""),
                        "subtitle backfill failed to spawn; publishing resume-window Pass 1 output"
                    );
                    pending_subtitles.cleanup_backfill(&path).await;
                    publish_pass1_fallback(pending_subtitles, &path, state).await;
                    return;
                }
            };

        // Keep Pass 1 `.part` intact while Pass 2 writes `.backfill` so
        // progressive readers continue serving the full resume window.
        let mut backfill_proc = Running::new(backfill_child, self.relay.clone());
        match backfill_proc
            .wait_subtitle_exit(&owner, &path, max_output_bytes, &mut stop_rx)
            .await
        {
            ExitOutcome::Stopped => {
                backfill_proc.terminate().await;
                pending_subtitles.cleanup_staged(&path).await;
                let _ = state.send(OutputState::Failed);
            }
            ExitOutcome::Failed(err) => {
                backfill_proc.terminate().await;
                if err.code == ErrorCode::ResourceExhausted {
                    pending_subtitles.cleanup_staged(&path).await;
                    let _ = state.send(OutputState::Failed);
                    tracing::warn!(
                        code = ?err.code,
                        reason = err.message.as_deref().unwrap_or(""),
                        max_output_bytes,
                        "subtitle backfill exceeded scratch budget"
                    );
                    if let Some(inner) = owner.upgrade() {
                        inner.sessions.lock().await.remove(&id);
                    }
                    return;
                }
                tracing::warn!(
                    code = ?err.code,
                    reason = err.message.as_deref().unwrap_or(""),
                    "subtitle backfill failed; falling back to resume-window Pass 1 output"
                );
                pending_subtitles.cleanup_backfill(&path).await;
                publish_pass1_fallback(pending_subtitles, &path, state).await;
            }
            ExitOutcome::Completed => {
                if !matches!(stop_rx.try_recv(), Err(TryRecvError::Empty))
                    || owner.upgrade().is_none()
                {
                    pending_subtitles.cleanup_staged(&path).await;
                    let _ = state.send(OutputState::Failed);
                    return;
                }
                if let Err(err) = pending_subtitles.merge_validate_and_publish(&path).await {
                    let _ = state.send(OutputState::Failed);
                    tracing::warn!(
                        code = ?err.code,
                        reason = err.message.as_deref().unwrap_or(""),
                        "merged subtitle sidecars failed validation"
                    );
                } else {
                    let _ = state.send(OutputState::Complete);
                }
            }
        }
    }
}

async fn publish_pass1_fallback(
    pending_subtitles: PendingSubtitles,
    path: &Path,
    state: watch::Sender<OutputState>,
) {
    if let Err(err) = pending_subtitles.validate_and_publish(path).await {
        let _ = state.send(OutputState::Failed);
        tracing::warn!(
            code = ?err.code,
            reason = err.message.as_deref().unwrap_or(""),
            "Pass 1 subtitle fallback failed validation"
        );
    } else {
        let _ = state.send(OutputState::Complete);
    }
}
