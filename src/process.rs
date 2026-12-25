//! Supervise FFmpeg and bound progressive session output across all formats.
use std::{
    path::Path,
    sync::{Arc, Weak},
    time::Duration,
};

use suyori_contracts::connectrpc::ConnectError;
use tokio::{
    process::Child,
    sync::{oneshot, watch},
    time::sleep,
};

use crate::{
    Inner, assets::PendingSubtitles, diagnostics::format_exit_status, progressive::OutputState,
    source::Relay,
};

pub(crate) struct Running {
    pub child: Child,
    pub relay: Arc<Relay>,
}

impl Running {
    pub async fn finished(&mut self, dir: &Path, limit: u64) -> Result<bool, ConnectError> {
        let status = self
            .child
            .try_wait()
            .map_err(|_| ConnectError::internal("ffmpeg wait failed"))?;
        if let Some(exit) = status
            && !exit.success()
        {
            return Err(ConnectError::unavailable(format!(
                "ffmpeg startup failed: process exited with {}",
                format_exit_status(exit)
            )));
        }
        enforce_budget(dir, limit).await?;
        Ok(status.is_some())
    }

    pub async fn terminate(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill().await;
        }
    }

    pub async fn monitor(
        mut self,
        owner: Weak<Inner>,
        id: String,
        state: watch::Sender<OutputState>,
        pending_subtitles: PendingSubtitles,
        mut stop_rx: oneshot::Receiver<()>,
    ) {
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    self.terminate().await;
                    let _ = state.send(OutputState::Failed);
                    return;
                }
                _ = sleep(Duration::from_millis(100)) => {}
            }
            let Some(inner) = owner.upgrade() else {
                self.terminate().await;
                let _ = state.send(OutputState::Failed);
                return;
            };
            let Some(path) = inner
                .sessions
                .lock()
                .await
                .get(&id)
                .map(|s| s.dir.path().to_owned())
            else {
                self.terminate().await;
                let _ = state.send(OutputState::Failed);
                return;
            };
            match self.finished(&path, inner.config.max_output_bytes).await {
                Ok(false) => continue,
                Ok(true) => {
                    if let Err(err) = pending_subtitles.validate_all(&path).await {
                        let _ = state.send(OutputState::Failed);
                        tracing::warn!(
                            code = ?err.code,
                            reason = err.message.as_deref().unwrap_or(""),
                            "ending session with invalid extracted subtitles"
                        );
                        inner.sessions.lock().await.remove(&id);
                    } else {
                        let _ = state.send(OutputState::Complete);
                    }
                    return;
                }
                Err(err) => {
                    self.terminate().await;
                    let _ = state.send(OutputState::Failed);
                    tracing::warn!(
                        code = ?err.code,
                        reason = err.message.as_deref().unwrap_or(""),
                        max_output_bytes = inner.config.max_output_bytes,
                        "ending failed progressive transform session"
                    );
                    inner.sessions.lock().await.remove(&id);
                    return;
                }
            }
        }
    }
}

pub(crate) async fn enforce_budget(path: &Path, limit: u64) -> Result<u64, ConnectError> {
    let error = |_| ConnectError::internal("cannot measure session directory");
    let mut files = tokio::fs::read_dir(path).await.map_err(error)?;
    let mut bytes = 0u64;
    while let Some(file) = files.next_entry().await.map_err(error)? {
        match file.metadata().await {
            Ok(meta) if meta.is_file() => bytes = bytes.saturating_add(meta.len()),
            Ok(_) => continue,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(error(e)),
        }
        if bytes > limit {
            return Err(ConnectError::resource_exhausted(format!(
                "session output exceeded scratch budget ({bytes} > {limit} bytes)"
            )));
        }
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use suyori_contracts::connectrpc::ErrorCode;

    #[tokio::test]
    async fn enforce_budget_counts_files_only_and_reports_exact_usage() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::create_dir(dir.path().join("subdir"))
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("a.bin"), vec![0u8; 600])
            .await
            .unwrap();
        tokio::fs::write(dir.path().join("b.bin"), vec![0u8; 400])
            .await
            .unwrap();

        assert_eq!(enforce_budget(dir.path(), 1000).await.unwrap(), 1000);
        let err = enforce_budget(dir.path(), 999).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::ResourceExhausted);
        assert!(
            err.message
                .as_deref()
                .unwrap_or_default()
                .contains("1000 > 999 bytes")
        );
    }
}
