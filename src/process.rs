//! Supervise FFmpeg and bound progressive session output across all formats.
pub(crate) mod stderr;

use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Weak},
    time::Duration,
};

use suyori_contracts::connectrpc::{ConnectError, ErrorCode};
use tokio::{
    process::Child,
    sync::{
        OwnedSemaphorePermit,
        oneshot::{self, error::TryRecvError},
        watch,
    },
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{
    Inner, assets::PendingSubtitles, diagnostics::format_exit_status, progressive::OutputState,
    source::Relay,
};
pub(crate) use stderr::StderrRing;

/// Owned handle to a supervised background FFmpeg monitor task.
/// Stopping or dropping guarantees the underlying child process is signalled and reaped.
pub(crate) struct ManagedProcess {
    stop_tx: Option<oneshot::Sender<()>>,
    monitor: Option<JoinHandle<()>>,
}

impl ManagedProcess {
    pub fn spawn<F>(task: impl FnOnce(oneshot::Receiver<()>) -> F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (stop_tx, stop_rx) = oneshot::channel();
        let monitor = tokio::spawn(task(stop_rx));
        Self {
            stop_tx: Some(stop_tx),
            monitor: Some(monitor),
        }
    }

    pub fn signal_stop(&mut self) {
        if let Some(stop_tx) = self.stop_tx.take() {
            let _ = stop_tx.send(());
        }
    }

    pub async fn wait_and_reap(mut self) {
        self.signal_stop();
        if let Some(mut monitor) = self.monitor.take()
            && timeout(Duration::from_secs(5), &mut monitor).await.is_err()
        {
            monitor.abort();
            let _ = monitor.await;
        }
    }
}

impl Drop for ManagedProcess {
    fn drop(&mut self) {
        self.signal_stop();
        if let Some(monitor) = self.monitor.take() {
            monitor.abort();
        }
    }
}

pub(crate) struct Running {
    pub child: Child,
    pub stderr: StderrRing,
    pub relay: Arc<Relay>,
}

impl Running {
    pub fn new(mut child: Child, relay: Arc<Relay>) -> Self {
        let stderr = StderrRing::spawn(child.stderr.take());
        Self {
            child,
            stderr,
            relay,
        }
    }

    pub async fn finished(&mut self, dir: &Path, limit: u64) -> Result<bool, ConnectError> {
        let status = self
            .child
            .try_wait()
            .map_err(|_| ConnectError::internal("ffmpeg wait failed"))?;
        if let Some(exit) = status
            && !exit.success()
        {
            let detail = self.stderr.drain_sanitized().await;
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
        compute_permit: Option<OwnedSemaphorePermit>,
        mut stop_rx: oneshot::Receiver<()>,
    ) {
        let _permit = compute_permit;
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

    /// Supervise a decoupled `-vn -an` subtitle extraction process so sidecar
    /// assets validate, rename atomically, and become ready at network speed.
    #[allow(clippy::too_many_arguments)]
    pub async fn monitor_subtitles(
        mut self,
        owner: Weak<Inner>,
        id: String,
        path: PathBuf,
        max_output_bytes: u64,
        state: watch::Sender<OutputState>,
        pending_subtitles: PendingSubtitles,
        mut stop_rx: oneshot::Receiver<()>,
    ) {
        loop {
            if !matches!(stop_rx.try_recv(), Err(TryRecvError::Empty)) || owner.upgrade().is_none()
            {
                self.terminate().await;
                pending_subtitles.cleanup_staged(&path).await;
                let _ = state.send(OutputState::Failed);
                return;
            }
            match self.finished(&path, max_output_bytes).await {
                Ok(false) => {}
                Ok(true) => {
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
                }
                Err(err) => {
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
            }
            tokio::select! {
                _ = &mut stop_rx => {
                    self.terminate().await;
                    pending_subtitles.cleanup_staged(&path).await;
                    let _ = state.send(OutputState::Failed);
                    return;
                }
                _ = sleep(Duration::from_millis(50)) => {}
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
    use tokio::process::Command;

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

    #[tokio::test]
    async fn managed_process_wait_and_reap_kills_and_reaps_child_cleanly() {
        let mut child = Command::new("sleep")
            .arg("60")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let (done_tx, done_rx) = oneshot::channel();
        let managed = ManagedProcess::spawn(move |stop_rx| async move {
            let _ = stop_rx.await;
            if let Ok(None) = child.try_wait() {
                let _ = child.kill().await;
            }
            let _ = done_tx.send(child.try_wait().ok().flatten().is_some());
        });

        managed.wait_and_reap().await;
        assert!(done_rx.await.unwrap());
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    }

    #[tokio::test]
    async fn managed_process_drop_kills_child_without_waiting() {
        let mut child = Command::new("sleep")
            .arg("60")
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let pid = child.id().unwrap();
        let managed = ManagedProcess::spawn(move |stop_rx| async move {
            let _ = stop_rx.await;
            let _ = child.kill().await;
        });
        drop(managed);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while Path::new(&format!("/proc/{pid}")).exists() && tokio::time::Instant::now() < deadline
        {
            sleep(Duration::from_millis(20)).await;
        }
        assert!(!Path::new(&format!("/proc/{pid}")).exists());
    }
}
