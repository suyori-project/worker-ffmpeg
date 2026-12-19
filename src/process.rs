//! Supervise FFmpeg and bound session output, including live HLS segments.
use crate::{Inner, source::Relay};
use std::{
    path::Path,
    sync::{Arc, Weak},
    time::Duration,
};
use suyori_contracts::connectrpc::ConnectError;
use tokio::{process::Child, time::sleep};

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
        if status.is_some_and(|s| !s.success()) {
            return Err(ConnectError::unavailable(
                "ffmpeg could not transform media",
            ));
        }
        enforce_budget(dir, limit).await?;
        Ok(status.is_some())
    }

    pub async fn monitor(mut self, owner: Weak<Inner>, id: String) {
        loop {
            sleep(Duration::from_millis(200)).await;
            let Some(inner) = owner.upgrade() else {
                return;
            };
            let Some(path) = inner
                .sessions
                .lock()
                .await
                .get(&id)
                .map(|s| s.dir.path().to_owned())
            else {
                return;
            };
            match self.finished(&path, inner.config.max_output_bytes).await {
                Ok(false) => continue,
                Ok(true) => return,
                Err(_) => {
                    tracing::warn!("ending failed HLS session");
                    inner.sessions.lock().await.remove(&id);
                    return;
                }
            }
        }
    }
}

pub(crate) async fn enforce_budget(path: &Path, limit: u64) -> Result<(), ConnectError> {
    let error = |_| ConnectError::internal("cannot measure session directory");
    let mut files = tokio::fs::read_dir(path).await.map_err(error)?;
    let mut bytes = 0u64;
    while let Some(file) = files.next_entry().await.map_err(error)? {
        match file.metadata().await {
            Ok(meta) => bytes = bytes.saturating_add(meta.len()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(error(e)),
        }
        if bytes > limit {
            return Err(ConnectError::resource_exhausted(
                "session output exceeded scratch budget",
            ));
        }
    }
    Ok(())
}
