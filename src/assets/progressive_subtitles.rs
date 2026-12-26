//! Staged subtitle lifecycle, two-pass merge publication, and cleanup.
use std::path::{Path, PathBuf};

use suyori_contracts::connectrpc::ConnectError;
use tokio::{fs, io::AsyncReadExt};

use super::{Files, inspect, subtitle_format::merge_subtitle_passes};

/// Maximum accepted subtitle sidecar size (16 MiB, large fansub ASS friendly).
pub(crate) const MAX_SUBTITLE_BYTES: u64 = 16 << 20;
pub(crate) const STAGED_SUFFIX: &str = ".part";
pub(crate) const BACKFILL_SUFFIX: &str = ".backfill";
pub(crate) const MERGED_SUFFIX: &str = ".merged";
/// Start positions above this threshold run a fast resume-anchored Pass 1
/// followed by a `0..start+overlap` backfill Pass 2.
pub(crate) const RESUME_SUBTITLE_THRESHOLD_SECS: f64 = 10.0;
pub(crate) const RESUME_SUBTITLE_LOOKBACK_SECS: f64 = 20.0;
pub(crate) const BACKFILL_OVERLAP_SECS: f64 = 5.0;

/// Extracted subtitle sidecars waiting for FFmpeg to flush final cues.
#[derive(Default)]
pub(crate) struct PendingSubtitles(pub(super) Vec<(String, String, &'static str)>);

impl PendingSubtitles {
    pub fn pending_files(&self) -> Files {
        self.0
            .iter()
            .map(|(name, _, mime)| (name.clone(), *mime))
            .collect()
    }

    pub async fn validate_all(self, dir: &Path) -> Result<Files, ConnectError> {
        let mut files = Files::new();
        for (name, format, mime) in self.0 {
            validate_subtitle(&dir.join(&name), &format).await?;
            files.insert(name, mime);
        }
        Ok(files)
    }

    /// Validate all staged `.part` subtitle sidecars and atomically rename them
    /// into place so clients never observe partial or truncated files.
    pub async fn validate_and_publish(self, dir: &Path) -> Result<Files, ConnectError> {
        for (name, format, _) in &self.0 {
            if let Err(err) = validate_subtitle(&dir.join(staged_name(name)), format).await {
                self.cleanup_staged(dir).await;
                return Err(err);
            }
        }
        let mut files = Files::new();
        let mut published = Vec::with_capacity(self.0.len());
        for (name, _, mime) in &self.0 {
            if fs::rename(dir.join(staged_name(name)), dir.join(name))
                .await
                .is_err()
            {
                for done in published {
                    let _ = fs::remove_file(dir.join(done)).await;
                }
                self.cleanup_staged(dir).await;
                return Err(ConnectError::internal("failed to publish subtitle"));
            }
            published.push(name.clone());
            files.insert(name.clone(), *mime);
        }
        self.cleanup_backfill(dir).await;
        Ok(files)
    }

    /// Merge Pass 2 `.backfill` (`0..start+overlap`) with Pass 1 `.part`
    /// (`start-10s..EOF`), validate `.merged`, atomically publish to final
    /// filenames, and remove temporary staged files.
    ///
    /// Keeps `.part` intact until after atomic rename into the final path so
    /// progressive readers never lose cues during the merge window.
    pub async fn merge_validate_and_publish(self, dir: &Path) -> Result<Files, ConnectError> {
        for (name, format, _) in &self.0 {
            let pass1 = match read_capped(&dir.join(staged_name(name))).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    self.cleanup_staged(dir).await;
                    return Err(err);
                }
            };
            let backfill = match read_capped(&dir.join(backfill_name(name))).await {
                Ok(bytes) => bytes,
                Err(err) => {
                    self.cleanup_staged(dir).await;
                    return Err(err);
                }
            };
            let merged = merge_subtitle_passes(format, &backfill, &pass1);
            if merged.len() as u64 > MAX_SUBTITLE_BYTES {
                self.cleanup_staged(dir).await;
                return Err(ConnectError::resource_exhausted(
                    "subtitle exceeds size limit",
                ));
            }
            let merged_path = dir.join(merged_name(name));
            if fs::write(&merged_path, &merged).await.is_err() {
                self.cleanup_staged(dir).await;
                return Err(ConnectError::internal("failed to stage merged subtitle"));
            }
            if let Err(err) = validate_subtitle(&merged_path, format).await {
                self.cleanup_staged(dir).await;
                return Err(err);
            }
        }

        let mut files = Files::new();
        let mut published = Vec::with_capacity(self.0.len());
        for (name, _, mime) in &self.0 {
            if fs::rename(dir.join(merged_name(name)), dir.join(name))
                .await
                .is_err()
            {
                for done in published {
                    let _ = fs::remove_file(dir.join(done)).await;
                }
                self.cleanup_staged(dir).await;
                return Err(ConnectError::internal("failed to publish merged subtitle"));
            }
            published.push(name.clone());
            files.insert(name.clone(), *mime);
        }
        self.cleanup_staged(dir).await;
        Ok(files)
    }

    pub async fn cleanup_staged(&self, dir: &Path) {
        for (name, _, _) in &self.0 {
            let _ = fs::remove_file(dir.join(staged_name(name))).await;
            let _ = fs::remove_file(dir.join(backfill_name(name))).await;
            let _ = fs::remove_file(dir.join(merged_name(name))).await;
        }
    }

    pub async fn cleanup_backfill(&self, dir: &Path) {
        for (name, _, _) in &self.0 {
            let _ = fs::remove_file(dir.join(backfill_name(name))).await;
            let _ = fs::remove_file(dir.join(merged_name(name))).await;
        }
    }
}

pub(crate) fn staged_path_for(path: &Path) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(STAGED_SUFFIX);
    PathBuf::from(os)
}

fn staged_name(name: &str) -> String {
    format!("{name}{STAGED_SUFFIX}")
}

fn backfill_name(name: &str) -> String {
    format!("{name}{BACKFILL_SUFFIX}")
}

fn merged_name(name: &str) -> String {
    format!("{name}{MERGED_SUFFIX}")
}

async fn read_capped(path: &Path) -> Result<Vec<u8>, ConnectError> {
    let error = |_| ConnectError::data_loss("missing or truncated extracted asset");
    let file = fs::File::open(path).await.map_err(error)?;
    let mut buf = Vec::new();
    file.take(MAX_SUBTITLE_BYTES + 1)
        .read_to_end(&mut buf)
        .await
        .map_err(error)?;
    if buf.len() as u64 > MAX_SUBTITLE_BYTES {
        return Err(ConnectError::resource_exhausted(
            "subtitle exceeds size limit",
        ));
    }
    Ok(buf)
}

pub(crate) async fn validate_subtitle(path: &Path, format: &str) -> Result<(), ConnectError> {
    let (len, prefix) = inspect(path).await?;
    if len > MAX_SUBTITLE_BYTES {
        return Err(ConnectError::resource_exhausted(
            "subtitle exceeds size limit",
        ));
    }
    if format == "vtt" && !prefix.starts_with(b"WEBVTT") {
        return Err(ConnectError::data_loss("invalid extracted WebVTT"));
    }
    Ok(())
}
