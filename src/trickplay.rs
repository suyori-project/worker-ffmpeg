//! Direct-play previews are rendered before publication. Transform previews
//! share one render job started by the first asset request.
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Weak},
    time::{Duration, Instant},
};

use suyori_contracts::{
    connectrpc::ConnectError,
    suyori::plugin::v1::{GenerateTrickplayRequest, TrickplaySheet},
};
use tokio::{
    fs,
    process::Command,
    sync::{Notify, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::{
    WorkerFfmpegConfig, assets::Files, command::input_args, metrics::Outcomes,
    process::enforce_budget, source::Relay,
};

const MAX_TILES: u32 = 240;
const WIDTH: u32 = 160;
const HEIGHT: u32 = 90;
const MAX_JPEG_BYTES: u64 = 8 << 20;
const INDEX: &str = "trickplay.vtt";
const SPRITE: &str = "preview.jpg";

pub(crate) enum Video {
    Direct(u16),
    // While HLS is still being encoded the local playlist covers only the
    // first segments. Do not keep a relay or its credentials alive while idle.
    Transformed {
        path: PathBuf,
        live: Option<Weak<Relay>>,
        offset: f64,
    },
}

pub(crate) struct Settings {
    interval: u32,
    width: u32,
    height: u32,
}

impl Settings {
    const DEFAULT: Self = Self {
        interval: 5,
        width: WIDTH,
        height: HEIGHT,
    };

    pub(crate) fn requested(request: &GenerateTrickplayRequest) -> Result<Self, ConnectError> {
        let settings = Self {
            interval: request.interval_seconds.unwrap_or(Self::DEFAULT.interval),
            width: request.tile_width.unwrap_or(WIDTH),
            height: request.tile_height.unwrap_or(HEIGHT),
        };
        if !(1..=604800).contains(&settings.interval)
            || !(1..=640).contains(&settings.width)
            || !(1..=360).contains(&settings.height)
        {
            return Err(ConnectError::invalid_argument(
                "invalid preview interval or tile dimensions",
            ));
        }
        Ok(settings)
    }

    pub(crate) async fn generate(
        self,
        cfg: &WorkerFfmpegConfig,
        duration: f64,
        port: u16,
        dir: &Path,
        base: &str,
    ) -> Result<(TrickplaySheet, Files), ConnectError> {
        let layout = Layout::new(duration, self);
        layout
            .render(
                &cfg.ffmpeg_bin,
                dir,
                Video::Direct(port),
                cfg.max_output_bytes,
            )
            .await?;
        let files = Files::from([
            (SPRITE.to_owned(), "image/jpeg"),
            (INDEX.to_owned(), "text/vtt; charset=utf-8"),
        ]);
        Ok((layout.sheet(base), files))
    }
}

/// Availability state of a lazy transform preview render job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PreviewState {
    /// Preview sprite and WebVTT index finished rendering.
    Ready,
    /// Render job is still running within the wait limit and session lifetime.
    Pending,
    /// Render job failed, was cancelled, or the session expired.
    Failed,
}

#[derive(Clone)]
pub(crate) struct Preview {
    requested: Arc<Notify>,
    completed: watch::Receiver<bool>,
}

impl Preview {
    pub fn new(
        cfg: &WorkerFfmpegConfig,
        duration: f64,
        base: &str,
        dir: &Path,
        video: Video,
        outcomes: Arc<Outcomes>,
    ) -> (Self, TrickplaySheet, JoinHandle<()>) {
        let layout = Layout::new(duration, Settings::DEFAULT);
        let sheet = layout.sheet(base);
        let (done, completed) = watch::channel(false);
        let preview = Self {
            requested: Arc::new(Notify::new()),
            completed,
        };
        let requested = preview.requested.clone();
        let dir = dir.to_owned();
        let budget = cfg.max_output_bytes;
        let ffmpeg = cfg.ffmpeg_bin.clone();
        let task = tokio::spawn(async move {
            requested.notified().await;
            let result = timeout(
                Duration::from_secs(120),
                layout.render(&ffmpeg, &dir, video, budget),
            )
            .await;
            let success = matches!(result, Ok(Ok(())));
            outcomes.observe(success);
            if success {
                let _ = done.send(true);
            } else {
                let _ = fs::remove_file(dir.join(SPRITE)).await;
                let _ = fs::remove_file(dir.join(INDEX)).await;
                tracing::warn!("trickplay rendering failed or exceeded its budget");
            }
        });
        (preview, sheet, task)
    }

    pub fn mime(name: &str) -> Option<&'static str> {
        match name {
            SPRITE => Some("image/jpeg"),
            INDEX => Some("text/vtt; charset=utf-8"),
            _ => None,
        }
    }

    pub async fn ready(self, expires: Instant) -> PreviewState {
        self.ready_within(expires, crate::http::PROGRESSIVE_WAIT_LIMIT)
            .await
    }

    async fn ready_within(mut self, expires: Instant, wait_limit: Duration) -> PreviewState {
        let Some(remaining) = expires.checked_duration_since(Instant::now()) else {
            return PreviewState::Failed;
        };
        self.requested.notify_one();
        let limit = remaining.min(wait_limit);
        match timeout(limit, self.completed.wait_for(|ok| *ok)).await {
            Ok(Ok(_)) => PreviewState::Ready,
            Ok(Err(_)) => PreviewState::Failed,
            Err(_) => {
                if Instant::now() >= expires {
                    PreviewState::Failed
                } else {
                    PreviewState::Pending
                }
            }
        }
    }
}

struct Layout {
    interval: u32,
    width: u32,
    height: u32,
    columns: u32,
    rows: u32,
    count: u32,
    duration_ms: u64,
}

impl Layout {
    fn new(duration: f64, settings: Settings) -> Self {
        let duration_ms = ((duration * 1000.0).round() as u64).max(1);
        // Bound raw pixels as well as tile count and compressed output bytes.
        let row_limit = (16 << 20) / (16 * settings.width * settings.height);
        let tile_limit = MAX_TILES.min(row_limit * 16);
        let interval =
            (duration_ms.div_ceil(1000 * tile_limit as u64) as u32).max(settings.interval);
        let count = duration_ms.div_ceil(1000 * interval as u64) as u32;
        let columns = count.min(16);
        Self {
            interval,
            width: settings.width,
            height: settings.height,
            columns,
            rows: count.div_ceil(columns),
            count,
            duration_ms,
        }
    }

    fn sheet(&self, base: &str) -> TrickplaySheet {
        TrickplaySheet {
            interval_seconds: self.interval,
            tile_width: self.width,
            tile_height: self.height,
            columns: self.columns,
            rows: self.rows,
            sprite_urls: vec![format!("{base}/{SPRITE}")],
            vtt_url: Some(format!("{base}/{INDEX}")),
            ..Default::default()
        }
    }

    fn cues(&self) -> String {
        let mut result = String::from("WEBVTT\n\n");
        let step = u64::from(self.interval) * 1000;
        for i in 0..self.count {
            let begin = u64::from(i) * step;
            let end = (begin + step).min(self.duration_ms);
            let x = i % self.columns * self.width;
            let y = i / self.columns * self.height;
            result.push_str(&format!(
                "{} --> {}\n{SPRITE}#xywh={x},{y},{},{}\n\n",
                timestamp(begin),
                timestamp(end),
                self.width,
                self.height
            ));
        }
        result
    }

    async fn render(
        &self,
        ffmpeg: &str,
        dir: &Path,
        video: Video,
        budget: u64,
    ) -> Result<(), ConnectError> {
        let mut command = Command::new(ffmpeg);
        command.args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-nostdin",
            "-y",
            "-filter_threads",
            "2",
            "-threads",
            "2",
            "-skip_frame",
            "nokey",
        ]);
        let _relay = match video {
            Video::Direct(port) => {
                command.args(input_args(port));
                None
            }
            Video::Transformed { path, live, offset } => {
                let relay = live.as_ref().and_then(Weak::upgrade);
                if let Some(active) = &relay {
                    if offset > 0.0 {
                        command.args(["-ss", &format!("{offset:.3}")]);
                    }
                    command.args(input_args(active.port));
                } else {
                    command
                        .args(["-protocol_whitelist", "file", "-i"])
                        .arg(path);
                }
                relay
            }
        };
        let path = dir.join(SPRITE);
        let (width, height) = (self.width, self.height);
        let filters = format!(
            "fps=1/{}:start_time=0:round=up:eof_action=pass,scale={width}:{height}:force_original_aspect_ratio=decrease,format=yuvj444p,pad={width}:{height}:(ow-iw)/2:(oh-ih)/2,setsar=1,tpad=stop_mode=clone:stop={},tile={}x{}",
            self.interval,
            self.columns * self.rows,
            self.columns,
            self.rows
        );
        let status = command
            .args([
                "-map",
                "0:V:0",
                "-vf",
                &filters,
                "-frames:v",
                "1",
                "-c:v",
                "mjpeg",
                "-threads",
                "1",
                "-q:v",
                "3",
                "-fs",
                &MAX_JPEG_BYTES.to_string(),
                "-f",
                "image2",
                "-update",
                "1",
            ])
            .arg(&path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .status()
            .await
            .map_err(|_| ConnectError::unavailable("cannot run preview encoder"))?;
        if !status.success() {
            return Err(ConnectError::unavailable("preview generation failed"));
        }
        let jpeg = fs::read(&path)
            .await
            .map_err(|_| ConnectError::data_loss("missing preview image"))?;
        if jpeg.len() as u64 >= MAX_JPEG_BYTES
            || !jpeg.starts_with(&[0xff, 0xd8])
            || !jpeg.ends_with(&[0xff, 0xd9])
        {
            return Err(ConnectError::data_loss("invalid preview image"));
        }
        fs::write(dir.join(INDEX), self.cues())
            .await
            .map_err(|_| ConnectError::internal("cannot write preview index"))?;
        enforce_budget(dir, budget).await.map(|_| ())
    }
}

fn timestamp(ms: u64) -> String {
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        ms / 3600000,
        ms / 60000 % 60,
        ms / 1000 % 60,
        ms % 1000
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_sheet_and_no_cues_past_duration() {
        let layout = Layout::new(82.25, Settings::DEFAULT);
        assert_eq!((layout.columns, layout.rows), (16, 2));
        assert!(
            layout
                .cues()
                .contains("00:01:20.000 --> 00:01:22.250\npreview.jpg#xywh=0,90,160,90")
        );
        assert_eq!(
            Layout::new(10.0, Settings::DEFAULT)
                .cues()
                .matches("-->")
                .count(),
            2
        );
        assert!(Layout::new(604800.0, Settings::DEFAULT).count <= MAX_TILES);
        assert_eq!(timestamp(3702345), "01:01:42.345");
    }

    #[tokio::test]
    async fn preview_ready_distinguishes_pending_ready_failed_and_expired() {
        let (done, completed) = watch::channel(false);
        let preview = Preview {
            requested: Arc::new(Notify::new()),
            completed,
        };

        // Still rendering past wait limit before expiry -> Pending (retryable 503).
        assert_eq!(
            preview
                .clone()
                .ready_within(
                    Instant::now() + Duration::from_secs(10),
                    Duration::from_millis(25),
                )
                .await,
            PreviewState::Pending
        );

        // Session expires before wait limit -> Failed (terminal 404).
        assert_eq!(
            preview
                .clone()
                .ready_within(
                    Instant::now() + Duration::from_millis(20),
                    Duration::from_secs(5),
                )
                .await,
            PreviewState::Failed
        );

        // Render completes successfully -> Ready (200).
        done.send(true).unwrap();
        assert_eq!(
            preview
                .ready_within(
                    Instant::now() + Duration::from_secs(10),
                    Duration::from_secs(5),
                )
                .await,
            PreviewState::Ready
        );

        // Render task exits with failure and drops sender -> Failed (404, not 503 forever).
        let (failed_tx, failed_rx) = watch::channel(false);
        let failed = Preview {
            requested: Arc::new(Notify::new()),
            completed: failed_rx,
        };
        drop(failed_tx);
        assert_eq!(
            failed
                .ready_within(
                    Instant::now() + Duration::from_secs(10),
                    Duration::from_secs(5),
                )
                .await,
            PreviewState::Failed
        );
    }
}
