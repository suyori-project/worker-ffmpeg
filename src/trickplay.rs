//! Session-scoped sprite rendering. The first asset request wakes a single
//! bounded job. Other requests wait for the same completed render.
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::{Arc, Weak},
    time::Duration,
};

use suyori_contracts::suyori::plugin::v1::TrickplaySheet;
use tokio::{
    fs,
    process::Command,
    sync::{Notify, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::{WorkerFfmpegConfig, command::input_args, process::enforce_budget, source::Relay};

const MAX_TILES: u32 = 240;
const WIDTH: u32 = 160;
const HEIGHT: u32 = 90;
const MAX_JPEG_BYTES: u64 = 8 << 20;
const INDEX: &str = "trickplay.vtt";
const SPRITE: &str = "preview.jpg";

pub(crate) struct Video {
    pub path: PathBuf,
    // While HLS is still being encoded the local playlist covers only the
    // first segments. Do not keep a relay or its credentials alive while idle.
    pub live: Option<Weak<Relay>>,
    pub offset: f64,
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
    ) -> (Self, TrickplaySheet, JoinHandle<()>) {
        let layout = Layout::new(duration);
        let sheet = TrickplaySheet {
            interval_seconds: layout.interval,
            tile_width: WIDTH,
            tile_height: HEIGHT,
            columns: layout.columns,
            rows: layout.rows,
            sprite_urls: vec![format!("{base}/{SPRITE}")],
            vtt_url: Some(format!("{base}/{INDEX}")),
            ..Default::default()
        };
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
            if matches!(result, Ok(Ok(()))) {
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

    pub async fn ready(mut self) -> bool {
        self.requested.notify_one();
        matches!(
            timeout(Duration::from_secs(20), self.completed.wait_for(|ok| *ok)).await,
            Ok(Ok(_))
        )
    }
}

struct Layout {
    interval: u32,
    columns: u32,
    rows: u32,
    count: u32,
    duration_ms: u64,
}

impl Layout {
    fn new(duration: f64) -> Self {
        let duration_ms = ((duration * 1000.0).round() as u64).max(1);
        let interval = (duration_ms.div_ceil(1000 * MAX_TILES as u64) as u32).max(5);
        let count = duration_ms.div_ceil(1000 * interval as u64) as u32;
        let columns = count.min(16);
        Self {
            interval,
            columns,
            rows: count.div_ceil(columns),
            count,
            duration_ms,
        }
    }

    fn cues(&self) -> String {
        let mut result = String::from("WEBVTT\n\n");
        let step = u64::from(self.interval) * 1000;
        for i in 0..self.count {
            let begin = u64::from(i) * step;
            let end = (begin + step).min(self.duration_ms);
            let x = i % self.columns * WIDTH;
            let y = i / self.columns * HEIGHT;
            result.push_str(&format!(
                "{} --> {}\n{SPRITE}#xywh={x},{y},{WIDTH},{HEIGHT}\n\n",
                timestamp(begin),
                timestamp(end)
            ));
        }
        result
    }

    async fn render(&self, ffmpeg: &str, dir: &Path, video: Video, budget: u64) -> Result<(), ()> {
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
        let relay = video.live.as_ref().and_then(Weak::upgrade);
        if let Some(active) = &relay {
            if video.offset > 0.0 {
                command.args(["-ss", &format!("{:.3}", video.offset)]);
            }
            command.args(input_args(active.port));
        } else {
            command
                .args(["-protocol_whitelist", "file", "-i"])
                .arg(&video.path);
        }
        let path = dir.join(SPRITE);
        let filters = format!(
            "fps=1/{}:start_time=0:round=up:eof_action=pass,scale={WIDTH}:{HEIGHT}:force_original_aspect_ratio=decrease,pad={WIDTH}:{HEIGHT}:(ow-iw)/2:(oh-ih)/2,setsar=1,tpad=stop_mode=clone:stop={},tile={}x{}",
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
            .map_err(|_| ())?;
        if !status.success()
            || !(4..MAX_JPEG_BYTES).contains(&fs::metadata(&path).await.map_err(|_| ())?.len())
        {
            return Err(());
        }
        fs::write(dir.join(INDEX), self.cues())
            .await
            .map_err(|_| ())?;
        enforce_budget(dir, budget).await.map_err(|_| ())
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
        let layout = Layout::new(82.25);
        assert_eq!((layout.columns, layout.rows), (16, 2));
        assert!(
            layout
                .cues()
                .contains("00:01:20.000 --> 00:01:22.250\npreview.jpg#xywh=0,90,160,90")
        );
        assert_eq!(Layout::new(10.0).cues().matches("-->").count(), 2);
        assert!(Layout::new(604800.0).count <= MAX_TILES);
        assert_eq!(timestamp(3702345), "01:01:42.345");
    }
}
