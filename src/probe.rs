//! Bounded FFprobe metadata reads for actual input and produced media.
use std::path::Path;
use std::process::Stdio;

use serde::Deserialize;
use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::common::v1::HdrProfile;
use suyori_contracts::suyori::plugin::v1::{ChapterMark, MediaStreamDescriptor};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    process::Command,
};

use crate::{
    WorkerFfmpegConfig,
    command::input_args,
    diagnostics::format_exit_status,
    progressive::{MAX_PROBE_PREFIX_BYTES, ReadyProbe},
};

mod metadata;

const MAX_METADATA_BYTES: u64 = 1 << 20;
/// Maximum embedded audio tracks exposed for multi-audio VOD HLS.
pub(crate) const MAX_HLS_AUDIO_TRACKS: usize = 16;
const FAST_SOURCE_PROBESIZE: &str = "1048576";
const FAST_SOURCE_ANALYZEDURATION: &str = "1000000";
const FIELDS: &str = concat!(
    "stream=index,codec_type,codec_name,width,height,color_transfer,channels,extradata_size",
    ",pix_fmt,bits_per_raw_sample",
    ":stream_disposition=attached_pic,forced,default,hearing_impaired",
    ":stream_side_data=side_data_type,dv_profile,dv_bl_signal_compatibility_id",
    ":stream_tags=language,title,mimetype:format=duration,format_name,bit_rate",
    ":chapter=start_time,end_time:chapter_tags=title",
);

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Probe {
    pub streams: Vec<Stream>,
    #[serde(default)]
    packets: Vec<Packet>,
    #[serde(default)]
    chapters: Vec<Chapter>,
    #[serde(default)]
    format: Format,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(default)]
pub(crate) struct Stream {
    pub index: usize,
    pub codec_type: String,
    pub codec_name: String,
    width: u32,
    height: u32,
    color_transfer: String,
    pix_fmt: String,
    bits_per_raw_sample: String,
    side_data_list: Vec<SideData>,
    pub channels: u32,
    pub disposition: Disposition,
    pub tags: Tags,
    pub extradata_size: u64,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct Disposition {
    attached_pic: u32,
    pub default: u32,
    pub forced: u32,
    pub hearing_impaired: u32,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct SideData {
    side_data_type: String,
    dv_profile: Option<u32>,
    dv_bl_signal_compatibility_id: Option<u32>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub(crate) struct Tags {
    pub language: String,
    pub title: String,
    pub mimetype: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct Chapter {
    tags: Tags,
    start_time: String,
    end_time: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
struct Format {
    duration: String,
    format_name: String,
    bit_rate: String,
}

#[derive(Debug, Clone, Deserialize)]
struct Packet {
    stream_index: usize,
    size: String,
}

impl Probe {
    pub(crate) async fn inspect(
        cfg: &WorkerFfmpegConfig,
        port: u16,
        tail_mp4: bool,
    ) -> Result<Self, ConnectError> {
        let mut command = Command::new(&cfg.ffprobe_bin);
        command.args([
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            "-show_entries",
            FIELDS,
            "-probesize",
            "524288",
            "-analyzeduration",
            "500000",
        ]);
        if tail_mp4 {
            // Even a short clip needs a real HTTP seek to the trailing index
            // instead of reading the intervening packet data sequentially.
            command.args(["-short_seek_size", "1"]);
        }
        command.args(input_args(port));
        Self::run(command).await
    }

    pub async fn source(cfg: &WorkerFfmpegConfig, port: u16) -> Result<Self, ConnectError> {
        if let Ok(fast) = Self::run_source(cfg, port, true).await
            && fast.is_usable_fast_source()
        {
            return Ok(fast);
        }
        Self::run_source(cfg, port, false).await
    }

    async fn run_source(
        cfg: &WorkerFfmpegConfig,
        port: u16,
        bounded: bool,
    ) -> Result<Self, ConnectError> {
        let mut command = Command::new(&cfg.ffprobe_bin);
        command.args(["-v", "error", "-show_entries", FIELDS, "-of", "json"]);
        if bounded {
            command.args([
                "-probesize",
                FAST_SOURCE_PROBESIZE,
                "-analyzeduration",
                FAST_SOURCE_ANALYZEDURATION,
            ]);
        }
        command.args(input_args(port));
        Self::run(command).await
    }

    fn is_usable_fast_source(&self) -> bool {
        self.describe().is_ok() && self.duration(0.0).is_some() && self.is_complete_for_transform()
    }

    pub async fn output(cfg: &WorkerFfmpegConfig, path: &Path) -> Result<Self, ConnectError> {
        let mut command = Command::new(&cfg.ffprobe_bin);
        command
            .args([
                "-v",
                "error",
                "-protocol_whitelist",
                "file",
                "-read_intervals",
                "%+#256",
                "-show_entries",
                &format!("{FIELDS}:packet=stream_index,size"),
                "-of",
                "json",
                "-i",
            ])
            .arg(path);
        Self::run(command).await?.verify_output_packets()
    }

    pub(crate) async fn output_ready(
        cfg: &WorkerFfmpegConfig,
        target: &ReadyProbe,
    ) -> Result<Self, ConnectError> {
        match target {
            ReadyProbe::File(path) => Self::output(cfg, path).await,
            ReadyProbe::Concat {
                first,
                second,
                format,
            } => {
                let mut bytes = read_bounded(first, MAX_PROBE_PREFIX_BYTES).await?;
                let remaining = MAX_PROBE_PREFIX_BYTES.saturating_sub(bytes.len() as u64);
                let tail = read_bounded(second, remaining).await?;
                bytes.extend_from_slice(&tail);
                Self::output_bytes(cfg, format, &bytes).await
            }
            ReadyProbe::Prefix { path, len, format } => {
                let bounded = (*len).min(MAX_PROBE_PREFIX_BYTES);
                let bytes = read_bounded(path, bounded).await?;
                Self::output_bytes(cfg, format, &bytes).await
            }
        }
    }

    async fn output_bytes(
        cfg: &WorkerFfmpegConfig,
        format: &str,
        data: &[u8],
    ) -> Result<Self, ConnectError> {
        let mut command = Command::new(&cfg.ffprobe_bin);
        command.args([
            "-v",
            "error",
            "-protocol_whitelist",
            "pipe",
            "-f",
            format,
            "-read_intervals",
            "%+#256",
            "-show_entries",
            &format!("{FIELDS}:packet=stream_index,size"),
            "-of",
            "json",
            "-i",
            "pipe:0",
        ]);
        let mut child = command
            .stdin(Stdio::piped())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| {
                ConnectError::unavailable(format!(
                    "probe failed: cannot start ffprobe ({})",
                    err.kind()
                ))
            })?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| ConnectError::internal("missing probe stdin pipe"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| ConnectError::internal("missing probe pipe"))?;

        let write_fut = async move {
            let _ = stdin.write_all(data).await;
            let _ = stdin.shutdown().await;
        };
        let read_fut = async move {
            let mut bytes = Vec::new();
            stdout
                .take(MAX_METADATA_BYTES + 1)
                .read_to_end(&mut bytes)
                .await
                .map_err(|_| ConnectError::unavailable("cannot read media metadata"))?;
            Ok::<_, ConnectError>(bytes)
        };
        let (_, read_res) = tokio::join!(write_fut, read_fut);
        let bytes = read_res?;
        if bytes.len() as u64 > MAX_METADATA_BYTES {
            return Err(ConnectError::resource_exhausted(
                "probe failed: media metadata exceeded size limit",
            ));
        }
        match child.wait().await {
            Ok(status) if status.success() => {}
            Ok(status) => {
                return Err(ConnectError::unavailable(format!(
                    "probe failed: ffprobe exited with {} while reading media stream",
                    format_exit_status(status)
                )));
            }
            Err(_) => {
                return Err(ConnectError::unavailable(
                    "probe failed: unable to wait for ffprobe",
                ));
            }
        }
        let probe: Self = serde_json::from_slice(&bytes)
            .map_err(|_| ConnectError::data_loss("probe failed: invalid media metadata"))?;
        probe.verify_output_packets()
    }

    fn verify_output_packets(self) -> Result<Self, ConnectError> {
        let video = self.video()?;
        if !self
            .packets
            .iter()
            .any(|p| p.stream_index == video.index && p.size.parse::<u64>().is_ok_and(|n| n > 0))
        {
            return Err(ConnectError::data_loss(
                "transform did not emit video packets",
            ));
        }
        Ok(self)
    }

    async fn run(mut command: Command) -> Result<Self, ConnectError> {
        let mut child = command
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|err| {
                ConnectError::unavailable(format!(
                    "probe failed: cannot start ffprobe ({})",
                    err.kind()
                ))
            })?;
        let mut bytes = Vec::new();
        let pipe = child
            .stdout
            .take()
            .ok_or_else(|| ConnectError::internal("missing probe pipe"))?;
        pipe.take(MAX_METADATA_BYTES + 1)
            .read_to_end(&mut bytes)
            .await
            .map_err(|_| ConnectError::unavailable("cannot read media metadata"))?;
        if bytes.len() as u64 > MAX_METADATA_BYTES {
            return Err(ConnectError::resource_exhausted(
                "probe failed: media metadata exceeded size limit",
            ));
        }
        match child.wait().await {
            Ok(status) if status.success() => {}
            Ok(status) => {
                return Err(ConnectError::unavailable(format!(
                    "probe failed: ffprobe exited with {} while reading media stream",
                    format_exit_status(status)
                )));
            }
            Err(_) => {
                return Err(ConnectError::unavailable(
                    "probe failed: unable to wait for ffprobe",
                ));
            }
        }
        serde_json::from_slice(&bytes)
            .map_err(|_| ConnectError::data_loss("probe failed: invalid media metadata"))
    }

    pub fn duration(&self, offset: f64) -> Option<f64> {
        self.format
            .duration
            .parse::<f64>()
            .ok()
            .map(|n| n - offset)
            .filter(|n| n.is_finite() && *n > 0.0 && *n <= 604800.0)
    }

    pub(crate) fn bitrate_bps(&self) -> Option<u64> {
        self.format
            .bit_rate
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|&bps| bps > 0)
    }

    pub fn chapters(&self, offset: f64) -> Vec<ChapterMark> {
        let mut chapters: Vec<_> = self
            .chapters
            .iter()
            .filter_map(|chapter| {
                let start = chapter.start_time.parse::<f64>().ok()? - offset;
                let end = chapter.end_time.parse::<f64>().ok()? - offset;
                if !start.is_finite() || !end.is_finite() || end <= start.max(0.0) {
                    return None;
                }
                Some(ChapterMark {
                    title: chapter.tags.title.chars().take(256).collect(),
                    start_seconds: start.max(0.0),
                    end_seconds: end,
                    ..Default::default()
                })
            })
            .collect();
        chapters.sort_by(|a, b| a.start_seconds.total_cmp(&b.start_seconds));
        chapters
    }

    pub(crate) fn video(&self) -> Result<&Stream, ConnectError> {
        self.streams
            .iter()
            .find(|s| {
                s.codec_type == "video"
                    && s.disposition.attached_pic == 0
                    && s.height != 0
                    && s.width != 0
                    && !s.codec_name.is_empty()
            })
            .ok_or_else(|| ConnectError::failed_precondition("no usable video track"))
    }

    pub fn audio(&self) -> Result<&Stream, ConnectError> {
        self.streams
            .iter()
            .find(|s| s.codec_type == "audio" && !s.codec_name.is_empty())
            .ok_or_else(|| ConnectError::failed_precondition("no usable audio track"))
    }

    /// Return all usable embedded audio streams in container order, capped at
    /// [`MAX_HLS_AUDIO_TRACKS`].
    pub(crate) fn audio_tracks(&self) -> Vec<&Stream> {
        self.streams
            .iter()
            .filter(|s| s.codec_type == "audio" && !s.codec_name.is_empty())
            .take(MAX_HLS_AUDIO_TRACKS)
            .collect()
    }

    /// Return usable embedded audio streams paired with their container audio
    /// stream ordinal (`0:a:{ordinal}` for FFmpeg `-map`), capped at
    /// [`MAX_HLS_AUDIO_TRACKS`].
    pub(crate) fn audio_tracks_with_source_ordinal(&self) -> Vec<(usize, &Stream)> {
        self.streams
            .iter()
            .filter(|s| s.codec_type == "audio")
            .enumerate()
            .filter(|(_, s)| !s.codec_name.is_empty())
            .take(MAX_HLS_AUDIO_TRACKS)
            .collect()
    }

    pub fn describe(&self) -> Result<MediaStreamDescriptor, ConnectError> {
        let audio = self.audio()?;
        self.describe_video_with_audio(&audio.codec_name)
    }

    /// Build a [`MediaStreamDescriptor`] from the probed video track paired
    /// with a caller-supplied audio codec (used for verifying demuxed
    /// video-only multi-audio HLS startup segments).
    pub fn describe_video_with_audio(
        &self,
        audio_codec: &str,
    ) -> Result<MediaStreamDescriptor, ConnectError> {
        let video = self.video()?;
        let hdr = video
            .dynamic_range()
            .0
            .unwrap_or(HdrProfile::HDR_PROFILE_SDR);
        Ok(MediaStreamDescriptor {
            width: video.width,
            height: video.height,
            video_codec: video.codec_name.clone(),
            audio_codec: audio_codec.to_owned(),
            hdr_profile: hdr.into(),
            ..Default::default()
        })
    }
}

async fn read_bounded(path: &Path, limit: u64) -> Result<Vec<u8>, ConnectError> {
    let file = File::open(path)
        .await
        .map_err(|_| ConnectError::data_loss("missing transform output"))?;
    let mut bytes = Vec::new();
    file.take(limit)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| ConnectError::data_loss("cannot read transform output"))?;
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_invalid_chapters_sorts_and_clips_the_remaining_timeline() {
        let probe: Probe = serde_json::from_str(
            r#"{
          "streams": [], "format":{"duration":"12.5"},
          "chapters":[
            {"start_time":"7","end_time":"10","tags":{"title":"Ending"}},
            {"start_time":"0","end_time":"2"},
            {"start_time":"NaN","end_time":"9"},
            {"start_time":"7","end_time":"Inf"},
            {"start_time":"3","end_time":"7","tags":{"title":"Body"}}
          ]
        }"#,
        )
        .unwrap();
        let marks = probe.chapters(4.0);
        assert_eq!(marks.len(), 2);
        assert_eq!(marks[0].title, "Body");
        assert_eq!((marks[0].start_seconds, marks[0].end_seconds), (0.0, 3.0));
        assert_eq!(marks[1].title, "Ending");
        assert_eq!(probe.duration(4.0), Some(8.5));
        assert_eq!(probe.duration(13.0), None);
    }

    #[tokio::test]
    async fn source_probe_uses_fast_bounded_pass_and_falls_back_when_incomplete() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("invocations.log");
        let mode_path = dir.path().join("mode.txt");
        let shim = dir.path().join("ffprobe-shim");
        std::fs::write(
            &shim,
            format!(
                r#"#!/usr/bin/env python3
import json, sys
args = sys.argv[1:]
bounded = "-probesize" in args and "1048576" in args and "-analyzeduration" in args and "1000000" in args
with open({log_path:?}, "a", encoding="utf-8") as fh:
    fh.write(("fast\n") if bounded else ("full\n"))
mode = open({mode_path:?}, encoding="utf-8").read().strip()
if mode == "fast_missing_duration" and bounded:
    data = {{
        "format": {{"format_name": "matroska,webm"}},
        "streams": [
            {{"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080, "pix_fmt": "yuv420p"}},
            {{"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}},
        ],
    }}
elif mode == "fast_missing_video" and bounded:
    data = {{
        "format": {{"format_name": "matroska,webm", "duration": "120.0"}},
        "streams": [
            {{"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}},
        ],
    }}
else:
    data = {{
        "format": {{"format_name": "matroska,webm", "duration": "120.0"}},
        "streams": [
            {{"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080, "pix_fmt": "yuv420p"}},
            {{"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}},
        ],
    }}
sys.stdout.write(json.dumps(data))
"#
            ),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&shim).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&shim, perms).unwrap();

        let cfg = WorkerFfmpegConfig {
            ffprobe_bin: shim.to_string_lossy().into_owned(),
            media_relay_origin: "http://127.0.0.1:8080".into(),
            ..Default::default()
        };

        // Complete fast probe returns immediately with 1 invocation.
        std::fs::write(&mode_path, "complete").unwrap();
        let p = Probe::source(&cfg, 9999).await.unwrap();
        assert_eq!(p.duration(0.0), Some(120.0));
        assert_eq!(std::fs::read_to_string(&log_path).unwrap(), "fast\n");

        // Missing duration on fast pass triggers automatic unbounded fallback.
        std::fs::remove_file(&log_path).unwrap();
        std::fs::write(&mode_path, "fast_missing_duration").unwrap();
        let p = Probe::source(&cfg, 9999).await.unwrap();
        assert_eq!(p.duration(0.0), Some(120.0));
        assert_eq!(std::fs::read_to_string(&log_path).unwrap(), "fast\nfull\n");

        // Missing video track on fast pass triggers automatic unbounded fallback.
        std::fs::remove_file(&log_path).unwrap();
        std::fs::write(&mode_path, "fast_missing_video").unwrap();
        let p = Probe::source(&cfg, 9999).await.unwrap();
        assert!(p.video().is_ok());
        assert_eq!(std::fs::read_to_string(&log_path).unwrap(), "fast\nfull\n");
    }

    #[test]
    fn audio_tracks_caps_at_16_and_completeness_checks_all_audio_tracks() {
        let mut streams = vec![serde_json::json!({
            "index": 0,
            "codec_type": "video",
            "codec_name": "hevc",
            "width": 1920,
            "height": 1080,
            "pix_fmt": "yuv420p10le"
        })];
        for i in 1..=20 {
            streams.push(serde_json::json!({
                "index": i,
                "codec_type": "audio",
                "codec_name": "opus",
                "channels": 2,
                "tags": {"language": "jpn"}
            }));
        }
        let probe: Probe = serde_json::from_value(serde_json::json!({
            "format": {"duration": "120.0", "format_name": "matroska,webm", "bit_rate": "5000000"},
            "streams": streams
        }))
        .unwrap();
        assert_eq!(probe.audio_tracks().len(), MAX_HLS_AUDIO_TRACKS);
        assert_eq!(
            probe.audio_tracks_with_source_ordinal().len(),
            MAX_HLS_AUDIO_TRACKS
        );
        assert_eq!(probe.bitrate_bps(), Some(5_000_000));
        assert!(probe.is_complete_for_transform());

        // Missing channel count on the second audio track marks probe incomplete.
        let incomplete: Probe = serde_json::from_value(serde_json::json!({
            "format": {"duration": "120.0", "format_name": "matroska,webm"},
            "streams": [
                {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1280, "height": 720, "pix_fmt": "yuv420p"},
                {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
                {"index": 2, "codec_type": "audio", "codec_name": "opus", "channels": 0}
            ]
        }))
        .unwrap();
        assert!(!incomplete.is_complete_for_transform());

        // Video-only fMP4 probe can still be described with a supplied audio codec.
        let video_only: Probe = serde_json::from_value(serde_json::json!({
            "format": {"duration": "4.0", "format_name": "mov,mp4,m4a,3gp,3g2,mj2"},
            "streams": [
                {"index": 0, "codec_type": "video", "codec_name": "hevc", "width": 1920, "height": 1080, "pix_fmt": "yuv420p10le", "color_transfer": "smpte2084"}
            ]
        }))
        .unwrap();
        assert!(video_only.describe().is_err());
        let desc = video_only.describe_video_with_audio("aac").unwrap();
        assert_eq!(desc.video_codec, "hevc");
        assert_eq!(desc.audio_codec, "aac");
        assert_eq!((desc.width, desc.height), (1920, 1080));
        assert_eq!(
            desc.hdr_profile.as_known(),
            Some(HdrProfile::HDR_PROFILE_HDR10)
        );
    }
}
