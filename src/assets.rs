//! Select sidecar streams and extract them alongside or decoupled from the main
//! transform. Attachment names are untrusted and never used as paths.
use std::{collections::HashMap, path::Path};

use suyori_contracts::connectrpc::ConnectError;
use suyori_contracts::suyori::{common::v1::ClientCapabilities, plugin::v1::SubtitleTrack};
use tokio::{fs, io::AsyncReadExt};

use crate::{
    FontBudget, MIN_FONT_BYTES, OutputFormat, PLUGIN_ID,
    plan::client_supports_ass,
    probe::{Probe, Stream},
};

const MAX_TRACKS: usize = 16;
const MAX_SUBTITLE_BYTES: u64 = 4 << 20;
const STAGED_SUFFIX: &str = ".part";

pub(crate) type Files = HashMap<String, &'static str>;

#[derive(Default)]
pub(crate) struct Extraction {
    subtitles: Vec<Subtitle>,
    fonts: Vec<(usize, u64)>,
    degraded_fonts: u64,
}

struct Subtitle {
    index: usize,
    name: String,
    track: SubtitleTrack,
}

impl Extraction {
    pub fn plan(
        probe: &Probe,
        client: &ClientCapabilities,
        format: OutputFormat,
        preserve_ass: bool,
        budget: &FontBudget,
    ) -> Result<Self, ConnectError> {
        let mut plan = Self::default();
        let supports = |fmt: &str| {
            client
                .subtitle_formats
                .iter()
                .any(|s| s.eq_ignore_ascii_case(fmt))
        };
        let supports_ass = client_supports_ass(client);
        let mut styled = false;
        for s in probe.streams.iter().filter(|s| s.codec_type == "subtitle") {
            let kind = match s.codec_name.as_str() {
                "ass" | "ssa" if supports_ass => {
                    styled = true;
                    s.codec_name.as_str()
                }
                "ass" | "ssa" if preserve_ass && format != OutputFormat::Matroska => {
                    return Err(ConnectError::failed_precondition(
                        "client cannot display extracted ASS tracks",
                    ));
                }
                "webvtt" if supports("vtt") || supports("webvtt") => "vtt",
                _ => continue,
            };
            if plan.subtitles.len() >= MAX_TRACKS {
                return Err(ConnectError::resource_exhausted("too many subtitle tracks"));
            }
            plan.subtitles.push(Subtitle {
                index: s.index,
                name: format!("track-{}.{kind}", s.index),
                track: SubtitleTrack {
                    source_plugin_id: PLUGIN_ID.into(),
                    language: if s.tags.language.is_empty() {
                        "und".into()
                    } else {
                        s.tags.language.chars().take(32).collect()
                    },
                    label: s.tags.title.chars().take(256).collect(),
                    format: kind.into(),
                    hearing_impaired: s.disposition.hearing_impaired != 0,
                    forced: s.disposition.forced != 0,
                    ..Default::default()
                },
            });
        }
        if styled {
            let mut total = 0u64;
            let mut dropped_fonts = 0u64;
            let mut dropped_bytes = 0u64;
            let mut seen_fonts = 0usize;
            for s in probe.streams.iter().filter(|s| is_font(s)) {
                seen_fonts += 1;
                if s.extradata_size < MIN_FONT_BYTES {
                    return Err(ConnectError::data_loss(format!(
                        "malformed font attachment: declared size {} bytes below minimum header length ({MIN_FONT_BYTES} bytes)",
                        s.extradata_size
                    )));
                }
                let candidate_total = total.saturating_add(s.extradata_size);
                let violation = if s.extradata_size > budget.max_font_bytes {
                    Some(format!(
                        "single font {} bytes exceeds limit {} bytes",
                        s.extradata_size, budget.max_font_bytes
                    ))
                } else if plan.fonts.len() >= budget.max_fonts {
                    Some(format!(
                        "font attachment count {seen_fonts} exceeds limit {}",
                        budget.max_fonts
                    ))
                } else if candidate_total > budget.max_font_total_bytes {
                    Some(format!(
                        "total font bytes {candidate_total} exceeds limit {}",
                        budget.max_font_total_bytes
                    ))
                } else {
                    None
                };
                if let Some(detail) = violation {
                    if preserve_ass {
                        return Err(ConnectError::resource_exhausted(format!(
                            "font budget exceeded: {detail} (preserve_ass_subtitles forbids font degradation)"
                        )));
                    }
                    dropped_fonts += 1;
                    dropped_bytes = dropped_bytes.saturating_add(s.extradata_size);
                    continue;
                }
                total = candidate_total;
                plan.fonts.push((s.index, s.extradata_size));
            }
            if dropped_fonts > 0 {
                plan.degraded_fonts = dropped_fonts;
                tracing::warn!(
                    retained_fonts = plan.fonts.len(),
                    dropped_fonts,
                    retained_font_bytes = total,
                    dropped_font_bytes = dropped_bytes,
                    max_fonts = budget.max_fonts,
                    max_font_bytes = budget.max_font_bytes,
                    max_font_total_bytes = budget.max_font_total_bytes,
                    "embedded font budget exceeded; retained fonts within budget under graceful degradation"
                );
            }
        }
        Ok(plan)
    }

    pub fn has_subtitles(&self) -> bool {
        !self.subtitles.is_empty()
    }

    pub fn degraded_fonts(&self) -> u64 {
        self.degraded_fonts
    }

    pub async fn fonts_ready(&self, dir: &Path) -> bool {
        for &(index, size) in &self.fonts {
            let path = dir.join(format!("font-{index}.bin"));
            match fs::metadata(&path).await {
                Ok(meta) if meta.len() >= size => {}
                _ => return false,
            }
        }
        true
    }

    pub fn dump_fonts(&self, args: &mut Vec<String>, dir: &Path) {
        for (index, _) in &self.fonts {
            args.push(format!("-dump_attachment:{index}"));
            args.push(
                dir.join(format!("font-{index}.bin"))
                    .to_string_lossy()
                    .into_owned(),
            );
        }
    }

    pub fn map_subtitles(&self, args: &mut Vec<String>, dir: &Path) {
        self.map_subtitles_with_suffix(args, dir, "");
    }

    pub fn map_subtitles_staged(&self, args: &mut Vec<String>, dir: &Path) {
        self.map_subtitles_with_suffix(args, dir, STAGED_SUFFIX);
    }

    fn map_subtitles_with_suffix(&self, args: &mut Vec<String>, dir: &Path, suffix: &str) {
        for s in &self.subtitles {
            let muxer = if s.track.format == "vtt" {
                "webvtt"
            } else {
                "ass"
            };
            args.extend([
                "-map".into(),
                format!("0:{}", s.index),
                "-c:s".into(),
                "copy".into(),
                "-f".into(),
                muxer.into(),
                "-fs".into(),
                (MAX_SUBTITLE_BYTES + 1).to_string(),
                dir.join(format!("{}{suffix}", s.name))
                    .to_string_lossy()
                    .into_owned(),
            ]);
        }
    }

    pub async fn publish_fonts(
        &self,
        dir: &Path,
        base: &str,
    ) -> Result<(Vec<String>, Files), ConnectError> {
        let mut files = Files::new();
        let mut fonts = Vec::new();
        for &(index, size) in &self.fonts {
            let path = dir.join(format!("font-{index}.bin"));
            let (len, prefix) = inspect(&path).await?;
            if len != size {
                return Err(ConnectError::data_loss(
                    "malformed font attachment: truncated extraction",
                ));
            }
            let (ext, mime) = match &prefix[..4] {
                b"OTTO" => ("otf", "font/otf"),
                b"\x00\x01\x00\x00" | b"true" => ("ttf", "font/ttf"),
                b"ttcf" => ("ttc", "font/collection"),
                b"wOFF" => ("woff", "font/woff"),
                b"wOF2" => ("woff2", "font/woff2"),
                _ => {
                    return Err(ConnectError::data_loss(
                        "malformed font attachment: unsupported signature",
                    ));
                }
            };
            let name = format!("font-{index}.{ext}");
            fs::rename(&path, dir.join(&name))
                .await
                .map_err(|_| ConnectError::internal("failed to publish font"))?;
            fonts.push(format!("{base}/{name}"));
            files.insert(name, mime);
        }
        Ok((fonts, files))
    }

    pub fn prepare_subtitles(
        self,
        session_id: &str,
        base: &str,
        fonts: Vec<String>,
    ) -> (Vec<SubtitleTrack>, PendingSubtitles) {
        let mut tracks = Vec::new();
        let mut pending = Vec::new();
        for mut s in self.subtitles {
            let mime = if s.track.format == "vtt" {
                "text/vtt; charset=utf-8"
            } else {
                s.track.font_urls = fonts.clone();
                "text/x-ssa; charset=utf-8"
            };
            s.track.track_id = format!("{session_id}:{}", s.index);
            s.track.url = Some(format!("{base}/{}", s.name));
            pending.push((s.name, s.track.format.clone(), mime));
            tracks.push(s.track);
        }
        (tracks, PendingSubtitles(pending))
    }

    #[cfg(test)]
    pub async fn finish(
        self,
        dir: &Path,
        session_id: &str,
        base: &str,
    ) -> Result<(Vec<SubtitleTrack>, Files), ConnectError> {
        let (fonts, mut files) = self.publish_fonts(dir, base).await?;
        let (tracks, pending) = self.prepare_subtitles(session_id, base, fonts);
        files.extend(pending.validate_all(dir).await?);
        Ok((tracks, files))
    }
}

/// Extracted subtitle sidecars waiting for FFmpeg to flush final cues.
#[derive(Default)]
pub(crate) struct PendingSubtitles(Vec<(String, String, &'static str)>);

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
        Ok(files)
    }

    pub async fn cleanup_staged(&self, dir: &Path) {
        for (name, _, _) in &self.0 {
            let _ = fs::remove_file(dir.join(staged_name(name))).await;
        }
    }
}

fn staged_name(name: &str) -> String {
    format!("{name}{STAGED_SUFFIX}")
}

async fn validate_subtitle(path: &Path, format: &str) -> Result<(), ConnectError> {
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

pub(crate) fn is_font(s: &Stream) -> bool {
    s.codec_type == "attachment"
        && (matches!(
            s.codec_name.as_str(),
            "ttf" | "otf" | "ttc" | "woff" | "woff2"
        ) || matches!(
            s.tags.mimetype.to_ascii_lowercase().as_str(),
            "application/x-truetype-font"
                | "application/vnd.ms-opentype"
                | "application/x-font-ttf"
                | "application/x-font-otf"
                | "application/x-font-truetype"
                | "application/x-font-opentype"
                | "application/font-sfnt"
                | "application/font-woff"
                | "application/font-woff2"
                | "font/ttf"
                | "font/otf"
                | "font/collection"
                | "font/sfnt"
                | "font/woff"
                | "font/woff2"
        ))
}

async fn inspect(path: &Path) -> Result<(u64, [u8; 6]), ConnectError> {
    let error = |_| ConnectError::data_loss("missing or truncated extracted asset");
    let mut file = fs::File::open(path).await.map_err(error)?;
    let mut prefix = [0u8; 6];
    file.read_exact(&mut prefix).await.map_err(error)?;
    Ok((file.metadata().await.map_err(error)?.len(), prefix))
}

#[cfg(test)]
mod tests;
