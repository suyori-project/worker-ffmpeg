//! Upfront VOD HLS playlist synthesis, multi-audio RFC 8216 master playlist
//! generation, language/label normalization, and segment boundary calculation.
use std::collections::{HashMap, HashSet};

use suyori_contracts::suyori::common::v1::{ClientCapabilities, DeliveryMode};
use suyori_contracts::suyori::plugin::v1::MediaStreamDescriptor;

use crate::{DEFAULT_HLS_SEGMENT_SECS, plan::normalize_codec_name, probe::Probe};

/// Target VOD HLS segment duration in seconds (`4.0s`).
pub(crate) const HLS_TARGET_SEGMENT_SECS: f64 = DEFAULT_HLS_SEGMENT_SECS as f64;
/// Minimum trailing segment duration; shorter tails fold into the prior segment.
pub(crate) const MIN_FINAL_SEGMENT_SECS: f64 = 0.5;
/// Maximum sanitized character length for an RFC 8216 `NAME` label.
const MAX_TRACK_LABEL_CHARS: usize = 64;

/// Identifies a VOD HLS elementary or muxed stream within a session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum HlsStreamKind {
    /// Legacy single-playlist muxed video+audio output (0 or 1 audio tracks).
    Muxed,
    /// Video-only demuxed stream for multi-audio master playlists.
    Video,
    /// Audio-only demuxed stream for exposed audio track ordinal `0..N`.
    Audio(usize),
}

impl HlsStreamKind {
    /// Canonical published initialization segment filename (`init.mp4`, `init_v.mp4`, `init_a{k}.mp4`).
    pub(crate) fn init_filename(self) -> String {
        match self {
            Self::Muxed => "init.mp4".into(),
            Self::Video => "init_v.mp4".into(),
            Self::Audio(k) => format!("init_a{k}.mp4"),
        }
    }

    /// Generation-scoped initialization header filename passed to FFmpeg `-segment_header_filename`.
    ///
    /// For `Audio(k)`, every generation writes a generation-scoped file so canonical
    /// `init_a{k}.mp4` is only published once atomically and never overwritten mid-serve.
    pub(crate) fn gen_init_filename(self, generation: u64) -> String {
        match self {
            Self::Muxed if generation == 0 => "init.mp4".into(),
            Self::Muxed => format!("init_gen_{generation}.mp4"),
            Self::Video if generation == 0 => "init_v.mp4".into(),
            Self::Video => format!("init_v_gen_{generation}.mp4"),
            Self::Audio(k) => format!("init_a{k}_gen_{generation}.mp4"),
        }
    }

    /// Generation-scoped live playlist written by FFmpeg `-segment_list`.
    pub(crate) fn gen_playlist_filename(self, generation: u64) -> String {
        match self {
            Self::Muxed => format!("gen_{generation}.m3u8"),
            Self::Video => format!("gen_v_{generation}.m3u8"),
            Self::Audio(k) => format!("gen_a{k}_{generation}.m3u8"),
        }
    }

    /// Concrete finalized media segment filename for segment index `idx`.
    pub(crate) fn segment_filename(self, idx: usize) -> String {
        match self {
            Self::Muxed => format!("seg_{idx:05}.m4s"),
            Self::Video => format!("seg_v_{idx:05}.m4s"),
            Self::Audio(k) => format!("seg_a{k}_{idx:05}.m4s"),
        }
    }

    /// FFmpeg `-f segment` printf output pattern for this stream kind.
    pub(crate) fn segment_pattern(self) -> String {
        match self {
            Self::Muxed => "seg_%05d.m4s".into(),
            Self::Video => "seg_v_%05d.m4s".into(),
            Self::Audio(k) => format!("seg_a{k}_%05d.m4s"),
        }
    }

    /// HTTP `Content-Type` for media segments belonging to this stream kind.
    pub(crate) fn segment_mime(self) -> &'static str {
        match self {
            Self::Muxed | Self::Video => "video/iso.segment",
            Self::Audio(_) => "audio/iso.segment",
        }
    }

    /// Parse a segment index ONLY when `name` matches this exact stream kind.
    pub(crate) fn parse_segment_index(self, name: &str) -> Option<usize> {
        let (kind, idx) = Self::parse_segment_name(name)?;
        (kind == self).then_some(idx)
    }

    /// Parse any VOD HLS fMP4 segment filename into `(HlsStreamKind, segment_index)`.
    pub(crate) fn parse_segment_name(name: &str) -> Option<(Self, usize)> {
        let rest = name.strip_prefix("seg_")?.strip_suffix(".m4s")?;
        if let Some(num) = rest.strip_prefix("v_") {
            return Some((Self::Video, parse_segment_digits(num)?));
        }
        if let Some(after_a) = rest.strip_prefix('a') {
            let (trk, num) = after_a.split_once('_')?;
            let track_idx = parse_canonical_ordinal(trk)?;
            return Some((Self::Audio(track_idx), parse_segment_digits(num)?));
        }
        Some((Self::Muxed, parse_segment_digits(rest)?))
    }

    /// Parse `audio_{k}.m3u8` into track ordinal `k`.
    pub(crate) fn parse_audio_playlist_name(name: &str) -> Option<usize> {
        let trk = name.strip_prefix("audio_")?.strip_suffix(".m3u8")?;
        parse_canonical_ordinal(trk)
    }

    /// Parse `init_a{k}.mp4` into track ordinal `k`.
    pub(crate) fn parse_audio_init_name(name: &str) -> Option<usize> {
        let trk = name.strip_prefix("init_a")?.strip_suffix(".mp4")?;
        parse_canonical_ordinal(trk)
    }
}

fn parse_segment_digits(raw: &str) -> Option<usize> {
    if raw.is_empty() || raw.len() > 10 || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<usize>().ok()
}

fn parse_canonical_ordinal(raw: &str) -> Option<usize> {
    let val = parse_segment_digits(raw)?;
    (raw == val.to_string()).then_some(val)
}

/// Metadata describing one exposed audio rendition in an RFC 8216 master playlist.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HlsAudioTrackSpec {
    /// Exposed audio track index (`0..N`), used in `audio_{ordinal}.m3u8` / `init_a{ordinal}.mp4`.
    pub ordinal: usize,
    /// Original container audio stream ordinal for FFmpeg `-map 0:a:{source_audio_ordinal}`.
    pub source_audio_ordinal: usize,
    /// Normalized BCP-47 / ISO-639-1 language tag (e.g. `ja`, `en`, `pt-BR`, `zh-Hans`).
    pub language: Option<String>,
    /// Human-readable, M3U8-safe, strictly unique rendition `NAME` within `GROUP-ID="audio"`.
    pub name: String,
    /// Effective output channel count (`0` if unknown).
    pub channels: u32,
    /// Whether this rendition carries `DEFAULT=YES` (exactly one track per playlist).
    pub is_default: bool,
}

/// Normalize a raw container audio language tag into a clean BCP-47 / ISO-639-1
/// value suitable for RFC 8216 `LANGUAGE="..."`.
///
/// Drops undetermined/special codes (`und`, `mul`, `zxx`), empty tags, control
/// characters, and non-BCP-47 values. Preserves valid script/region subtags
/// (`pt-BR`, `zh-Hans`, `zh-Hant-TW`, `es-419`).
pub(crate) fn normalize_hls_language(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return None;
    }
    let mut parts = trimmed.split(['-', '_']);
    let primary_raw = parts.next()?.trim();
    if !(2..=3).contains(&primary_raw.len())
        || !primary_raw.bytes().all(|b| b.is_ascii_alphabetic())
    {
        return None;
    }
    let primary_lower = primary_raw.to_ascii_lowercase();
    if matches!(primary_lower.as_str(), "und" | "mul" | "zxx") {
        return None;
    }
    let primary = map_iso639_2_to_1(&primary_lower);
    let mut out = String::from(primary);

    for subtag in parts {
        if subtag.is_empty()
            || subtag.len() > 8
            || !subtag.bytes().all(|b| b.is_ascii_alphanumeric())
        {
            return None;
        }
        out.push('-');
        if subtag.len() == 2 && subtag.bytes().all(|b| b.is_ascii_alphabetic()) {
            // ISO 3166-1 alpha-2 region subtag: uppercase (`BR`, `US`, `TW`).
            out.push_str(&subtag.to_ascii_uppercase());
        } else if subtag.len() == 4 && subtag.bytes().all(|b| b.is_ascii_alphabetic()) {
            // ISO 15924 script subtag: Titlecase (`Hans`, `Hant`).
            let lower = subtag.to_ascii_lowercase();
            let mut chars = lower.chars();
            if let Some(first) = chars.next() {
                out.push(first.to_ascii_uppercase());
                out.push_str(chars.as_str());
            }
        } else {
            out.push_str(&subtag.to_ascii_lowercase());
        }
    }
    Some(out)
}

fn map_iso639_2_to_1(code: &str) -> &str {
    match code {
        "jpn" => "ja",
        "eng" => "en",
        "ger" | "deu" => "de",
        "fre" | "fra" => "fr",
        "spa" => "es",
        "por" => "pt",
        "kor" => "ko",
        "chi" | "zho" => "zh",
        "ita" => "it",
        "rus" => "ru",
        "tur" => "tr",
        "ara" => "ar",
        "hin" => "hi",
        "pol" => "pl",
        "dut" | "nld" => "nl",
        "swe" => "sv",
        "nor" | "nob" | "nno" => "no",
        "dan" => "da",
        "fin" => "fi",
        "cze" | "ces" => "cs",
        "hun" => "hu",
        "rum" | "ron" => "ro",
        "gre" | "ell" => "el",
        "heb" => "he",
        "tha" => "th",
        "vie" => "vi",
        "ind" => "id",
        "ukr" => "uk",
        "may" | "msa" => "ms",
        other => other,
    }
}

fn display_language_name(tag: &str) -> Option<&'static str> {
    let primary = tag.split('-').next().unwrap_or(tag);
    match primary {
        "ja" => Some("Japanese"),
        "en" => Some("English"),
        "de" => Some("German"),
        "fr" => Some("French"),
        "es" => Some("Spanish"),
        "pt" => Some("Portuguese"),
        "ko" => Some("Korean"),
        "zh" => Some("Chinese"),
        "it" => Some("Italian"),
        "ru" => Some("Russian"),
        "tr" => Some("Turkish"),
        "ar" => Some("Arabic"),
        "hi" => Some("Hindi"),
        "pl" => Some("Polish"),
        "nl" => Some("Dutch"),
        "sv" => Some("Swedish"),
        "no" => Some("Norwegian"),
        "da" => Some("Danish"),
        "fi" => Some("Finnish"),
        "cs" => Some("Czech"),
        "hu" => Some("Hungarian"),
        "ro" => Some("Romanian"),
        "el" => Some("Greek"),
        "he" => Some("Hebrew"),
        "th" => Some("Thai"),
        "vi" => Some("Vietnamese"),
        "id" => Some("Indonesian"),
        "uk" => Some("Ukrainian"),
        "ms" => Some("Malay"),
        _ => None,
    }
}

fn sanitize_m3u8_label(raw: &str) -> Option<String> {
    let mut cleaned = String::with_capacity(raw.len().min(MAX_TRACK_LABEL_CHARS));
    let mut prev_space = true;
    for ch in raw.chars() {
        if ch == '"' {
            continue;
        }
        if ch.is_control() || ch == ',' || ch.is_whitespace() {
            if !prev_space {
                cleaned.push(' ');
                prev_space = true;
            }
            continue;
        }
        cleaned.push(ch);
        prev_space = false;
        if cleaned.chars().count() >= MAX_TRACK_LABEL_CHARS {
            break;
        }
    }
    let trimmed = cleaned.trim().to_owned();
    (!trimmed.is_empty()).then_some(trimmed)
}

fn channels_layout_label(channels: u32) -> Option<String> {
    match channels {
        0 => None,
        1 => Some("1.0".into()),
        2 => Some("2.0".into()),
        6 => Some("5.1".into()),
        8 => Some("7.1".into()),
        n => Some(format!("{n}ch")),
    }
}

/// Build RFC 8216 audio track specs for a multi-audio VOD HLS session.
///
/// Returns an empty `Vec` when fewer than 2 exposed audio tracks apply,
/// preserving the single-playlist muxed HLS path for 0 or 1 audio tracks.
pub(crate) fn plan_hls_audio_tracks(
    input: &Probe,
    mode: DeliveryMode,
    media: &MediaStreamDescriptor,
    client: &ClientCapabilities,
) -> Vec<HlsAudioTrackSpec> {
    let copy_audio = mode == DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX;
    let primary_codec = normalize_codec_name(&media.audio_codec);

    let exposed: Vec<(usize, &crate::probe::Stream)> = input
        .audio_tracks_with_source_ordinal()
        .into_iter()
        .filter(|(_, s)| {
            if !copy_audio {
                return true;
            }
            normalize_codec_name(&s.codec_name) == primary_codec
                && (client.max_audio_channels == 0 || s.channels <= client.max_audio_channels)
        })
        .collect();

    if exposed.len() < 2 {
        return Vec::new();
    }

    let default_pos = exposed
        .iter()
        .position(|(_, s)| s.disposition.default != 0)
        .unwrap_or(0);

    let mut drafts: Vec<(usize, usize, Option<String>, String, u32, bool)> =
        Vec::with_capacity(exposed.len());
    for (ordinal, &(source_audio_ordinal, stream)) in exposed.iter().enumerate() {
        let language = normalize_hls_language(&stream.tags.language);
        let channels = if !copy_audio && (1..=2).contains(&client.max_audio_channels) {
            if stream.channels > 0 {
                stream.channels.min(client.max_audio_channels)
            } else {
                client.max_audio_channels
            }
        } else {
            stream.channels
        };
        let lang_display = language.as_deref().map(|tag| {
            display_language_name(tag)
                .map(str::to_owned)
                .unwrap_or_else(|| tag.to_uppercase())
        });
        let clean_title = sanitize_m3u8_label(&stream.tags.title);
        let base_name = match (lang_display, clean_title) {
            (Some(lang), Some(title)) => {
                if title
                    .to_ascii_lowercase()
                    .contains(&lang.to_ascii_lowercase())
                {
                    title
                } else {
                    format!("{lang} · {title}")
                }
            }
            (Some(lang), None) => lang,
            (None, Some(title)) => title,
            (None, None) => format!("Audio {}", ordinal + 1),
        };
        drafts.push((
            ordinal,
            source_audio_ordinal,
            language,
            base_name,
            channels,
            ordinal == default_pos,
        ));
    }

    // Count duplicate base names and detect whether channel layout disambiguates them.
    let mut name_counts: HashMap<String, usize> = HashMap::new();
    let mut name_channel_sets: HashMap<String, HashSet<u32>> = HashMap::new();
    for (_, _, _, base_name, channels, _) in &drafts {
        *name_counts.entry(base_name.clone()).or_insert(0) += 1;
        if *channels > 0 {
            name_channel_sets
                .entry(base_name.clone())
                .or_default()
                .insert(*channels);
        }
    }

    let mut used_names: HashSet<String> = HashSet::with_capacity(drafts.len());
    let mut specs = Vec::with_capacity(drafts.len());
    for (ordinal, source_audio_ordinal, language, base_name, channels, is_default) in drafts {
        let mut candidate = base_name.clone();
        if name_counts.get(&base_name).copied().unwrap_or(0) > 1
            && name_channel_sets
                .get(&base_name)
                .is_some_and(|set| set.len() > 1)
            && let Some(layout) = channels_layout_label(channels)
            && !candidate.contains(&layout)
        {
            candidate = format!("{candidate} {layout}");
        }
        let final_name = if used_names.insert(candidate.clone()) {
            candidate
        } else {
            let mut suffix = 2usize;
            loop {
                let disambiguated = format!("{candidate} ({suffix})");
                if used_names.insert(disambiguated.clone()) {
                    break disambiguated;
                }
                suffix += 1;
            }
        };
        specs.push(HlsAudioTrackSpec {
            ordinal,
            source_audio_ordinal,
            language,
            name: final_name,
            channels,
            is_default,
        });
    }
    specs
}

/// Estimate `#EXT-X-STREAM-INF:BANDWIDTH` in bits/sec for an HLS master playlist.
pub(crate) fn estimate_hls_bandwidth(
    mode: DeliveryMode,
    max_video_bitrate_kbps: Option<u32>,
    source_bitrate_bps: Option<u64>,
    height: u32,
) -> u64 {
    if mode == DeliveryMode::DELIVERY_MODE_VIDEO_TRANSCODE
        && let Some(kbps) = max_video_bitrate_kbps.filter(|&k| k > 0)
    {
        return u64::from(kbps).saturating_mul(1000).saturating_add(192_000);
    }
    if let Some(bps) = source_bitrate_bps.filter(|&b| b > 0) {
        return bps.clamp(500_000, 100_000_000);
    }
    match height {
        h if h >= 2160 => 20_000_000,
        h if h >= 1080 => 8_000_000,
        h if h >= 720 => 4_000_000,
        _ => 2_000_000,
    }
}

/// Render an RFC 8216 multi-audio Master Playlist (`index.m3u8`) pairing
/// `video.m3u8` with `audio_{k}.m3u8` renditions in `GROUP-ID="audio"`.
///
/// Intentionally omits `CODECS` so MSE/`hls.js` derives exact codec/profile
/// boxes directly from `init_v.mp4` and `init_a{k}.mp4`.
pub(crate) fn render_master_playlist(
    tracks: &[HlsAudioTrackSpec],
    width: u32,
    height: u32,
    bandwidth: u64,
) -> String {
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    for track in tracks {
        out.push_str("#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"");
        out.push_str(&track.name);
        out.push('"');
        if let Some(lang) = &track.language {
            out.push_str(",LANGUAGE=\"");
            out.push_str(lang);
            out.push('"');
        }
        if track.channels > 0 {
            out.push_str(&format!(",CHANNELS=\"{}\"", track.channels));
        }
        let default_val = if track.is_default { "YES" } else { "NO" };
        out.push_str(&format!(
            ",DEFAULT={default_val},AUTOSELECT=YES,URI=\"audio_{}.m3u8\"\n",
            track.ordinal
        ));
    }
    out.push_str(&format!("#EXT-X-STREAM-INF:BANDWIDTH={}", bandwidth.max(1)));
    if width > 0 && height > 0 {
        out.push_str(&format!(",RESOLUTION={width}x{height}"));
    }
    out.push_str(",AUDIO=\"audio\"\nvideo.m3u8\n");
    out
}

/// Immutable upfront VOD HLS playlist covering the full episode timeline.
#[derive(Debug, Clone)]
pub(crate) struct VodPlaylist {
    /// Segment boundaries `[s_0, s_1, ..., s_N]` where `s_0 = 0.0` and `s_N = duration`.
    boundaries: Vec<f64>,
    /// Sorted deduplicated source keyframes (empty for uniform fallback).
    all_keyframes: Vec<f64>,
    target_duration: u32,
    m3u8: String,
}

impl VodPlaylist {
    /// Build a uniform `target_secs` grid for `VideoTranscode` (or fallback).
    pub(crate) fn uniform(duration: f64, target_secs: f64) -> Self {
        let total = sanitize_duration(duration);
        let step = if target_secs.is_finite() && target_secs >= 1.0 {
            target_secs
        } else {
            HLS_TARGET_SEGMENT_SECS
        };
        let mut boundaries = vec![0.0];
        let mut cursor = step;
        while cursor < total {
            if total - cursor < MIN_FINAL_SEGMENT_SECS {
                break;
            }
            boundaries.push(cursor);
            cursor += step;
        }
        boundaries.push(total);
        Self::from_boundaries(boundaries, Vec::new())
    }

    /// Greedily group sorted source video keyframes into `~target_secs` segments.
    pub(crate) fn from_keyframes(duration: f64, keyframes: &[f64], target_secs: f64) -> Self {
        let total = sanitize_duration(duration);
        let step = if target_secs.is_finite() && target_secs >= 1.0 {
            target_secs
        } else {
            HLS_TARGET_SEGMENT_SECS
        };
        let mut sorted: Vec<f64> = keyframes
            .iter()
            .copied()
            .filter(|t| t.is_finite() && *t > 0.0 && *t < total)
            .collect();
        sorted.sort_by(f64::total_cmp);
        sorted.dedup_by(|a, b| (*a - *b).abs() < 1e-4);

        if sorted.is_empty() {
            return Self::uniform(total, step);
        }

        let mut boundaries = vec![0.0];
        let mut seg_start = 0.0;
        for &kf in &sorted {
            if kf - seg_start >= step && total - kf >= MIN_FINAL_SEGMENT_SECS {
                boundaries.push(kf);
                seg_start = kf;
            }
        }
        boundaries.push(total);
        Self::from_boundaries(boundaries, sorted)
    }

    fn from_boundaries(boundaries: Vec<f64>, all_keyframes: Vec<f64>) -> Self {
        let mut max_dur = 1.0f64;
        for pair in boundaries.windows(2) {
            let dur = (pair[1] - pair[0]).max(0.001);
            if dur > max_dur {
                max_dur = dur;
            }
        }
        let target_duration = (max_dur.ceil() as u32).max(1);
        let m3u8 = render_media_playlist_inner(&boundaries, target_duration, HlsStreamKind::Muxed);
        Self {
            boundaries,
            all_keyframes,
            target_duration,
            m3u8,
        }
    }

    /// Render a VOD media playlist (`video.m3u8`, `audio_{k}.m3u8`, or muxed `index.m3u8`)
    /// sharing this playlist's exact segment boundaries and target duration.
    pub(crate) fn render_media_playlist(&self, kind: HlsStreamKind) -> String {
        render_media_playlist_inner(&self.boundaries, self.target_duration, kind)
    }

    pub(crate) fn segment_count(&self) -> usize {
        self.boundaries.len().saturating_sub(1)
    }

    pub(crate) fn segment_start(&self, idx: usize) -> Option<f64> {
        (idx < self.segment_count()).then(|| self.boundaries[idx])
    }

    pub(crate) fn segment_duration(&self, idx: usize) -> Option<f64> {
        (idx < self.segment_count())
            .then(|| (self.boundaries[idx + 1] - self.boundaries[idx]).max(0.0))
    }

    /// Safe intra-GOP seek target for `-noaccurate_seek -ss` so Matroska/MP4
    /// stream-copy seeks always land on the exact keyframe at `boundaries[idx]`
    /// despite B-frame reorder delay (`bf=3..8`).
    pub(crate) fn segment_seek_target(&self, idx: usize) -> f64 {
        if idx == 0 || idx >= self.segment_count() {
            return 0.0;
        }
        let spos = self.boundaries[idx];
        let next_kf = self
            .all_keyframes
            .iter()
            .copied()
            .find(|&k| k > spos + 0.05)
            .unwrap_or_else(|| self.boundaries.get(idx + 1).copied().unwrap_or(spos + 1.0));
        let gap = (next_kf - spos).max(0.0);
        spos + 0.5_f64.min(gap * 0.5)
    }

    /// Internal segment split offsets relative to `boundaries[start_idx]` for
    /// FFmpeg >= 6.0 `-f segment -segment_times`. Empty when starting on the final segment.
    pub(crate) fn relative_split_times(&self, start_idx: usize) -> Vec<f64> {
        let count = self.segment_count();
        if start_idx.saturating_add(1) >= count {
            return Vec::new();
        }
        let origin = self.boundaries[start_idx];
        self.boundaries[start_idx + 1..count]
            .iter()
            .map(|&b| (b - origin).max(0.0))
            .collect()
    }

    /// Absolute internal segment split timestamps (`boundaries[start_idx + 1..count]`)
    /// for FFmpeg < 6.0 `-f segment -segment_times`, which compares split points
    /// directly against packet PTS without subtracting the reference stream's first PTS.
    /// Empty when starting on the final segment.
    pub(crate) fn absolute_split_times(&self, start_idx: usize) -> Vec<f64> {
        let count = self.segment_count();
        if start_idx.saturating_add(1) >= count {
            return Vec::new();
        }
        self.boundaries[start_idx + 1..count].to_vec()
    }

    pub(crate) fn segment_for_position(&self, pos_secs: f64) -> usize {
        let count = self.segment_count();
        if count <= 1 || !pos_secs.is_finite() || pos_secs <= 0.0 {
            return 0;
        }
        let mut chosen = 0usize;
        for (idx, &boundary) in self.boundaries.iter().enumerate().take(count) {
            if boundary <= pos_secs + 1e-6 {
                chosen = idx;
            } else {
                break;
            }
        }
        chosen.min(count - 1)
    }

    pub(crate) fn m3u8(&self) -> &str {
        &self.m3u8
    }

    #[cfg(test)]
    pub(crate) fn boundaries(&self) -> &[f64] {
        &self.boundaries
    }

    #[cfg(test)]
    pub(crate) fn target_duration(&self) -> u32 {
        self.target_duration
    }
}

fn render_media_playlist_inner(
    boundaries: &[f64],
    target_duration: u32,
    kind: HlsStreamKind,
) -> String {
    let init_uri = kind.init_filename();
    let mut m3u8 = format!(
        "#EXTM3U\n\
         #EXT-X-VERSION:7\n\
         #EXT-X-TARGETDURATION:{target_duration}\n\
         #EXT-X-MEDIA-SEQUENCE:0\n\
         #EXT-X-PLAYLIST-TYPE:VOD\n\
         #EXT-X-INDEPENDENT-SEGMENTS\n\
         #EXT-X-MAP:URI=\"{init_uri}\"\n"
    );
    for (idx, pair) in boundaries.windows(2).enumerate() {
        let dur = (pair[1] - pair[0]).max(0.001);
        let seg = kind.segment_filename(idx);
        m3u8.push_str(&format!("#EXTINF:{dur:.6},\n{seg}\n"));
    }
    m3u8.push_str("#EXT-X-ENDLIST\n");
    m3u8
}

fn sanitize_duration(duration: f64) -> f64 {
    if duration.is_finite() && duration > 0.0 {
        duration
    } else {
        HLS_TARGET_SEGMENT_SECS
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn uniform_grid_folds_tiny_tail_and_renders_complete_vod_playlist() {
        assert_eq!(HLS_TARGET_SEGMENT_SECS, 4.0);
        let folded = VodPlaylist::uniform(8.2, HLS_TARGET_SEGMENT_SECS);
        assert_eq!(folded.boundaries(), &[0.0, 4.0, 8.2]);
        assert_eq!(folded.segment_count(), 2);
        assert_eq!(folded.target_duration(), 5);
        assert!(folded.m3u8().contains("#EXT-X-VERSION:7"));
        assert!(folded.m3u8().contains("#EXT-X-PLAYLIST-TYPE:VOD"));
        assert!(folded.m3u8().contains("#EXT-X-INDEPENDENT-SEGMENTS"));
        assert!(folded.m3u8().contains("#EXT-X-MAP:URI=\"init.mp4\""));
        assert!(folded.m3u8().contains("#EXTINF:4.000000,\nseg_00000.m4s\n"));
        assert!(folded.m3u8().contains("#EXTINF:4.200000,\nseg_00001.m4s\n"));
        assert!(folded.m3u8().ends_with("#EXT-X-ENDLIST\n"));

        let video_m3u8 = folded.render_media_playlist(HlsStreamKind::Video);
        assert!(video_m3u8.contains("#EXT-X-MAP:URI=\"init_v.mp4\""));
        assert!(video_m3u8.contains("#EXTINF:4.000000,\nseg_v_00000.m4s\n"));
        assert!(video_m3u8.contains("#EXTINF:4.200000,\nseg_v_00001.m4s\n"));

        let audio_m3u8 = folded.render_media_playlist(HlsStreamKind::Audio(1));
        assert!(audio_m3u8.contains("#EXT-X-MAP:URI=\"init_a1.mp4\""));
        assert!(audio_m3u8.contains("#EXTINF:4.000000,\nseg_a1_00000.m4s\n"));
        assert!(audio_m3u8.contains("#EXTINF:4.200000,\nseg_a1_00001.m4s\n"));

        let kept = VodPlaylist::uniform(8.5, HLS_TARGET_SEGMENT_SECS);
        assert_eq!(kept.boundaries(), &[0.0, 4.0, 8.0, 8.5]);
        assert_eq!(kept.segment_count(), 3);

        let short = VodPlaylist::uniform(3.25, HLS_TARGET_SEGMENT_SECS);
        assert_eq!(short.boundaries(), &[0.0, 3.25]);
        assert_eq!(short.segment_count(), 1);
    }

    #[test]
    fn greedy_keyframe_grouping_aligns_boundaries_and_clamps_resume_position() {
        let keyframes = [0.0, 2.5, 5.0, 7.5, 10.0, 14.0, 19.5, 24.0, 29.8];
        let playlist = VodPlaylist::from_keyframes(30.0, &keyframes, HLS_TARGET_SEGMENT_SECS);
        assert_eq!(
            playlist.boundaries(),
            &[0.0, 5.0, 10.0, 14.0, 19.5, 24.0, 30.0]
        );
        assert_eq!(playlist.target_duration(), 6);
        assert_eq!(playlist.segment_for_position(0.0), 0);
        assert_eq!(playlist.segment_for_position(4.9), 0);
        assert_eq!(playlist.segment_for_position(5.0), 1);
        assert_eq!(playlist.segment_for_position(15.0), 3);
        assert_eq!(playlist.segment_for_position(999.0), 5);

        assert_eq!(playlist.segment_seek_target(0), 0.0);
        assert!((playlist.segment_seek_target(1) - 5.5).abs() < 1e-6);
        assert!((playlist.segment_seek_target(3) - 14.5).abs() < 1e-6);
        let tight =
            VodPlaylist::from_keyframes(20.0, &[0.0, 4.0, 4.4, 8.5], HLS_TARGET_SEGMENT_SECS);
        assert_eq!(tight.boundaries(), &[0.0, 4.0, 8.5, 20.0]);
        assert!((tight.segment_seek_target(1) - 4.2).abs() < 1e-6);

        assert_eq!(
            playlist.relative_split_times(0),
            vec![5.0, 10.0, 14.0, 19.5, 24.0]
        );
        assert_eq!(playlist.relative_split_times(1), vec![5.0, 9.0, 14.5, 19.0]);
        assert_eq!(playlist.relative_split_times(2), vec![4.0, 9.5, 14.0]);
        assert!(playlist.relative_split_times(5).is_empty());
        assert!(playlist.relative_split_times(usize::MAX).is_empty());

        assert_eq!(
            playlist.absolute_split_times(0),
            vec![5.0, 10.0, 14.0, 19.5, 24.0]
        );
        assert_eq!(
            playlist.absolute_split_times(1),
            vec![10.0, 14.0, 19.5, 24.0]
        );
        assert_eq!(playlist.absolute_split_times(2), vec![14.0, 19.5, 24.0]);
        assert!(playlist.absolute_split_times(5).is_empty());
        assert!(playlist.absolute_split_times(usize::MAX).is_empty());
    }

    #[test]
    fn stream_kind_filenames_and_parsers_isolate_muxed_video_and_audio() {
        assert_eq!(HlsStreamKind::Muxed.init_filename(), "init.mp4");
        assert_eq!(HlsStreamKind::Video.init_filename(), "init_v.mp4");
        assert_eq!(HlsStreamKind::Audio(2).init_filename(), "init_a2.mp4");

        assert_eq!(HlsStreamKind::Muxed.gen_init_filename(0), "init.mp4");
        assert_eq!(HlsStreamKind::Muxed.gen_init_filename(3), "init_gen_3.mp4");
        assert_eq!(HlsStreamKind::Video.gen_init_filename(0), "init_v.mp4");
        assert_eq!(
            HlsStreamKind::Video.gen_init_filename(2),
            "init_v_gen_2.mp4"
        );
        assert_eq!(
            HlsStreamKind::Audio(0).gen_init_filename(1),
            "init_a0_gen_1.mp4"
        );

        assert_eq!(
            HlsStreamKind::parse_segment_name("seg_00004.m4s"),
            Some((HlsStreamKind::Muxed, 4))
        );
        assert_eq!(
            HlsStreamKind::parse_segment_name("seg_v_00012.m4s"),
            Some((HlsStreamKind::Video, 12))
        );
        assert_eq!(
            HlsStreamKind::parse_segment_name("seg_a3_00007.m4s"),
            Some((HlsStreamKind::Audio(3), 7))
        );
        // Reject malformed or non-canonical track ordinals.
        assert_eq!(HlsStreamKind::parse_segment_name("seg_a01_00000.m4s"), None);
        assert_eq!(HlsStreamKind::parse_segment_name("seg_x_00000.m4s"), None);
        assert_eq!(
            HlsStreamKind::Video.parse_segment_index("seg_a0_00000.m4s"),
            None
        );
        assert_eq!(
            HlsStreamKind::Audio(0).parse_segment_index("seg_a1_00000.m4s"),
            None
        );
        assert_eq!(
            HlsStreamKind::Audio(0).parse_segment_index("seg_v_00000.m4s"),
            None
        );
        assert_eq!(
            HlsStreamKind::parse_audio_playlist_name("audio_0.m3u8"),
            Some(0)
        );
        assert_eq!(
            HlsStreamKind::parse_audio_playlist_name("audio_12.m3u8"),
            Some(12)
        );
        assert_eq!(
            HlsStreamKind::parse_audio_playlist_name("audio_01.m3u8"),
            None
        );
        assert_eq!(HlsStreamKind::parse_audio_init_name("init_a0.mp4"), Some(0));
        assert_eq!(
            HlsStreamKind::parse_audio_init_name("init_a15.mp4"),
            Some(15)
        );
        assert_eq!(HlsStreamKind::parse_audio_init_name("init_a00.mp4"), None);
    }

    #[test]
    fn normalizes_iso639_2_and_bcp47_languages_and_drops_invalid_values() {
        for (raw, expected) in [
            ("jpn", Some("ja")),
            ("JPN", Some("ja")),
            ("eng", Some("en")),
            ("ger", Some("de")),
            ("deu", Some("de")),
            ("fre", Some("fr")),
            ("fra", Some("fr")),
            ("spa", Some("es")),
            ("por", Some("pt")),
            ("kor", Some("ko")),
            ("chi", Some("zh")),
            ("zho", Some("zh")),
            ("ita", Some("it")),
            ("rus", Some("ru")),
            ("tur", Some("tr")),
            ("ara", Some("ar")),
            ("hin", Some("hi")),
            ("pol", Some("pl")),
            ("dut", Some("nl")),
            ("nld", Some("nl")),
            ("swe", Some("sv")),
            ("nor", Some("no")),
            ("nob", Some("no")),
            ("nno", Some("no")),
            ("dan", Some("da")),
            ("fin", Some("fi")),
            ("cze", Some("cs")),
            ("ces", Some("cs")),
            ("hun", Some("hu")),
            ("rum", Some("ro")),
            ("ron", Some("ro")),
            ("gre", Some("el")),
            ("ell", Some("el")),
            ("heb", Some("he")),
            ("tha", Some("th")),
            ("vie", Some("vi")),
            ("ind", Some("id")),
            ("ukr", Some("uk")),
            ("may", Some("ms")),
            ("msa", Some("ms")),
            ("pt-BR", Some("pt-BR")),
            ("por_br", Some("pt-BR")),
            ("zh-Hans", Some("zh-Hans")),
            ("zho-hant-tw", Some("zh-Hant-TW")),
            ("es-419", Some("es-419")),
            ("und", None),
            ("UND", None),
            ("mul", None),
            ("zxx", None),
            ("", None),
            ("   ", None),
            ("en\nbad", None),
            ("en\"quote", None),
            ("123", None),
        ] {
            assert_eq!(
                normalize_hls_language(raw).as_deref(),
                expected,
                "raw={raw:?}"
            );
        }
    }

    #[test]
    fn plans_unique_sanitized_audio_names_single_default_and_master_playlist() {
        let probe: Probe = serde_json::from_value(json!({
            "format": {"duration": "120.0", "format_name": "matroska,webm"},
            "streams": [
                {"index": 0, "codec_type": "video", "codec_name": "hevc", "width": 1920, "height": 1080, "pix_fmt": "yuv420p10le"},
                {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 6, "tags": {"language": "eng", "title": ""}},
                {"index": 2, "codec_type": "audio", "codec_name": "aac", "channels": 2, "disposition": {"default": 1}, "tags": {"language": "jpn", "title": "Original, \"Stereo\"\n"}},
                {"index": 3, "codec_type": "audio", "codec_name": "aac", "channels": 2, "tags": {"language": "eng", "title": ""}},
                {"index": 4, "codec_type": "audio", "codec_name": "aac", "channels": 2, "tags": {"language": "eng", "title": "English Dub"}},
                {"index": 5, "codec_type": "audio", "codec_name": "aac", "channels": 2, "tags": {"language": "eng", "title": "English Dub"}}
            ]
        }))
        .unwrap();
        let media = probe.describe().unwrap();
        let client = ClientCapabilities {
            max_audio_channels: 0,
            ..Default::default()
        };
        let specs = plan_hls_audio_tracks(
            &probe,
            DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            &media,
            &client,
        );
        assert_eq!(specs.len(), 5);
        assert_eq!(specs[0].name, "English 5.1");
        assert_eq!(specs[0].language.as_deref(), Some("en"));
        assert_eq!(specs[0].channels, 6);
        assert!(!specs[0].is_default);

        assert_eq!(specs[1].name, "Japanese · Original Stereo");
        assert_eq!(specs[1].language.as_deref(), Some("ja"));
        assert!(specs[1].is_default);

        assert_eq!(specs[2].name, "English 2.0");
        assert_eq!(specs[3].name, "English Dub");
        assert_eq!(specs[4].name, "English Dub (2)");

        // Exactly one DEFAULT=YES and strictly unique names.
        assert_eq!(specs.iter().filter(|s| s.is_default).count(), 1);
        let unique: HashSet<&str> = specs.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(unique.len(), specs.len());

        let master = render_master_playlist(&specs, 1920, 1080, 8_000_000);
        assert!(master.starts_with("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n"));
        assert!(master.contains(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"English 5.1\",LANGUAGE=\"en\",CHANNELS=\"6\",DEFAULT=NO,AUTOSELECT=YES,URI=\"audio_0.m3u8\""
        ));
        assert!(master.contains(
            "#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"audio\",NAME=\"Japanese · Original Stereo\",LANGUAGE=\"ja\",CHANNELS=\"2\",DEFAULT=YES,AUTOSELECT=YES,URI=\"audio_1.m3u8\""
        ));
        assert!(master.contains(
            "#EXT-X-STREAM-INF:BANDWIDTH=8000000,RESOLUTION=1920x1080,AUDIO=\"audio\"\nvideo.m3u8\n"
        ));
        assert!(!master.contains("CODECS="));
    }

    #[test]
    fn lossless_policy_filters_non_copyable_tracks_and_preserves_source_ordinals() {
        let probe: Probe = serde_json::from_value(json!({
            "format": {"duration": "60.0", "format_name": "matroska,webm"},
            "streams": [
                {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1280, "height": 720, "pix_fmt": "yuv420p"},
                {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2, "tags": {"language": "eng"}},
                {"index": 2, "codec_type": "audio", "codec_name": "opus", "channels": 2, "tags": {"language": "fra"}},
                {"index": 3, "codec_type": "audio", "codec_name": "aac", "channels": 2, "tags": {"language": "jpn"}}
            ]
        }))
        .unwrap();
        let media = probe.describe().unwrap();
        let client = ClientCapabilities {
            max_audio_channels: 2,
            ..Default::default()
        };

        // Strict lossless exposes only the two AAC tracks with accurate source ordinals (0 and 2).
        let remux = plan_hls_audio_tracks(
            &probe,
            DeliveryMode::DELIVERY_MODE_LOSSLESS_REMUX,
            &media,
            &client,
        );
        assert_eq!(remux.len(), 2);
        assert_eq!((remux[0].ordinal, remux[0].source_audio_ordinal), (0, 0));
        assert_eq!((remux[1].ordinal, remux[1].source_audio_ordinal), (1, 2));
        assert!(remux[0].is_default);
        assert!(!remux[1].is_default);

        // Audio transcode exposes all 3 tracks uniformly.
        let transcode = plan_hls_audio_tracks(
            &probe,
            DeliveryMode::DELIVERY_MODE_AUDIO_TRANSCODE,
            &media,
            &client,
        );
        assert_eq!(transcode.len(), 3);
        assert_eq!(
            transcode
                .iter()
                .map(|t| (t.ordinal, t.source_audio_ordinal))
                .collect::<Vec<_>>(),
            vec![(0, 0), (1, 1), (2, 2)]
        );
    }
}
