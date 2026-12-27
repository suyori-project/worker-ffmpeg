//! Pure-Rust ISO-BMFF (`fMP4`) initialization and media segment validation.
//!
//! Validates finalized `.m4s` segments with zero subprocess overhead by seeking
//! top-level boxes (`moof`/`mdat` bounds) without loading `mdat` payload bytes
//! into memory, verifying non-zero `trun` sample counts and optional video or
//! audio fragment duration against `init*.mp4`.
use std::collections::HashMap;
use std::io::{Cursor, Read, Seek, SeekFrom};
use std::path::Path;

/// Safety cap for reading `init*.mp4` into memory (4 MiB).
const MAX_INIT_BYTES: u64 = 4 << 20;
/// Safety cap for reading a single `moof` metadata box into memory (16 MiB).
const MAX_MOOF_BYTES: u64 = 16 << 20;
/// Maximum top-level boxes inspected per file to guard against adversarial inputs.
const MAX_TOP_LEVEL_BOXES: usize = 4096;
/// Expected segment duration threshold above which premature-EOF truncation checks apply.
pub(crate) const PREMATURE_TRUNCATION_MIN_EXPECTED_SECS: f64 = 1.5;
/// Minimum fraction of expected segment duration required for the trailing
/// segment of a prematurely-exited runner.
pub(crate) const PREMATURE_TRUNCATION_MIN_DURATION_RATIO: f64 = 0.25;
/// Minimum primary track sample count required for a trailing segment on
/// premature exit when expected segment duration is at least
/// `PREMATURE_TRUNCATION_MIN_EXPECTED_SECS`.
pub(crate) const PREMATURE_TRUNCATION_MIN_TRACK_SAMPLES: u64 = 2;

/// Primary track timing metadata extracted once from an ISO-BMFF `init*.mp4`
/// (`vide` for video/muxed streams, `soun` for demuxed audio streams).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct InitTrack {
    pub track_id: u32,
    pub timescale: u32,
    pub default_sample_duration: Option<u32>,
}

/// Aggregated sample statistics for a single track inside an `.m4s` segment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TrackFragmentStats {
    pub sample_count: u64,
    pub explicit_duration_ticks: u64,
    pub unspecified_duration_samples: u64,
}

/// Structural summary of a validated ISO-BMFF media segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SegmentStats {
    pub moof_count: usize,
    pub nonempty_mdat_count: usize,
    pub total_samples: u64,
    pub tracks: HashMap<u32, TrackFragmentStats>,
}

impl SegmentStats {
    /// Return the total sample count for the target track using `init` track
    /// identity when available (falling back to track 1 if absent).
    pub(crate) fn track_samples(&self, init: Option<&InitTrack>) -> Option<u64> {
        if let Some(track) = init {
            return Some(
                self.tracks
                    .get(&track.track_id)
                    .map_or(0, |t| t.sample_count),
            );
        }
        self.tracks.get(&1).map(|t| t.sample_count)
    }

    /// Estimate target track duration in seconds using `init` timescale and
    /// `trun` / `tfhd` / `trex` sample durations.
    pub(crate) fn track_duration_secs(&self, init: &InitTrack) -> Option<f64> {
        if init.timescale == 0 {
            return None;
        }
        let Some(track) = self.tracks.get(&init.track_id) else {
            return Some(0.0);
        };
        let ticks = if track.unspecified_duration_samples == 0 {
            track.explicit_duration_ticks
        } else {
            let def = init.default_sample_duration?;
            track.explicit_duration_ticks.checked_add(
                track
                    .unspecified_duration_samples
                    .checked_mul(u64::from(def))?,
            )?
        };
        Some(ticks as f64 / f64::from(init.timescale))
    }

    #[cfg(test)]
    pub(crate) fn video_samples(&self, init: Option<&InitTrack>) -> Option<u64> {
        self.track_samples(init)
    }

    #[cfg(test)]
    pub(crate) fn video_duration_secs(&self, init: &InitTrack) -> Option<f64> {
        self.track_duration_secs(init)
    }
}

/// Inspect an on-disk `.m4s` segment without loading `mdat` payload bytes into memory.
pub(crate) async fn inspect_segment_file(path: &Path) -> Option<SegmentStats> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&owned).ok()?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() || meta.len() == 0 {
            return None;
        }
        inspect_segment_reader(&mut file, meta.len())
    })
    .await
    .ok()
    .flatten()
}

/// Parse canonical `init.mp4` / `init_v.mp4` from disk to extract video track
/// ID, timescale, and optional `mvex/trex` default sample duration.
pub(crate) async fn parse_init_video_track_file(path: &Path) -> Option<InitTrack> {
    parse_init_track_file(path, *b"vide").await
}

/// Parse an audio-only `init_a*.mp4` from disk to extract audio track ID,
/// timescale, and optional `mvex/trex` default sample duration.
pub(crate) async fn parse_init_audio_track_file(path: &Path) -> Option<InitTrack> {
    parse_init_track_file(path, *b"soun").await
}

/// Read and strictly validate an audio-only `init_a*_gen_*.mp4` from disk,
/// returning both parsed track metadata and the exact validated bytes so the
/// caller can atomically publish canonical `init_a*.mp4`.
pub(crate) async fn read_valid_init_audio_file(path: &Path) -> Option<(InitTrack, Vec<u8>)> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let bytes = read_init_bytes(&owned)?;
        let track = parse_init_audio_track(&bytes)?;
        Some((track, bytes))
    })
    .await
    .ok()
    .flatten()
}

async fn parse_init_track_file(path: &Path, handler: [u8; 4]) -> Option<InitTrack> {
    let owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let bytes = read_init_bytes(&owned)?;
        parse_init_track(&bytes, &handler)
    })
    .await
    .ok()
    .flatten()
}

fn read_init_bytes(path: &Path) -> Option<Vec<u8>> {
    let file = std::fs::File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() == 0 || meta.len() > MAX_INIT_BYTES {
        return None;
    }
    let mut bytes = Vec::with_capacity(usize::try_from(meta.len()).ok()?);
    file.take(MAX_INIT_BYTES).read_to_end(&mut bytes).ok()?;
    Some(bytes)
}

/// Validate an in-memory ISO-BMFF media segment slice.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn validate_fmp4_segment(data: &[u8]) -> Option<SegmentStats> {
    let mut cursor = Cursor::new(data);
    inspect_segment_reader(&mut cursor, data.len() as u64)
}

/// Return `true` when the trailing segment produced by a prematurely-exited
/// runner is severely truncated relative to its expected playlist duration.
pub(crate) fn is_truncated_premature_segment(
    stats: &SegmentStats,
    expected_secs: f64,
    init_track: Option<&InitTrack>,
) -> bool {
    if !expected_secs.is_finite() || expected_secs < PREMATURE_TRUNCATION_MIN_EXPECTED_SECS {
        return false;
    }
    if let Some(init) = init_track {
        if stats.track_samples(Some(init)).unwrap_or(0) < PREMATURE_TRUNCATION_MIN_TRACK_SAMPLES {
            return true;
        }
        if let Some(dur) = stats.track_duration_secs(init)
            && dur < expected_secs * PREMATURE_TRUNCATION_MIN_DURATION_RATIO
        {
            return true;
        }
        return false;
    }
    let samples = stats.track_samples(None).unwrap_or(stats.total_samples);
    samples < PREMATURE_TRUNCATION_MIN_TRACK_SAMPLES
}

/// Parse video (`vide`) track ID, `mdhd` timescale, and optional `mvex/trex`
/// default sample duration from an ISO-BMFF `init*.mp4` payload.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn parse_init_video_track(data: &[u8]) -> Option<InitTrack> {
    parse_init_track(data, b"vide")
}

/// Parse audio (`soun`) track ID, `mdhd` timescale, and optional `mvex/trex`
/// default sample duration from an ISO-BMFF `init_a*.mp4` payload.
pub(crate) fn parse_init_audio_track(data: &[u8]) -> Option<InitTrack> {
    parse_init_track(data, b"soun")
}

fn parse_init_track(data: &[u8], handler: &[u8; 4]) -> Option<InitTrack> {
    let mut moov_payload: Option<&[u8]> = None;
    for box_res in iter_slice_boxes(data) {
        let (kind, payload) = box_res?;
        if kind == *b"moov" {
            moov_payload = Some(payload);
            break;
        }
    }
    let moov = moov_payload?;

    let mut matched_track: Option<(u32, u32)> = None;
    let mut trex_defaults: HashMap<u32, u32> = HashMap::new();

    for box_res in iter_slice_boxes(moov) {
        let (kind, payload) = box_res?;
        if kind == *b"trak" && matched_track.is_none() {
            if let Some(found) = parse_trak(payload, handler) {
                matched_track = Some(found);
            }
        } else if kind == *b"mvex" {
            for mvex_child in iter_slice_boxes(payload) {
                let (ck, cp) = mvex_child?;
                if ck == *b"trex"
                    && let Some((track_id, def_dur)) = parse_trex_default_duration(cp)
                {
                    trex_defaults.insert(track_id, def_dur);
                }
            }
        }
    }

    let (track_id, timescale) = matched_track?;
    let default_sample_duration = trex_defaults.get(&track_id).copied().filter(|&d| d > 0);
    Some(InitTrack {
        track_id,
        timescale,
        default_sample_duration,
    })
}

fn inspect_segment_reader<R: Read + Seek>(reader: &mut R, file_len: u64) -> Option<SegmentStats> {
    if file_len < 8 {
        return None;
    }
    let mut offset = 0u64;
    let mut box_count = 0usize;
    let mut moof_count = 0usize;
    let mut nonempty_mdat_count = 0usize;
    let mut total_samples = 0u64;
    let mut tracks: HashMap<u32, TrackFragmentStats> = HashMap::new();

    while offset < file_len {
        box_count += 1;
        if box_count > MAX_TOP_LEVEL_BOXES {
            return None;
        }
        let remaining = file_len.checked_sub(offset)?;
        let (box_size, kind, hdr_len) = read_box_header(reader, remaining)?;
        let payload_len = box_size.checked_sub(hdr_len)?;
        let next_offset = offset.checked_add(box_size)?;
        if next_offset > file_len {
            return None;
        }

        match &kind {
            b"moof" => {
                if payload_len > MAX_MOOF_BYTES {
                    return None;
                }
                let len_usize = usize::try_from(payload_len).ok()?;
                let mut moof_buf = vec![0u8; len_usize];
                reader.read_exact(&mut moof_buf).ok()?;
                moof_count += 1;
                parse_moof(&moof_buf, &mut total_samples, &mut tracks)?;
            }
            b"mdat" => {
                if payload_len > 0 {
                    nonempty_mdat_count += 1;
                }
                if next_offset < file_len {
                    reader.seek(SeekFrom::Start(next_offset)).ok()?;
                }
            }
            _ => {
                if next_offset < file_len {
                    reader.seek(SeekFrom::Start(next_offset)).ok()?;
                }
            }
        }
        offset = next_offset;
    }

    if moof_count == 0 || nonempty_mdat_count == 0 || total_samples == 0 {
        return None;
    }
    Some(SegmentStats {
        moof_count,
        nonempty_mdat_count,
        total_samples,
        tracks,
    })
}

fn read_box_header<R: Read>(reader: &mut R, remaining: u64) -> Option<(u64, [u8; 4], u64)> {
    if remaining < 8 {
        return None;
    }
    let mut head = [0u8; 8];
    reader.read_exact(&mut head).ok()?;
    let size32 = u32::from_be_bytes([head[0], head[1], head[2], head[3]]);
    let kind = [head[4], head[5], head[6], head[7]];
    let (total_size, mut hdr_len) = match size32 {
        0 => (remaining, 8u64),
        1 => {
            if remaining < 16 {
                return None;
            }
            let mut ext = [0u8; 8];
            reader.read_exact(&mut ext).ok()?;
            let size64 = u64::from_be_bytes(ext);
            if size64 < 16 || size64 > remaining {
                return None;
            }
            (size64, 16u64)
        }
        n if n >= 8 => {
            let s = u64::from(n);
            if s > remaining {
                return None;
            }
            (s, 8u64)
        }
        _ => return None,
    };
    if kind == *b"uuid" {
        if total_size < hdr_len.checked_add(16)? {
            return None;
        }
        let mut skip = [0u8; 16];
        reader.read_exact(&mut skip).ok()?;
        hdr_len += 16;
    }
    Some((total_size, kind, hdr_len))
}

fn parse_slice_box_header(buf: &[u8]) -> Option<(usize, [u8; 4], usize)> {
    if buf.len() < 8 {
        return None;
    }
    let size32 = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let kind = [buf[4], buf[5], buf[6], buf[7]];
    let (total, mut hdr) = match size32 {
        0 => (buf.len(), 8usize),
        1 => {
            if buf.len() < 16 {
                return None;
            }
            let size64 = u64::from_be_bytes([
                buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
            ]);
            if size64 < 16 {
                return None;
            }
            let total = usize::try_from(size64).ok()?;
            if total > buf.len() {
                return None;
            }
            (total, 16usize)
        }
        n if n >= 8 => {
            let total = usize::try_from(n).ok()?;
            if total > buf.len() {
                return None;
            }
            (total, 8usize)
        }
        _ => return None,
    };
    if kind == *b"uuid" {
        hdr = hdr.checked_add(16)?;
        if hdr > total {
            return None;
        }
    }
    Some((total, kind, hdr))
}

/// Strict iterator over ISO-BMFF child boxes inside a slice. Yields `Some(None)`
/// if trailing truncated or malformed bytes are encountered.
fn iter_slice_boxes(data: &[u8]) -> impl Iterator<Item = Option<([u8; 4], &[u8])>> {
    let mut offset = 0usize;
    let mut failed = false;
    std::iter::from_fn(move || {
        if failed || offset >= data.len() {
            return None;
        }
        let slice = &data[offset..];
        let Some((total, kind, hdr)) = parse_slice_box_header(slice) else {
            failed = true;
            return Some(None);
        };
        offset += total;
        Some(Some((kind, &slice[hdr..total])))
    })
}

fn parse_moof(
    moof: &[u8],
    total_samples: &mut u64,
    tracks: &mut HashMap<u32, TrackFragmentStats>,
) -> Option<()> {
    for child in iter_slice_boxes(moof) {
        let (kind, payload) = child?;
        if kind == *b"traf" {
            parse_traf(payload, total_samples, tracks)?;
        }
    }
    Some(())
}

fn parse_traf(
    traf: &[u8],
    total_samples: &mut u64,
    tracks: &mut HashMap<u32, TrackFragmentStats>,
) -> Option<()> {
    let mut tfhd_info: Option<(u32, Option<u32>)> = None;
    let mut truns: Vec<&[u8]> = Vec::new();
    for child in iter_slice_boxes(traf) {
        let (kind, payload) = child?;
        if kind == *b"tfhd" {
            tfhd_info = Some(parse_tfhd(payload)?);
        } else if kind == *b"trun" {
            truns.push(payload);
        }
    }
    if truns.is_empty() {
        return Some(());
    }
    let (track_id, default_duration) = tfhd_info?;
    let entry = tracks.entry(track_id).or_default();
    for trun in truns {
        let (samples, explicit_ticks, unspecified) = parse_trun(trun, default_duration)?;
        *total_samples = total_samples.checked_add(samples)?;
        entry.sample_count = entry.sample_count.checked_add(samples)?;
        entry.explicit_duration_ticks =
            entry.explicit_duration_ticks.checked_add(explicit_ticks)?;
        entry.unspecified_duration_samples = entry
            .unspecified_duration_samples
            .checked_add(unspecified)?;
    }
    Some(())
}

fn parse_tfhd(payload: &[u8]) -> Option<(u32, Option<u32>)> {
    if payload.len() < 8 {
        return None;
    }
    let flags =
        (u32::from(payload[1]) << 16) | (u32::from(payload[2]) << 8) | u32::from(payload[3]);
    let track_id = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
    let mut cursor = 8usize;
    if (flags & 0x000001) != 0 {
        cursor = cursor.checked_add(8)?;
        if cursor > payload.len() {
            return None;
        }
    }
    if (flags & 0x000002) != 0 {
        cursor = cursor.checked_add(4)?;
        if cursor > payload.len() {
            return None;
        }
    }
    let default_duration = if (flags & 0x000008) != 0 {
        let end = cursor.checked_add(4)?;
        if end > payload.len() {
            return None;
        }
        let val = u32::from_be_bytes([
            payload[cursor],
            payload[cursor + 1],
            payload[cursor + 2],
            payload[cursor + 3],
        ]);
        cursor = end;
        Some(val)
    } else {
        None
    };
    if (flags & 0x000010) != 0 {
        cursor = cursor.checked_add(4)?;
        if cursor > payload.len() {
            return None;
        }
    }
    if (flags & 0x000020) != 0 {
        cursor = cursor.checked_add(4)?;
        if cursor > payload.len() {
            return None;
        }
    }
    Some((track_id, default_duration))
}

fn parse_trun(payload: &[u8], default_sample_duration: Option<u32>) -> Option<(u64, u64, u64)> {
    if payload.len() < 8 {
        return None;
    }
    let flags =
        (u32::from(payload[1]) << 16) | (u32::from(payload[2]) << 8) | u32::from(payload[3]);
    let sample_count = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
    let mut cursor = 8usize;
    if (flags & 0x000001) != 0 {
        cursor = cursor.checked_add(4)?;
    }
    if (flags & 0x000004) != 0 {
        cursor = cursor.checked_add(4)?;
    }
    if cursor > payload.len() {
        return None;
    }

    let has_duration = (flags & 0x000100) != 0;
    let has_size = (flags & 0x000200) != 0;
    let has_flags = (flags & 0x000400) != 0;
    let has_cto = (flags & 0x000800) != 0;
    let fields = usize::from(has_duration)
        + usize::from(has_size)
        + usize::from(has_flags)
        + usize::from(has_cto);
    let entry_stride = fields.checked_mul(4)?;
    let count_usize = usize::try_from(sample_count).ok()?;
    let table_bytes = count_usize.checked_mul(entry_stride)?;
    if cursor.checked_add(table_bytes)? > payload.len() {
        return None;
    }

    let count_u64 = u64::from(sample_count);
    if has_duration {
        let mut ticks = 0u64;
        for i in 0..count_usize {
            let o = cursor + i * entry_stride;
            let dur =
                u32::from_be_bytes([payload[o], payload[o + 1], payload[o + 2], payload[o + 3]]);
            ticks = ticks.checked_add(u64::from(dur))?;
        }
        Some((count_u64, ticks, 0))
    } else if let Some(def) = default_sample_duration {
        let ticks = count_u64.checked_mul(u64::from(def))?;
        Some((count_u64, ticks, 0))
    } else {
        Some((count_u64, 0, count_u64))
    }
}

fn parse_trak(trak: &[u8], handler: &[u8; 4]) -> Option<(u32, u32)> {
    let mut track_id: Option<u32> = None;
    let mut matched = false;
    let mut timescale = 0u32;

    for child in iter_slice_boxes(trak) {
        let (kind, payload) = child?;
        if kind == *b"tkhd" {
            track_id = parse_tkhd_track_id(payload);
        } else if kind == *b"mdia" {
            for mdia_child in iter_slice_boxes(payload) {
                let (mk, mp) = mdia_child?;
                match &mk {
                    b"hdlr" if mp.len() >= 12 && &mp[8..12] == handler => matched = true,
                    b"mdhd" => timescale = parse_mdhd_timescale(mp).unwrap_or(0),
                    _ => {}
                }
            }
        }
    }

    if matched && timescale > 0 {
        Some((track_id?, timescale))
    } else {
        None
    }
}

fn parse_tkhd_track_id(payload: &[u8]) -> Option<u32> {
    match *payload.first()? {
        0 if payload.len() >= 16 => Some(u32::from_be_bytes([
            payload[12],
            payload[13],
            payload[14],
            payload[15],
        ])),
        1 if payload.len() >= 24 => Some(u32::from_be_bytes([
            payload[20],
            payload[21],
            payload[22],
            payload[23],
        ])),
        _ => None,
    }
}

fn parse_mdhd_timescale(payload: &[u8]) -> Option<u32> {
    match *payload.first()? {
        0 if payload.len() >= 16 => Some(u32::from_be_bytes([
            payload[12],
            payload[13],
            payload[14],
            payload[15],
        ])),
        1 if payload.len() >= 24 => Some(u32::from_be_bytes([
            payload[20],
            payload[21],
            payload[22],
            payload[23],
        ])),
        _ => None,
    }
}

fn parse_trex_default_duration(payload: &[u8]) -> Option<(u32, u32)> {
    if payload.len() < 16 {
        return None;
    }
    let track_id = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
    let default_duration = u32::from_be_bytes([payload[12], payload[13], payload[14], payload[15]]);
    Some((track_id, default_duration))
}

#[cfg(test)]
pub(crate) fn build_test_fmp4_segment(
    track_id: u32,
    sample_count: u32,
    sample_duration: u32,
    mdat_payload: &[u8],
) -> Vec<u8> {
    let mfhd = make_box(b"mfhd", &[0, 0, 0, 0, 0, 0, 0, 1]);
    // tfhd with default-sample-duration-present (0x000008).
    let mut tfhd_body = vec![0, 0, 0, 0x08];
    tfhd_body.extend_from_slice(&track_id.to_be_bytes());
    tfhd_body.extend_from_slice(&sample_duration.to_be_bytes());
    let tfhd = make_box(b"tfhd", &tfhd_body);

    // trun with sample-duration-present (0x000100).
    let mut trun_body = vec![0, 0, 0x01, 0x00];
    trun_body.extend_from_slice(&sample_count.to_be_bytes());
    for _ in 0..sample_count {
        trun_body.extend_from_slice(&sample_duration.to_be_bytes());
    }
    let trun = make_box(b"trun", &trun_body);

    let traf = make_box(b"traf", &[tfhd, trun].concat());
    let moof = make_box(b"moof", &[mfhd, traf].concat());
    let mdat = make_box(b"mdat", mdat_payload);
    [moof, mdat].concat()
}

#[cfg(test)]
pub(crate) fn build_test_init_mp4(
    video_track_id: u32,
    timescale: u32,
    trex_default_duration: u32,
) -> Vec<u8> {
    build_test_init_mp4_with_handler(b"vide", video_track_id, timescale, trex_default_duration)
}

#[cfg(test)]
pub(crate) fn build_test_audio_init_mp4(
    audio_track_id: u32,
    timescale: u32,
    trex_default_duration: u32,
) -> Vec<u8> {
    build_test_init_mp4_with_handler(b"soun", audio_track_id, timescale, trex_default_duration)
}

#[cfg(test)]
fn build_test_init_mp4_with_handler(
    handler: &[u8; 4],
    track_id: u32,
    timescale: u32,
    trex_default_duration: u32,
) -> Vec<u8> {
    let ftyp = make_box(b"ftyp", b"iso5\x00\x00\x00\x01iso5");
    let mut tkhd = vec![0u8; 24];
    tkhd[12..16].copy_from_slice(&track_id.to_be_bytes());
    let mut mdhd = vec![0u8; 20];
    mdhd[12..16].copy_from_slice(&timescale.to_be_bytes());
    let mut hdlr = vec![0u8; 16];
    hdlr[8..12].copy_from_slice(handler);
    let mdia = make_box(
        b"mdia",
        &[make_box(b"mdhd", &mdhd), make_box(b"hdlr", &hdlr)].concat(),
    );
    let trak = make_box(b"trak", &[make_box(b"tkhd", &tkhd), mdia].concat());
    let mut trex = vec![0u8; 24];
    trex[4..8].copy_from_slice(&track_id.to_be_bytes());
    trex[12..16].copy_from_slice(&trex_default_duration.to_be_bytes());
    let mvex = make_box(b"mvex", &make_box(b"trex", &trex));
    let moov = make_box(b"moov", &[trak, mvex].concat());
    [ftyp, moov].concat()
}

#[cfg(test)]
fn make_box(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
    let mut out = ((8 + payload.len()) as u32).to_be_bytes().to_vec();
    out.extend_from_slice(kind);
    out.extend_from_slice(payload);
    out
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use super::*;

    #[test]
    fn rejects_24_byte_mfra_only_empty_trailer_empty_moof_and_zero_samples() {
        // Exact 24-byte mfra/mfro empty trailer FFmpeg emits on premature EOF.
        let mut mfro = vec![0u8; 8];
        mfro[4..8].copy_from_slice(&24u32.to_be_bytes());
        let mfra_only = make_box(b"mfra", &make_box(b"mfro", &mfro));
        assert_eq!(mfra_only.len(), 24);
        assert!(validate_fmp4_segment(&mfra_only).is_none());

        // Empty file and garbage bytes.
        assert!(validate_fmp4_segment(&[]).is_none());
        assert!(validate_fmp4_segment(b"moof0mdat0").is_none());

        // moof without mdat.
        let valid = build_test_fmp4_segment(1, 24, 1000, &[0xaa; 64]);
        let moof_size = u32::from_be_bytes([valid[0], valid[1], valid[2], valid[3]]) as usize;
        assert!(validate_fmp4_segment(&valid[..moof_size]).is_none());

        // moof + empty 0-payload mdat.
        let empty_mdat = build_test_fmp4_segment(1, 24, 1000, &[]);
        assert!(validate_fmp4_segment(&empty_mdat).is_none());

        // moof + non-empty mdat but 0 samples in trun.
        let zero_samples = build_test_fmp4_segment(1, 0, 1000, &[0xaa; 64]);
        assert!(validate_fmp4_segment(&zero_samples).is_none());

        // Truncated mdat (declared size exceeds file length).
        assert!(validate_fmp4_segment(&valid[..valid.len() - 5]).is_none());

        // Malformed box sizes (2..7, largesize < 16, u64::MAX overflow).
        for bad in [
            &b"\0\0\0\x04moof"[..],
            b"\0\0\0\x01moof\0\0\0\0\0\0\0\x08",
            b"\0\0\0\x01moof\xff\xff\xff\xff\xff\xff\xff\xff",
        ] {
            assert!(validate_fmp4_segment(bad).is_none());
        }
    }

    #[test]
    fn validates_32bit_64bit_and_eof_bounded_boxes_and_detects_premature_truncation() {
        let seg = build_test_fmp4_segment(1, 96, 1000, &[0x55; 128]);
        let stats = validate_fmp4_segment(&seg).expect("valid fMP4 segment");
        assert_eq!(stats.moof_count, 1);
        assert_eq!(stats.nonempty_mdat_count, 1);
        assert_eq!(stats.total_samples, 96);

        let init = parse_init_video_track(&build_test_init_mp4(1, 24000, 1000)).unwrap();
        assert_eq!(init.track_id, 1);
        assert_eq!(init.timescale, 24000);
        assert_eq!(init.default_sample_duration, Some(1000));
        let dur = stats.video_duration_secs(&init).unwrap();
        assert!((dur - 4.0).abs() < 1e-6);
        assert!(!is_truncated_premature_segment(&stats, 4.0, Some(&init)));

        // Truncated 1-frame (41ms) segment when 4.0s expected -> flagged as truncated.
        let tiny_seg = build_test_fmp4_segment(1, 1, 1000, &[0x55; 32]);
        let tiny_stats = validate_fmp4_segment(&tiny_seg).unwrap();
        assert!(is_truncated_premature_segment(
            &tiny_stats,
            4.0,
            Some(&init)
        ));

        // 10 frames (~0.42s) out of 4.0s (<25%) -> flagged as truncated.
        let short_seg = build_test_fmp4_segment(1, 10, 1000, &[0x55; 32]);
        let short_stats = validate_fmp4_segment(&short_seg).unwrap();
        assert!(is_truncated_premature_segment(
            &short_stats,
            4.0,
            Some(&init)
        ));

        // 64-bit largesize mdat and EOF-bounded size=0 mdat both validate cleanly.
        let moof_len = u32::from_be_bytes([seg[0], seg[1], seg[2], seg[3]]) as usize;
        let moof = &seg[..moof_len];
        let mut large_mdat = Vec::new();
        large_mdat.extend_from_slice(&1u32.to_be_bytes());
        large_mdat.extend_from_slice(b"mdat");
        large_mdat.extend_from_slice(&(16u64 + 32).to_be_bytes());
        large_mdat.extend_from_slice(&[0x77; 32]);
        assert!(validate_fmp4_segment(&[moof, &large_mdat].concat()).is_some());

        let mut eof_mdat = Vec::new();
        eof_mdat.extend_from_slice(&0u32.to_be_bytes());
        eof_mdat.extend_from_slice(b"mdat");
        eof_mdat.extend_from_slice(&[0x88; 32]);
        assert!(validate_fmp4_segment(&[moof, &eof_mdat].concat()).is_some());
    }

    #[tokio::test]
    async fn accepts_real_ffmpeg_fmp4_init_and_segments() {
        let has_ffmpeg = Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_ok_and(|o| o.status.success());
        if !has_ffmpeg {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let out = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=duration=8:size=160x90:rate=24",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=8",
                "-map",
                "0:v:0",
                "-map",
                "1:a:0",
                "-c:v",
                "libx264",
                "-preset",
                "ultrafast",
                "-bf",
                "0",
                "-g",
                "48",
                "-keyint_min",
                "48",
                "-sc_threshold",
                "0",
                "-c:a",
                "aac",
                "-f",
                "segment",
                "-segment_format",
                "mp4",
                "-segment_format_options",
                "movflags=+frag_keyframe+empty_moov+default_base_moof+frag_discont+delay_moov",
                "-segment_header_filename",
                dir.path().join("init.mp4").to_str().unwrap(),
                "-individual_header_trailer",
                "0",
                "-segment_time_delta",
                "0.05",
                "-segment_times",
                "4.0",
                dir.path().join("seg_%05d.m4s").to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "ffmpeg failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        let init = parse_init_video_track_file(&dir.path().join("init.mp4"))
            .await
            .expect("must parse real FFmpeg init.mp4");
        assert!(init.timescale > 0);
        let stats = inspect_segment_file(&dir.path().join("seg_00000.m4s"))
            .await
            .expect("must validate real FFmpeg seg_00000.m4s");
        assert!(stats.moof_count >= 1);
        assert!(stats.nonempty_mdat_count >= 1);
        assert!(stats.video_samples(Some(&init)).unwrap() >= 48);
        let dur = stats.video_duration_secs(&init).unwrap();
        assert!(
            (3.0..=5.0).contains(&dur),
            "expected ~4.0s segment duration, got {dur}"
        );
        assert!(!is_truncated_premature_segment(&stats, 4.0, Some(&init)));
    }

    #[test]
    fn parses_audio_soun_init_and_detects_truncated_audio_segments() {
        let audio_init_bytes = build_test_audio_init_mp4(1, 48000, 1024);
        assert!(parse_init_video_track(&audio_init_bytes).is_none());
        let audio_init = parse_init_audio_track(&audio_init_bytes).expect("valid soun init");
        assert_eq!(audio_init.track_id, 1);
        assert_eq!(audio_init.timescale, 48000);
        assert_eq!(audio_init.default_sample_duration, Some(1024));

        let video_init_bytes = build_test_init_mp4(1, 24000, 1000);
        assert!(parse_init_audio_track(&video_init_bytes).is_none());

        // 187 AAC frames * 1024 / 48000 ~= 3.989s -> valid for 4.0s expected.
        let full_audio = build_test_fmp4_segment(1, 187, 1024, &[0x33; 128]);
        let full_stats = validate_fmp4_segment(&full_audio).unwrap();
        let dur = full_stats.track_duration_secs(&audio_init).unwrap();
        assert!((dur - 3.989_333).abs() < 0.01);
        assert!(!is_truncated_premature_segment(
            &full_stats,
            4.0,
            Some(&audio_init)
        ));

        // 10 AAC frames (~0.21s < 25% of 4.0s) -> rejected as truncated.
        let short_audio = build_test_fmp4_segment(1, 10, 1024, &[0x44; 64]);
        let short_stats = validate_fmp4_segment(&short_audio).unwrap();
        assert!(is_truncated_premature_segment(
            &short_stats,
            4.0,
            Some(&audio_init)
        ));
    }

    #[tokio::test]
    async fn accepts_real_ffmpeg_audio_only_fmp4_init_and_segments() {
        let has_ffmpeg = Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_ok_and(|o| o.status.success());
        if !has_ffmpeg {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let out = Command::new("ffmpeg")
            .args([
                "-v",
                "error",
                "-y",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=8",
                "-map",
                "0:a:0",
                "-vn",
                "-sn",
                "-dn",
                "-c:a",
                "aac",
                "-b:a",
                "192k",
                "-f",
                "segment",
                "-segment_format",
                "mp4",
                "-segment_format_options",
                "movflags=+frag_keyframe+empty_moov+default_base_moof+frag_discont+delay_moov",
                "-segment_header_filename",
                dir.path().join("init_a0.mp4").to_str().unwrap(),
                "-individual_header_trailer",
                "0",
                "-segment_time_delta",
                "0.05",
                "-segment_times",
                "4.0",
                dir.path().join("seg_a0_%05d.m4s").to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "ffmpeg failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );

        assert!(
            parse_init_video_track_file(&dir.path().join("init_a0.mp4"))
                .await
                .is_none()
        );
        let init = parse_init_audio_track_file(&dir.path().join("init_a0.mp4"))
            .await
            .expect("must parse real FFmpeg audio init_a0.mp4");
        assert!(init.timescale > 0);
        let (read_init, bytes) = read_valid_init_audio_file(&dir.path().join("init_a0.mp4"))
            .await
            .expect("must read validated audio init bytes");
        assert_eq!(read_init, init);
        assert!(!bytes.is_empty());

        let stats = inspect_segment_file(&dir.path().join("seg_a0_00000.m4s"))
            .await
            .expect("must validate real FFmpeg seg_a0_00000.m4s");
        assert!(stats.moof_count >= 1);
        assert!(stats.nonempty_mdat_count >= 1);
        assert!(stats.track_samples(Some(&init)).unwrap() >= 100);
        let dur = stats.track_duration_secs(&init).unwrap();
        assert!(
            (3.0..=5.0).contains(&dur),
            "expected ~4.0s audio segment duration, got {dur}"
        );
        assert!(!is_truncated_premature_segment(&stats, 4.0, Some(&init)));
    }
}
