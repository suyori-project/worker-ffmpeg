//! Bounded Matroska / WebM EBML SeekHead + Cues video keyframe parser.
use std::collections::{HashSet, VecDeque};

use super::{MAX_TOTAL_BYTES, RangeReader};

const EBML_HEADER_ID: u32 = 0x1A45_DFA3;
const MKV_SEGMENT_ID: u32 = 0x1853_8067;
const MKV_SEEK_HEAD_ID: u32 = 0x114D_9B74;
const MKV_INFO_ID: u32 = 0x1549_A966;
const MKV_TRACKS_ID: u32 = 0x1654_AE6B;
const MKV_CUES_ID: u32 = 0x1C53_BB6B;
const MKV_CLUSTER_ID: u32 = 0x1F43_B675;

const MAX_CHAINED_SEEK_HEADS: usize = 4;
const MAX_TOP_LEVEL_SKIPS: usize = 8;

#[derive(Default)]
struct MkvLocations {
    cues_pos: Option<u64>,
    info_pos: Option<u64>,
    tracks_pos: Option<u64>,
    timestamp_scale: Option<u64>,
    video_track: Option<u64>,
    pending_seek_heads: VecDeque<u64>,
    seen_seek_heads: HashSet<u64>,
    chained_fetches: usize,
}

impl MkvLocations {
    fn needs_seek_heads(&self) -> bool {
        self.cues_pos.is_none()
            || (self.timestamp_scale.is_none() && self.info_pos.is_none())
            || (self.video_track.is_none() && self.tracks_pos.is_none())
    }

    fn record_seek_head(&mut self, rel: u64) {
        if !self.seen_seek_heads.contains(&rel) {
            self.pending_seek_heads.push_back(rel);
        }
    }
}

pub(super) async fn parse_matroska(reader: &mut RangeReader, opening: &[u8]) -> Option<Vec<f64>> {
    let (id, next) = read_ebml_id(opening, 0)?;
    if id != EBML_HEADER_ID {
        return None;
    }
    let (hdr_len, hdr_start) = read_vint_size(opening, next)?;
    let pos = hdr_start.checked_add(usize::try_from(hdr_len?).ok()?)?;

    let (seg_id, seg_after_id) = read_ebml_id(opening, pos)?;
    if seg_id != MKV_SEGMENT_ID {
        return None;
    }
    let (_, seg_data_start) = read_vint_size(opening, seg_after_id)?;
    let seg_origin = seg_data_start as u64;

    let mut loc = MkvLocations::default();
    let mut inline_cues: Option<&[u8]> = None;
    let mut next_abs_cursor: Option<u64> = None;

    let mut cur = seg_data_start;
    while cur < opening.len() {
        let Some((eid, after_id)) = read_ebml_id(opening, cur) else {
            next_abs_cursor = Some(cur as u64);
            break;
        };
        if eid == MKV_CLUSTER_ID {
            break;
        }
        let Some((size_opt, data_start)) = read_vint_size(opening, after_id) else {
            next_abs_cursor = Some(cur as u64);
            break;
        };
        let Some(size) = size_opt else {
            break;
        };
        let rel = (cur as u64).saturating_sub(seg_origin);
        let Some(abs_end) = (data_start as u64).checked_add(size) else {
            break;
        };
        if abs_end > opening.len() as u64 {
            match eid {
                MKV_SEEK_HEAD_ID => loc.record_seek_head(rel),
                MKV_INFO_ID if loc.info_pos.is_none() => loc.info_pos = Some(rel),
                MKV_TRACKS_ID if loc.tracks_pos.is_none() => loc.tracks_pos = Some(rel),
                MKV_CUES_ID if loc.cues_pos.is_none() => loc.cues_pos = Some(rel),
                _ => {}
            }
            next_abs_cursor = Some(abs_end);
            break;
        }
        let end = abs_end as usize;
        let payload = &opening[data_start..end];
        match eid {
            MKV_SEEK_HEAD_ID => {
                loc.seen_seek_heads.insert(rel);
                parse_seek_head(payload, &mut loc);
            }
            MKV_INFO_ID if loc.timestamp_scale.is_none() => {
                loc.timestamp_scale = parse_mkv_timestamp_scale(payload);
            }
            MKV_TRACKS_ID if loc.video_track.is_none() => {
                loc.video_track = parse_mkv_video_track(payload);
            }
            MKV_CUES_ID => inline_cues = Some(payload),
            _ => {}
        }
        cur = end;
    }
    if cur == opening.len() && next_abs_cursor.is_none() {
        next_abs_cursor = Some(cur as u64);
    }

    follow_chained_seek_heads(reader, seg_origin, &mut loc).await;

    // If an oversized element (such as 13+ MiB embedded font Attachments) pushed
    // subsequent top-level elements past the opening window, skip over it via
    // bounded range hops to locate SeekHead/Info/Tracks/Cues before the first Cluster.
    if inline_cues.is_none()
        && loc.cues_pos.is_none()
        && let Some(mut abs_pos) = next_abs_cursor
    {
        for _ in 0..MAX_TOP_LEVEL_SKIPS {
            if loc.cues_pos.is_some() {
                break;
            }
            let Some(head) = reader.read(abs_pos, 16).await else {
                break;
            };
            let Some((eid, after_id)) = read_ebml_id(&head, 0) else {
                break;
            };
            if eid == MKV_CLUSTER_ID {
                break;
            }
            let Some((size_opt, data_offset)) = read_vint_size(&head, after_id) else {
                break;
            };
            let Some(size) = size_opt else {
                break;
            };
            let Some(rel) = abs_pos.checked_sub(seg_origin) else {
                break;
            };
            match eid {
                MKV_SEEK_HEAD_ID => {
                    loc.record_seek_head(rel);
                    follow_chained_seek_heads(reader, seg_origin, &mut loc).await;
                }
                MKV_INFO_ID if loc.info_pos.is_none() => loc.info_pos = Some(rel),
                MKV_TRACKS_ID if loc.tracks_pos.is_none() => loc.tracks_pos = Some(rel),
                MKV_CUES_ID if loc.cues_pos.is_none() => loc.cues_pos = Some(rel),
                _ => {}
            }
            let Some(next_pos) = abs_pos
                .checked_add(data_offset as u64)
                .and_then(|p| p.checked_add(size))
            else {
                break;
            };
            abs_pos = next_pos;
        }
        follow_chained_seek_heads(reader, seg_origin, &mut loc).await;
    }

    if loc.timestamp_scale.is_none()
        && let Some(rel) = loc.info_pos
        && let Some(buf) =
            fetch_ebml_payload(reader, seg_origin.checked_add(rel)?, MKV_INFO_ID, 8 << 10).await
    {
        loc.timestamp_scale = parse_mkv_timestamp_scale(&buf);
    }
    if loc.video_track.is_none()
        && let Some(rel) = loc.tracks_pos
        && let Some(buf) = fetch_ebml_payload(
            reader,
            seg_origin.checked_add(rel)?,
            MKV_TRACKS_ID,
            64 << 10,
        )
        .await
    {
        loc.video_track = parse_mkv_video_track(&buf);
    }

    let scale = loc.timestamp_scale.unwrap_or(1_000_000);
    let owned_cues;
    let cues_bytes = if let Some(inline) = inline_cues {
        inline
    } else {
        let cues_offset = seg_origin.checked_add(loc.cues_pos?)?;
        owned_cues = fetch_ebml_payload(reader, cues_offset, MKV_CUES_ID, MAX_TOTAL_BYTES).await?;
        &owned_cues
    };
    let times = parse_mkv_cues(cues_bytes, scale, loc.video_track);
    (times.len() >= 2).then_some(times)
}

async fn follow_chained_seek_heads(
    reader: &mut RangeReader,
    seg_origin: u64,
    loc: &mut MkvLocations,
) {
    while loc.needs_seek_heads() && loc.chained_fetches < MAX_CHAINED_SEEK_HEADS {
        let Some(rel) = loc.pending_seek_heads.pop_front() else {
            break;
        };
        if !loc.seen_seek_heads.insert(rel) {
            continue;
        }
        loc.chained_fetches += 1;
        let Some(offset) = seg_origin.checked_add(rel) else {
            continue;
        };
        if let Some(buf) = fetch_ebml_payload(reader, offset, MKV_SEEK_HEAD_ID, 64 << 10).await {
            parse_seek_head(&buf, loc);
        }
    }
}

async fn fetch_ebml_payload(
    reader: &mut RangeReader,
    offset: u64,
    expected_id: u32,
    max_len: u64,
) -> Option<Vec<u8>> {
    let head = reader.read(offset, 16).await?;
    let (id, after_id) = read_ebml_id(&head, 0)?;
    if id != expected_id {
        return None;
    }
    let (size_opt, data_offset) = read_vint_size(&head, after_id)?;
    let size = size_opt?;
    if size == 0 || size > max_len {
        return None;
    }
    let abs_data = offset.checked_add(data_offset as u64)?;
    let bytes = reader.read(abs_data, size).await?;
    (bytes.len() as u64 == size).then_some(bytes)
}

fn parse_seek_head(data: &[u8], loc: &mut MkvLocations) {
    let mut pos = 0;
    while let Some((eid, payload, next)) = next_ebml_child(data, pos) {
        if eid == 0x4DBB {
            let mut seek_id: Option<u32> = None;
            let mut seek_pos: Option<u64> = None;
            let mut sub = 0;
            while let Some((sid, spayload, snext)) = next_ebml_child(payload, sub) {
                match sid {
                    0x53AB => seek_id = read_uint(spayload).and_then(|v| u32::try_from(v).ok()),
                    0x53AC => seek_pos = read_uint(spayload),
                    _ => {}
                }
                sub = snext;
            }
            if let (Some(id), Some(rel)) = (seek_id, seek_pos) {
                match id {
                    MKV_CUES_ID if loc.cues_pos.is_none() => loc.cues_pos = Some(rel),
                    MKV_INFO_ID if loc.info_pos.is_none() => loc.info_pos = Some(rel),
                    MKV_TRACKS_ID if loc.tracks_pos.is_none() => loc.tracks_pos = Some(rel),
                    MKV_SEEK_HEAD_ID => loc.record_seek_head(rel),
                    _ => {}
                }
            }
        }
        pos = next;
    }
}

fn parse_mkv_timestamp_scale(data: &[u8]) -> Option<u64> {
    let mut pos = 0;
    while let Some((eid, payload, next)) = next_ebml_child(data, pos) {
        if eid == 0x2AD7B1 {
            return read_uint(payload).filter(|&v| v > 0);
        }
        pos = next;
    }
    None
}

fn parse_mkv_video_track(data: &[u8]) -> Option<u64> {
    let mut pos = 0;
    while let Some((eid, payload, next)) = next_ebml_child(data, pos) {
        if eid == 0xAE {
            let mut track_num = None;
            let mut track_type = None;
            let mut sub = 0;
            while let Some((sid, spayload, snext)) = next_ebml_child(payload, sub) {
                match sid {
                    0xD7 => track_num = read_uint(spayload),
                    0x83 => track_type = read_uint(spayload),
                    _ => {}
                }
                sub = snext;
            }
            if track_type == Some(1) && track_num.is_some() {
                return track_num;
            }
        }
        pos = next;
    }
    None
}

fn parse_mkv_cues(data: &[u8], timestamp_scale: u64, video_track: Option<u64>) -> Vec<f64> {
    let mut times = Vec::new();
    let mut pos = 0;
    while let Some((eid, payload, next)) = next_ebml_child(data, pos) {
        if eid == 0xBB {
            let mut cue_time: Option<u64> = None;
            let mut matches_track = video_track.is_none();
            let mut sub = 0;
            while let Some((sid, spayload, snext)) = next_ebml_child(payload, sub) {
                match sid {
                    0xB3 => cue_time = read_uint(spayload),
                    0xB7 => {
                        let mut psub = 0;
                        while let Some((pid, ppayload, pnext)) = next_ebml_child(spayload, psub) {
                            if pid == 0xF7 && read_uint(ppayload) == video_track {
                                matches_track = true;
                            }
                            psub = pnext;
                        }
                    }
                    _ => {}
                }
                sub = snext;
            }
            if matches_track && let Some(ticks) = cue_time {
                let secs = (ticks as f64) * (timestamp_scale as f64) / 1_000_000_000.0;
                if secs.is_finite() && secs >= 0.0 {
                    times.push(secs);
                }
            }
        }
        pos = next;
    }
    times
}

fn next_ebml_child(data: &[u8], pos: usize) -> Option<(u32, &[u8], usize)> {
    if pos >= data.len() {
        return None;
    }
    let (id, after_id) = read_ebml_id(data, pos)?;
    let (size_opt, data_start) = read_vint_size(data, after_id)?;
    let size = usize::try_from(size_opt?).ok()?;
    let end = data_start.checked_add(size)?;
    if end > data.len() {
        return None;
    }
    Some((id, &data[data_start..end], end))
}

fn read_ebml_id(data: &[u8], pos: usize) -> Option<(u32, usize)> {
    let first = *data.get(pos)?;
    if first == 0 {
        return None;
    }
    let len = first.leading_zeros() as usize + 1;
    if len > 4 || pos + len > data.len() {
        return None;
    }
    let mut val = 0u32;
    for &b in &data[pos..pos + len] {
        val = (val << 8) | u32::from(b);
    }
    Some((val, pos + len))
}

fn read_vint_size(data: &[u8], pos: usize) -> Option<(Option<u64>, usize)> {
    let first = *data.get(pos)?;
    if first == 0 {
        return None;
    }
    let len = first.leading_zeros() as usize + 1;
    if len > 8 || pos + len > data.len() {
        return None;
    }
    let mask = if len == 8 { 0 } else { (1u8 << (8 - len)) - 1 };
    let mut val = u64::from(first & mask);
    let mut all_ones = (first & mask) == mask;
    for &b in &data[pos + 1..pos + len] {
        val = (val << 8) | u64::from(b);
        all_ones &= b == 0xFF;
    }
    Some(((!all_ones).then_some(val), pos + len))
}

fn read_uint(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || bytes.len() > 8 {
        return None;
    }
    let mut val = 0u64;
    for &b in bytes {
        val = (val << 8) | u64::from(b);
    }
    Some(val)
}

#[cfg(test)]
mod tests;
