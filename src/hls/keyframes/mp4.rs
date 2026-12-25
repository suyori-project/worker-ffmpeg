//! Bounded ISO BMFF / MP4 `moov` -> `mdhd` + `stts` + `stss` keyframe parser.
use super::RangeReader;

pub(super) async fn parse_mp4(reader: &mut RangeReader, opening: &[u8]) -> Option<Vec<f64>> {
    let mut offset = 0u64;
    for _ in 0..64 {
        let header = if offset
            .checked_add(16)
            .is_some_and(|e| e <= opening.len() as u64)
        {
            let s = offset as usize;
            opening[s..s + 16].to_vec()
        } else if offset < opening.len() as u64 && opening.len() as u64 - offset >= 8 {
            let s = offset as usize;
            opening[s..].to_vec()
        } else {
            reader.read(offset, 16).await?
        };
        let (size, kind, hdr_len) = parse_box_header(&header)?;
        if kind == *b"moov" {
            let payload_len = size.checked_sub(hdr_len)?;
            let payload_start = offset.checked_add(hdr_len)?;
            let moov = if payload_start
                .checked_add(payload_len)
                .is_some_and(|e| e <= opening.len() as u64)
            {
                opening[payload_start as usize..(payload_start + payload_len) as usize].to_vec()
            } else {
                reader.read(payload_start, payload_len).await?
            };
            let times = parse_mp4_moov(&moov)?;
            return (times.len() >= 2).then_some(times);
        }
        offset = offset.checked_add(size)?;
    }
    None
}

fn parse_box_header(buf: &[u8]) -> Option<(u64, [u8; 4], u64)> {
    if buf.len() < 8 {
        return None;
    }
    let size32 = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let kind = [buf[4], buf[5], buf[6], buf[7]];
    match size32 {
        1 => {
            if buf.len() < 16 {
                return None;
            }
            let size64 = u64::from_be_bytes([
                buf[8], buf[9], buf[10], buf[11], buf[12], buf[13], buf[14], buf[15],
            ]);
            (size64 >= 16).then_some((size64, kind, 16))
        }
        n if n >= 8 => Some((u64::from(n), kind, 8)),
        _ => None,
    }
}

fn iter_mp4_boxes(data: &[u8]) -> impl Iterator<Item = ([u8; 4], &[u8])> {
    let mut offset = 0usize;
    std::iter::from_fn(move || {
        let slice = data.get(offset..)?;
        let (size, kind, hdr_len) = parse_box_header(slice)?;
        let total = usize::try_from(size).ok()?;
        let hdr = usize::try_from(hdr_len).ok()?;
        if total > slice.len() {
            return None;
        }
        offset += total;
        Some((kind, &slice[hdr..total]))
    })
}

fn parse_mp4_moov(moov: &[u8]) -> Option<Vec<f64>> {
    for (kind, trak) in iter_mp4_boxes(moov) {
        if kind != *b"trak" {
            continue;
        }
        let Some((_, mdia)) = iter_mp4_boxes(trak).find(|(k, _)| k == b"mdia") else {
            continue;
        };
        let mut is_video = false;
        let mut timescale = 0u32;
        let mut minf_bytes = None;
        for (mk, mp) in iter_mp4_boxes(mdia) {
            match &mk {
                b"hdlr" if mp.len() >= 12 && &mp[8..12] == b"vide" => is_video = true,
                b"mdhd" => timescale = parse_mdhd_timescale(mp).unwrap_or(0),
                b"minf" => minf_bytes = Some(mp),
                _ => {}
            }
        }
        if !is_video || timescale == 0 {
            continue;
        }
        let (_, stbl) = iter_mp4_boxes(minf_bytes?).find(|(k, _)| k == b"stbl")?;
        let (_, stts) = iter_mp4_boxes(stbl).find(|(k, _)| k == b"stts")?;
        let (_, stss) = iter_mp4_boxes(stbl).find(|(k, _)| k == b"stss")?;
        return parse_stts_stss(stts, stss, timescale);
    }
    None
}

fn parse_mdhd_timescale(mp: &[u8]) -> Option<u32> {
    match *mp.first()? {
        0 if mp.len() >= 16 => Some(u32::from_be_bytes([mp[12], mp[13], mp[14], mp[15]])),
        1 if mp.len() >= 24 => Some(u32::from_be_bytes([mp[20], mp[21], mp[22], mp[23]])),
        _ => None,
    }
}

fn parse_stts_stss(stts: &[u8], stss: &[u8], timescale: u32) -> Option<Vec<f64>> {
    if stts.len() < 8 || stss.len() < 8 {
        return None;
    }
    let stts_count = u32::from_be_bytes([stts[4], stts[5], stts[6], stts[7]]) as usize;
    let stss_count = u32::from_be_bytes([stss[4], stss[5], stss[6], stss[7]]) as usize;
    if stts_count == 0
        || stss_count == 0
        || stts.len() < 8 + stts_count.checked_mul(8)?
        || stss.len() < 8 + stss_count.checked_mul(4)?
    {
        return None;
    }
    let mut sync_samples = Vec::with_capacity(stss_count);
    for i in 0..stss_count {
        let o = 8 + i * 4;
        sync_samples.push(u32::from_be_bytes([
            stss[o],
            stss[o + 1],
            stss[o + 2],
            stss[o + 3],
        ]));
    }
    sync_samples.sort_unstable();
    sync_samples.dedup();

    let mut times = Vec::with_capacity(sync_samples.len());
    let mut sync_idx = 0usize;
    let mut sample_cursor = 1u64;
    let mut ticks = 0u64;
    for i in 0..stts_count {
        let o = 8 + i * 8;
        let count = u64::from(u32::from_be_bytes([
            stts[o],
            stts[o + 1],
            stts[o + 2],
            stts[o + 3],
        ]));
        let delta = u64::from(u32::from_be_bytes([
            stts[o + 4],
            stts[o + 5],
            stts[o + 6],
            stts[o + 7],
        ]));
        let run_end = sample_cursor.saturating_add(count);
        while sync_idx < sync_samples.len() {
            let target = u64::from(sync_samples[sync_idx]);
            if target < sample_cursor {
                sync_idx += 1;
                continue;
            }
            if target >= run_end {
                break;
            }
            let sample_ticks = ticks.saturating_add((target - sample_cursor).saturating_mul(delta));
            times.push(sample_ticks as f64 / f64::from(timescale));
            sync_idx += 1;
        }
        ticks = ticks.saturating_add(count.saturating_mul(delta));
        sample_cursor = run_end;
        if sync_idx >= sync_samples.len() {
            break;
        }
    }
    Some(times)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn box_bytes(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = ((8 + payload.len()) as u32).to_be_bytes().to_vec();
        out.extend_from_slice(kind);
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn parses_mp4_moov_stss_stts_mdhd_timestamps() {
        let mut hdlr = vec![0u8; 12];
        hdlr[8..12].copy_from_slice(b"vide");
        let mut mdhd = vec![0u8; 20];
        mdhd[12..16].copy_from_slice(&24000u32.to_be_bytes());
        let mut stts = vec![0u8; 16];
        stts[4..8].copy_from_slice(&1u32.to_be_bytes());
        stts[8..12].copy_from_slice(&240u32.to_be_bytes());
        stts[12..16].copy_from_slice(&1000u32.to_be_bytes());
        let mut stss = vec![0u8; 8 + 16];
        stss[4..8].copy_from_slice(&4u32.to_be_bytes());
        for (i, sample) in [1u32, 49, 145, 193].into_iter().enumerate() {
            stss[8 + i * 4..12 + i * 4].copy_from_slice(&sample.to_be_bytes());
        }
        let stbl = box_bytes(
            b"stbl",
            &[box_bytes(b"stts", &stts), box_bytes(b"stss", &stss)].concat(),
        );
        let minf = box_bytes(b"minf", &stbl);
        let mdia = box_bytes(
            b"mdia",
            &[box_bytes(b"hdlr", &hdlr), box_bytes(b"mdhd", &mdhd), minf].concat(),
        );
        let trak = box_bytes(b"trak", &mdia);
        let times = parse_mp4_moov(&trak).unwrap();
        assert_eq!(times, vec![0.0, 2.0, 6.0, 8.0]);
    }
}
