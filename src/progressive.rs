//! Progressive output state tracking and container-level first-fragment detection.
use std::path::{Path, PathBuf};

use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};

use crate::OutputFormat;

/// Maximum prefix size read when probing an in-progress single-file output.
pub(crate) const MAX_PROBE_PREFIX_BYTES: u64 = 16 << 20;

const EBML_CLUSTER_ID: [u8; 4] = [0x1f, 0x43, 0xb6, 0x75];

/// Lifecycle state of an active transform's output files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OutputState {
    /// FFmpeg is still writing fragments/segments and sidecars.
    Writing,
    /// FFmpeg finished cleanly and all pending sidecars passed validation.
    Complete,
    /// FFmpeg failed, exceeded its scratch budget, or produced invalid sidecars.
    Failed,
}

/// Self-contained media bytes ready to be probed while FFmpeg continues running.
pub(crate) enum ReadyProbe {
    /// A completed standalone segment file (MPEG-TS HLS).
    File(PathBuf),
    /// An init segment concatenated with the first completed media segment (fMP4 HLS).
    Concat {
        first: PathBuf,
        second: PathBuf,
        format: &'static str,
    },
    /// A bounded prefix of a progressively growing container file.
    Prefix {
        path: PathBuf,
        len: u64,
        format: &'static str,
    },
}

/// Detect whether the first playable fragment or HLS segment is complete on disk.
pub(crate) async fn first_playable(format: OutputFormat, dir: &Path) -> Option<ReadyProbe> {
    match format {
        OutputFormat::Hls => {
            let playlist = tokio::fs::read_to_string(dir.join("index.m3u8"))
                .await
                .ok()?;
            let seg = first_playlist_segment(&playlist)?;
            let path = dir.join(seg);
            let meta = tokio::fs::metadata(&path).await.ok()?;
            (meta.len() > 0).then_some(ReadyProbe::File(path))
        }
        OutputFormat::HlsFmp4 => {
            let playlist = tokio::fs::read_to_string(dir.join("index.m3u8"))
                .await
                .ok()?;
            if !playlist.contains("#EXT-X-MAP:URI=\"init.mp4\"") {
                return None;
            }
            let seg = first_playlist_segment(&playlist)?;
            let init = dir.join("init.mp4");
            let segment = dir.join(seg);
            let init_meta = tokio::fs::metadata(&init).await.ok()?;
            let seg_meta = tokio::fs::metadata(&segment).await.ok()?;
            (init_meta.len() > 0 && seg_meta.len() > 0).then_some(ReadyProbe::Concat {
                first: init,
                second: segment,
                format: "mp4",
            })
        }
        OutputFormat::Mp4 | OutputFormat::FragmentedMp4 => {
            let path = dir.join(format.filename());
            let end = complete_fmp4_prefix(&path).await?;
            (end <= MAX_PROBE_PREFIX_BYTES).then_some(ReadyProbe::Prefix {
                path,
                len: end,
                format: "mp4",
            })
        }
        OutputFormat::Matroska | OutputFormat::Webm => {
            let path = dir.join(format.filename());
            let end = complete_ebml_cluster_prefix(&path).await?;
            (end <= MAX_PROBE_PREFIX_BYTES).then_some(ReadyProbe::Prefix {
                path,
                len: end,
                format: "matroska",
            })
        }
    }
}

fn first_playlist_segment(playlist: &str) -> Option<&str> {
    playlist
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty() && !line.starts_with('#') && !line.contains('/'))
}

/// Walk top-level ISO BMFF box headers and return the end offset of the first
/// complete `ftyp` + `moov` + `moof` + `mdat` fragment once all bytes are flushed.
async fn complete_fmp4_prefix(path: &Path) -> Option<u64> {
    let mut file = File::open(path).await.ok()?;
    let file_len = file.metadata().await.ok()?.len();
    let mut offset = 0u64;
    let (mut saw_ftyp, mut saw_moov, mut saw_moof) = (false, false, false);
    let mut header = [0u8; 16];

    for _ in 0..64 {
        if offset.checked_add(8)? > file_len {
            return None;
        }
        file.seek(SeekFrom::Start(offset)).await.ok()?;
        file.read_exact(&mut header[..8]).await.ok()?;
        let size32 = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
        let kind = [header[4], header[5], header[6], header[7]];
        let size = match size32 {
            1 => {
                if offset.checked_add(16)? > file_len {
                    return None;
                }
                file.read_exact(&mut header[8..16]).await.ok()?;
                let size64 = u64::from_be_bytes([
                    header[8], header[9], header[10], header[11], header[12], header[13],
                    header[14], header[15],
                ]);
                if size64 < 16 {
                    return None;
                }
                size64
            }
            n if n >= 8 => u64::from(n),
            _ => return None,
        };
        let end = offset.checked_add(size)?;
        if end > file_len {
            return None;
        }
        match &kind {
            b"ftyp" => saw_ftyp = true,
            b"moov" => saw_moov = true,
            b"moof" => saw_moof = true,
            b"mdat" if saw_ftyp && saw_moov && saw_moof && size > 8 => return Some(end),
            _ => {}
        }
        offset = end;
    }
    None
}

/// Locate the boundary of the first complete Matroska/WebM Cluster once a second
/// Cluster header (`0x1F 0x43 0xB6 0x75`) has been written.
async fn complete_ebml_cluster_prefix(path: &Path) -> Option<u64> {
    let mut file = File::open(path).await.ok()?;
    let file_len = file.metadata().await.ok()?.len();
    if file_len < 64 {
        return None;
    }
    let limit = file_len.min(MAX_PROBE_PREFIX_BYTES) as usize;
    let mut buf = vec![0u8; 64 << 10];
    let mut carry = [0u8; 3];
    let mut carry_len = 0usize;
    let mut total = 0usize;
    let mut clusters_seen = 0usize;

    while total < limit {
        let to_read = buf.len().min(limit - total);
        let n = file.read(&mut buf[..to_read]).await.ok()?;
        if n == 0 {
            break;
        }
        if total == 0 && (n < 4 || buf[..4] != [0x1a, 0x45, 0xdf, 0xa3]) {
            return None;
        }
        let mut combined = Vec::with_capacity(carry_len + n);
        combined.extend_from_slice(&carry[..carry_len]);
        combined.extend_from_slice(&buf[..n]);
        for (idx, window) in combined.windows(4).enumerate() {
            if window == EBML_CLUSTER_ID {
                let abs_pos = total + idx - carry_len;
                clusters_seen += 1;
                if clusters_seen == 2 && abs_pos > 32 {
                    return Some(abs_pos as u64);
                }
            }
        }
        carry_len = combined.len().min(3);
        carry[..carry_len].copy_from_slice(&combined[combined.len() - carry_len..]);
        total += n;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn box_bytes(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let size = (8 + payload.len()) as u32;
        let mut out = Vec::with_capacity(size as usize);
        out.extend_from_slice(&size.to_be_bytes());
        out.extend_from_slice(kind);
        out.extend_from_slice(payload);
        out
    }

    #[tokio::test]
    async fn fmp4_prefix_requires_complete_first_fragment() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stream.mp4");
        let ftyp = box_bytes(b"ftyp", b"iso5");
        let moov = box_bytes(b"moov", b"header");
        let moof = box_bytes(b"moof", b"frag");
        let mdat = box_bytes(b"mdat", b"video-data");
        let full = [ftyp, moov, moof, mdat].concat();

        // Truncated mdat is not ready yet.
        tokio::fs::write(&path, &full[..full.len() - 1])
            .await
            .unwrap();
        assert_eq!(complete_fmp4_prefix(&path).await, None);

        // Complete first fragment plus trailing partial second fragment returns exact end.
        let mut with_tail = full.clone();
        with_tail.extend_from_slice(b"\x00\x00\x01\x00moofpartial");
        tokio::fs::write(&path, &with_tail).await.unwrap();
        assert_eq!(complete_fmp4_prefix(&path).await, Some(full.len() as u64));
    }

    #[tokio::test]
    async fn ebml_cluster_prefix_detects_second_cluster_boundary() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("stream.mkv");
        let mut data = vec![0x1a, 0x45, 0xdf, 0xa3];
        data.extend_from_slice(&[0u8; 64]);
        data.extend_from_slice(&EBML_CLUSTER_ID);
        data.extend_from_slice(&[1u8; 32]);
        let second_cluster = data.len();
        tokio::fs::write(&path, &data).await.unwrap();
        assert_eq!(complete_ebml_cluster_prefix(&path).await, None);

        data.extend_from_slice(&EBML_CLUSTER_ID);
        data.extend_from_slice(&[2u8; 16]);
        tokio::fs::write(&path, &data).await.unwrap();
        assert_eq!(
            complete_ebml_cluster_prefix(&path).await,
            Some(second_cluster as u64)
        );
    }
}
