use super::*;
use crate::hls::keyframes::extract_keyframes_from_relay;
use std::sync::Arc;
use suyori_plugin_sdk::axum::{
    Router,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode, header},
    response::Response,
    routing::get,
};
use tokio::net::TcpListener;

fn vint_size(len: u64) -> Vec<u8> {
    if len < 0x7F {
        vec![0x80 | (len as u8)]
    } else if len < 0x3FFF {
        let v = 0x4000 | (len as u16);
        v.to_be_bytes().to_vec()
    } else if len < 0x1F_FFFF {
        let v = 0x20_0000 | (len as u32);
        v.to_be_bytes()[1..].to_vec()
    } else {
        let v = 0x1000_0000 | (len as u32);
        v.to_be_bytes().to_vec()
    }
}

fn ebml_elem(id: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut out = id.to_vec();
    out.extend_from_slice(&vint_size(payload.len() as u64));
    out.extend_from_slice(payload);
    out
}

fn uint_bytes(val: u64) -> Vec<u8> {
    if val == 0 {
        return vec![0];
    }
    let raw = val.to_be_bytes();
    let first = raw.iter().position(|&b| b != 0).unwrap_or(7);
    raw[first..].to_vec()
}

fn seek_entry(target_id: &[u8], rel_pos: u64) -> Vec<u8> {
    let body = [
        ebml_elem(&[0x53, 0xAB], target_id),
        ebml_elem(&[0x53, 0xAC], &uint_bytes(rel_pos)),
    ]
    .concat();
    ebml_elem(&[0x4D, 0xBB], &body)
}

fn build_info_elem() -> Vec<u8> {
    // TimestampScale = 1_000_000 (1ms)
    ebml_elem(
        &[0x15, 0x49, 0xA9, 0x66],
        &ebml_elem(&[0x2A, 0xD7, 0xB1], &uint_bytes(1_000_000)),
    )
}

fn build_tracks_elem() -> Vec<u8> {
    // Track 1 = audio (type 2), Track 2 = video (type 1)
    let t_audio = ebml_elem(
        &[0xAE],
        &[ebml_elem(&[0xD7], &[1]), ebml_elem(&[0x83], &[2])].concat(),
    );
    let t_video = ebml_elem(
        &[0xAE],
        &[ebml_elem(&[0xD7], &[2]), ebml_elem(&[0x83], &[1])].concat(),
    );
    ebml_elem(&[0x16, 0x54, 0xAE, 0x6B], &[t_audio, t_video].concat())
}

fn build_cues_elem(video_times_ms: &[u64]) -> Vec<u8> {
    let mut body = Vec::new();
    for &ms in video_times_ms {
        let cp = ebml_elem(
            &[0xBB],
            &[
                ebml_elem(&[0xB3], &uint_bytes(ms)),
                ebml_elem(&[0xB7], &ebml_elem(&[0xF7], &[2])),
            ]
            .concat(),
        );
        body.extend_from_slice(&cp);
    }
    ebml_elem(&[0x1C, 0x53, 0xBB, 0x6B], &body)
}

async fn serve_range_bytes(data: Vec<u8>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let router = Router::new()
        .route(
            "/input",
            get(
                move |State(bytes): State<Arc<Vec<u8>>>, headers: HeaderMap| async move {
                    let total = bytes.len() as u64;
                    let range = headers
                        .get(header::RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.strip_prefix("bytes="))
                        .and_then(|s| s.split_once('-'));
                    let (start, end) = match range {
                        Some((s, e)) => {
                            let start: u64 = s.parse().unwrap_or(0);
                            let end = if e.is_empty() {
                                total - 1
                            } else {
                                e.parse::<u64>().unwrap_or(total - 1).min(total - 1)
                            };
                            (start, end)
                        }
                        None => (0, total - 1),
                    };
                    let slice = bytes[start as usize..=end as usize].to_vec();
                    let len = slice.len();
                    Response::builder()
                        .status(StatusCode::PARTIAL_CONTENT)
                        .header(header::ACCEPT_RANGES, "bytes")
                        .header(
                            header::CONTENT_RANGE,
                            format!("bytes {start}-{end}/{total}"),
                        )
                        .header(header::CONTENT_LENGTH, len)
                        .body(Body::from(slice))
                        .unwrap()
                },
            ),
        )
        .with_state(Arc::new(data));
    let handle = tokio::spawn(async move {
        let _ = suyori_plugin_sdk::axum::serve(listener, router).await;
    });
    (port, handle)
}

#[test]
fn parses_mkv_cues_with_track_filter() {
    let cp1 = ebml_elem(
        &[0xBB],
        &[
            ebml_elem(&[0xB3], &[0x00]),
            ebml_elem(&[0xB7], &ebml_elem(&[0xF7], &[0x01])),
        ]
        .concat(),
    );
    let cp_audio = ebml_elem(
        &[0xBB],
        &[
            ebml_elem(&[0xB3], &3000u16.to_be_bytes()),
            ebml_elem(&[0xB7], &ebml_elem(&[0xF7], &[0x02])),
        ]
        .concat(),
    );
    let cp2 = ebml_elem(
        &[0xBB],
        &[
            ebml_elem(&[0xB3], &6000u16.to_be_bytes()),
            ebml_elem(&[0xB7], &ebml_elem(&[0xF7], &[0x01])),
        ]
        .concat(),
    );
    let cues = [cp1, cp_audio, cp2].concat();
    assert_eq!(parse_mkv_cues(&cues, 1_000_000, Some(1)), vec![0.0, 6.0]);
}

#[tokio::test]
async fn follows_chained_seek_head_and_deduplicates_cycles() {
    // Layout inside Segment:
    //   [0..]: SeekHead #1 -> points to Info, Tracks, SeekHead #2, and a self-cycle to 0
    //   [..]:  Void padding pushing SeekHead #2 and Cues well past the 64 KiB opening window
    //   [..]:  Info, Tracks, SeekHead #2 (points back to SeekHead #1 + to Cues), Cues
    let ebml_hdr = ebml_elem(
        &[0x1A, 0x45, 0xDF, 0xA3],
        &ebml_elem(&[0x42, 0x82], b"matroska"),
    );
    let info = build_info_elem();
    let tracks = build_tracks_elem();
    let cues = build_cues_elem(&[0, 7_500, 14_000, 22_500]);
    let pad = ebml_elem(&[0xEC], &vec![0u8; 96 << 10]);

    // First compute SeekHead #1 size using 4-byte placeholder offsets, then fill real offsets.
    let make_sh1 = |info_rel: u64, tracks_rel: u64, sh2_rel: u64| {
        let body = [
            seek_entry(&[0x15, 0x49, 0xA9, 0x66], info_rel),
            seek_entry(&[0x16, 0x54, 0xAE, 0x6B], tracks_rel),
            seek_entry(&[0x11, 0x4D, 0x9B, 0x74], 0), // cycle back to SeekHead #1
            seek_entry(&[0x11, 0x4D, 0x9B, 0x74], sh2_rel),
        ]
        .concat();
        ebml_elem(&[0x11, 0x4D, 0x9B, 0x74], &body)
    };
    let placeholder = make_sh1(0x10_0000, 0x10_0000, 0x10_0000);
    let sh1_len = placeholder.len() as u64;
    let info_rel = sh1_len + pad.len() as u64;
    let tracks_rel = info_rel + info.len() as u64;
    let sh2_rel = tracks_rel + tracks.len() as u64;
    let sh2_placeholder = ebml_elem(
        &[0x11, 0x4D, 0x9B, 0x74],
        &[
            seek_entry(&[0x11, 0x4D, 0x9B, 0x74], 0),
            seek_entry(&[0x1C, 0x53, 0xBB, 0x6B], 0x10_0000),
        ]
        .concat(),
    );
    let cues_rel = sh2_rel + sh2_placeholder.len() as u64;

    // Pad SeekHead #1 and #2 entries to match placeholder lengths via fixed-size Void or exact build.
    let sh1_exact = make_sh1(info_rel, tracks_rel, sh2_rel);
    let delta1 = sh1_len as usize - sh1_exact.len();
    let pad_adj = ebml_elem(&[0xEC], &vec![0u8; (96 << 10) + delta1]);
    assert_eq!(
        sh1_exact.len() + pad_adj.len(),
        (sh1_len as usize) + pad.len()
    );

    let sh2_exact = ebml_elem(
        &[0x11, 0x4D, 0x9B, 0x74],
        &[
            seek_entry(&[0x11, 0x4D, 0x9B, 0x74], 0),
            seek_entry(&[0x1C, 0x53, 0xBB, 0x6B], cues_rel),
        ]
        .concat(),
    );
    let delta2 = sh2_placeholder.len() - sh2_exact.len();
    let sh2_pad = if delta2 > 0 {
        vec![0xEC; delta2] // unused gap before cues_rel
    } else {
        Vec::new()
    };

    let seg_payload = [sh1_exact, pad_adj, info, tracks, sh2_exact, sh2_pad, cues].concat();
    let file = [ebml_hdr, ebml_elem(&[0x18, 0x53, 0x80, 0x67], &seg_payload)].concat();

    let (port, task) = serve_range_bytes(file).await;
    let kfs = extract_keyframes_from_relay(port)
        .await
        .expect("chained SeekHead should locate Cues past 64 KiB");
    assert_eq!(kfs, vec![0.0, 7.5, 14.0, 22.5]);
    task.abort();
}

#[tokio::test]
async fn skips_large_leading_attachments_past_opening_window_to_find_cues() {
    // Layout with NO leading SeekHead: a 128 KiB Attachments element precedes
    // Info, Tracks, and Cues, pushing them past the 64 KiB opening window.
    let ebml_hdr = ebml_elem(
        &[0x1A, 0x45, 0xDF, 0xA3],
        &ebml_elem(&[0x42, 0x82], b"matroska"),
    );
    let attachments = ebml_elem(&[0x19, 0x41, 0xA4, 0x69], &vec![0xAB; 128 << 10]);
    let info = build_info_elem();
    let tracks = build_tracks_elem();
    let cues = build_cues_elem(&[0, 6_250, 13_500, 20_000]);
    let cluster = ebml_elem(&[0x1F, 0x43, 0xB6, 0x75], &[0u8; 32]);

    let seg_payload = [attachments, info, tracks, cues, cluster].concat();
    let file = [ebml_hdr, ebml_elem(&[0x18, 0x53, 0x80, 0x67], &seg_payload)].concat();

    let (port, task) = serve_range_bytes(file).await;
    let kfs = extract_keyframes_from_relay(port)
        .await
        .expect("bounded top-level skip should jump past 128 KiB Attachments to Cues");
    assert_eq!(kfs, vec![0.0, 6.25, 13.5, 20.0]);
    task.abort();
}
