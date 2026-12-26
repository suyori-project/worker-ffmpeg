use super::*;
use crate::{DEFAULT_MAX_FONT_BYTES, DEFAULT_MAX_FONT_TOTAL_BYTES, DEFAULT_MAX_FONTS};
use serde_json::{Value, json};
use suyori_contracts::connectrpc::ErrorCode;

fn default_budget() -> FontBudget {
    FontBudget {
        max_fonts: DEFAULT_MAX_FONTS,
        max_font_bytes: DEFAULT_MAX_FONT_BYTES,
        max_font_total_bytes: DEFAULT_MAX_FONT_TOTAL_BYTES,
    }
}

fn plan_with(
    streams: Vec<Value>,
    preserve_ass: bool,
    budget: FontBudget,
) -> Result<Extraction, ConnectError> {
    let probe = serde_json::from_value(json!({"streams":streams})).unwrap();
    let client = ClientCapabilities {
        subtitle_formats: vec!["ass".into(), "webvtt".into()],
        ..Default::default()
    };
    Extraction::plan(&probe, &client, OutputFormat::Mp4, preserve_ass, &budget)
}

#[test]
fn default_budget_handles_styled_anime_mkv_above_legacy_cliffs() {
    let mut streams = vec![json!({"index": 0, "codec_type": "subtitle", "codec_name": "ass"})];
    for i in 1..=48 {
        streams.push(json!({
            "index": i,
            "codec_type": "attachment",
            "codec_name": "ttf",
            "extradata_size": 1024 * 1024
        }));
    }
    let extraction = plan_with(streams, true, default_budget()).unwrap();
    assert_eq!(extraction.fonts.len(), 48);
    assert_eq!(extraction.degraded_fonts(), 0);
}

#[test]
fn refuses_oversized_attachments_and_excessive_streams_when_strict() {
    let track = json!({"index":2,"codec_type":"subtitle","codec_name":"ass"});
    let font = json!({
        "index":3,
        "codec_type":"attachment",
        "codec_name":"ttf",
        "extradata_size": DEFAULT_MAX_FONT_BYTES + 1
    });
    for streams in [vec![track.clone(), font], vec![track; MAX_TRACKS + 1]] {
        assert_eq!(
            plan_with(streams, true, default_budget())
                .err()
                .unwrap()
                .code,
            ErrorCode::ResourceExhausted
        );
    }
}

#[test]
fn degrades_over_budget_fonts_when_policy_permits_and_retains_smaller_later_fonts() {
    let budget = FontBudget {
        max_fonts: 2,
        max_font_bytes: 1000,
        max_font_total_bytes: 1500,
    };
    let streams = vec![
        json!({"index": 1, "codec_type": "subtitle", "codec_name": "ass"}),
        json!({"index": 2, "codec_type": "attachment", "codec_name": "ttf", "extradata_size": 800}),
        json!({"index": 3, "codec_type": "attachment", "codec_name": "ttf", "extradata_size": 1200}),
        json!({"index": 4, "codec_type": "attachment", "codec_name": "otf", "extradata_size": 600}),
        json!({"index": 5, "codec_type": "attachment", "codec_name": "otf", "extradata_size": 200}),
    ];
    let strict = plan_with(streams.clone(), true, budget).err().unwrap();
    assert_eq!(strict.code, ErrorCode::ResourceExhausted);
    assert!(
        strict
            .message
            .unwrap_or_default()
            .contains("font budget exceeded")
    );

    let degraded = plan_with(streams, false, budget).unwrap();
    assert_eq!(degraded.fonts, vec![(2, 800), (4, 600)]);
    assert_eq!(degraded.degraded_fonts(), 2);
}

#[test]
fn malformed_attachment_size_is_rejected_even_when_degradation_allowed() {
    let streams = vec![
        json!({"index": 1, "codec_type": "subtitle", "codec_name": "ass"}),
        json!({"index": 2, "codec_type": "attachment", "codec_name": "ttf", "extradata_size": 4}),
    ];
    assert_eq!(
        plan_with(streams, false, default_budget())
            .err()
            .unwrap()
            .code,
        ErrorCode::DataLoss
    );
}

#[tokio::test]
async fn ttc_and_woff_fonts_publish_with_expected_extensions_and_mimes() {
    let streams = vec![
        json!({"index": 1, "codec_type": "subtitle", "codec_name": "ass"}),
        json!({"index": 2, "codec_type": "attachment", "codec_name": "none", "extradata_size": 16, "tags": {"mimetype": "font/collection"}}),
        json!({"index": 3, "codec_type": "attachment", "codec_name": "woff2", "extradata_size": 16}),
    ];
    let extraction = plan_with(streams, true, default_budget()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("font-2.bin"),
        b"ttcf\x00\x01\x00\x0012345678",
    )
    .await
    .unwrap();
    fs::write(
        dir.path().join("font-3.bin"),
        b"wOF2\x00\x01\x00\x0012345678",
    )
    .await
    .unwrap();
    let (fonts, files) = extraction
        .publish_fonts(dir.path(), "https://example.test")
        .await
        .unwrap();
    assert_eq!(
        fonts,
        vec![
            "https://example.test/font-2.ttc",
            "https://example.test/font-3.woff2"
        ]
    );
    assert_eq!(files.get("font-2.ttc"), Some(&"font/collection"));
    assert_eq!(files.get("font-3.woff2"), Some(&"font/woff2"));
}

#[tokio::test]
async fn invalid_attachment_signature_is_not_exposed() {
    let track = json!({"index":2,"codec_type":"subtitle","codec_name":"ass"});
    let font = json!({"index":3,"codec_type":"attachment","codec_name":"otf","extradata_size":12});
    let extraction = plan_with(vec![track, font], false, default_budget()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("font-3.bin"), b"not a font!!")
        .await
        .unwrap();
    let err = extraction
        .finish(dir.path(), "id", "https://example.test")
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataLoss);
}

#[tokio::test]
async fn staged_subtitles_publish_atomically_and_reject_invalid_without_exposing_files() {
    let streams = vec![
        json!({"index": 2, "codec_type": "subtitle", "codec_name": "ass"}),
        json!({"index": 3, "codec_type": "subtitle", "codec_name": "webvtt"}),
    ];
    let dir = tempfile::tempdir().unwrap();

    // Invalid WebVTT fails validation and leaves no published or staged files behind.
    let extraction = plan_with(streams.clone(), false, default_budget()).unwrap();
    assert!(extraction.has_subtitles());
    let (_, pending) = extraction.prepare_subtitles("s1", "https://example.test", vec![]);
    fs::write(dir.path().join("track-2.ass.part"), b"[Script Info]\n")
        .await
        .unwrap();
    fs::write(dir.path().join("track-3.vtt.part"), b"NOT_VTT_HEADER")
        .await
        .unwrap();
    let err = pending.validate_and_publish(dir.path()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataLoss);
    assert!(!dir.path().join("track-2.ass").exists());
    assert!(!dir.path().join("track-3.vtt").exists());
    assert!(!dir.path().join("track-2.ass.part").exists());
    assert!(!dir.path().join("track-3.vtt.part").exists());

    // Valid staged files rename atomically into their final names.
    let extraction = plan_with(streams, false, default_budget()).unwrap();
    let (_, pending) = extraction.prepare_subtitles("s2", "https://example.test", vec![]);
    fs::write(dir.path().join("track-2.ass.part"), b"[Script Info]\n")
        .await
        .unwrap();
    fs::write(
        dir.path().join("track-3.vtt.part"),
        b"WEBVTT\n\n00:00:00.000 --> 00:00:01.000\nhi\n",
    )
    .await
    .unwrap();
    let files = pending.validate_and_publish(dir.path()).await.unwrap();
    assert_eq!(files.len(), 2);
    assert!(dir.path().join("track-2.ass").exists());
    assert!(dir.path().join("track-3.vtt").exists());
    assert!(!dir.path().join("track-2.ass.part").exists());
    assert!(!dir.path().join("track-3.vtt.part").exists());
}

#[tokio::test]
async fn subtitle_limit_accepts_over_4_mib_and_rejects_over_16_mib() {
    assert_eq!(MAX_SUBTITLE_BYTES, 16 << 20);
    let streams = vec![json!({"index": 2, "codec_type": "subtitle", "codec_name": "ass"})];
    let dir = tempfile::tempdir().unwrap();

    // 5 MiB ASS track (> legacy 4 MiB cliff) must publish cleanly.
    let extraction = plan_with(streams.clone(), false, default_budget()).unwrap();
    let (_, pending) = extraction.prepare_subtitles("s-big", "https://example.test", vec![]);
    let mut five_mib = b"[Script Info]\n[Events]\nFormat: Layer, Start, End, Text\n".to_vec();
    five_mib.resize(5 << 20, b'a');
    fs::write(dir.path().join("track-2.ass.part"), &five_mib)
        .await
        .unwrap();
    let published = pending.validate_and_publish(dir.path()).await.unwrap();
    assert_eq!(published.len(), 1);
    assert_eq!(
        fs::metadata(dir.path().join("track-2.ass"))
            .await
            .unwrap()
            .len(),
        5 << 20
    );

    // 16 MiB + 1 byte must be rejected with ResourceExhausted.
    let extraction = plan_with(streams, false, default_budget()).unwrap();
    let (_, pending) = extraction.prepare_subtitles("s-too-big", "https://example.test", vec![]);
    let mut oversized = b"[Script Info]\n".to_vec();
    oversized.resize((MAX_SUBTITLE_BYTES as usize) + 1, b'x');
    fs::write(dir.path().join("track-2.ass.part"), &oversized)
        .await
        .unwrap();
    let err = pending.validate_and_publish(dir.path()).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::ResourceExhausted);
    assert!(!dir.path().join("track-2.ass.part").exists());
}

#[test]
fn progressive_snapshot_parser_enforces_complete_lines_and_headers() {
    // Styles Format line before [Events] is not ready yet.
    let styles_only =
        b"[Script Info]\n[V4+ Styles]\nFormat: Name, Fontname\nStyle: Default,Arial\n";
    assert!(extract_progressive_snapshot(styles_only, "ass").is_none());

    // [Events] + Format without any Dialogue line is NOT ready yet (prevents zero-cue snapshots).
    let no_nl = b"[Script Info]\n[Events]\nFormat: Layer, Start, End, Text";
    assert!(extract_progressive_snapshot(no_nl, "ass").is_none());
    let bare_format = b"[Script Info]\n[Events]\nFormat: Layer, Start, End, Text\n";
    assert!(extract_progressive_snapshot(bare_format, "ass").is_none());
    let format_plus_partial_dialogue =
        b"[Script Info]\n[Events]\nFormat: Layer, Start, End, Text\nDialogue: 0,0:00:10.00";
    assert!(extract_progressive_snapshot(format_plus_partial_dialogue, "ass").is_none());

    // Ready once at least one complete Dialogue line is present; partial trailing line is stripped.
    let with_partial = b"[Script Info]\r\n[Events]\r\nFormat: Layer, Start, End, Text\r\nDialogue: 0,0:00:10.00,0:00:12.00,Default,,0,0,0,,Hi\r\nDialogue: 0,0:00:14";
    let snap = extract_progressive_snapshot(with_partial, "ass").unwrap();
    assert_eq!(
        snap,
        b"[Script Info]\r\n[Events]\r\nFormat: Layer, Start, End, Text\r\nDialogue: 0,0:00:10.00,0:00:12.00,Default,,0,0,0,,Hi\r\n"
    );

    // UTF-8 BOM + Dialogue without Format still becomes ready.
    let bom_dialogue =
        b"\xef\xbb\xbf[Script Info]\n[Events]\nDialogue: 0,0:00:01.00,0:00:02.00,Default,,0,0,0,,Ok\n";
    assert_eq!(
        extract_progressive_snapshot(bom_dialogue, "ssa").unwrap(),
        bom_dialogue
    );

    // WebVTT requires WEBVTT header plus at least one complete cue block containing `-->`.
    assert!(extract_progressive_snapshot(b"WEBVTT\n", "vtt").is_none());
    assert!(extract_progressive_snapshot(b"WEBVTT\n\n", "vtt").is_none());
    assert!(extract_progressive_snapshot(b"WEBVTT\n\nNOTE header comment\n\n", "vtt").is_none());
    assert!(
        extract_progressive_snapshot(b"WEBVTT\n\n00:00.000 --> 00:01.000\nHalf", "vtt").is_none()
    );
    assert!(extract_progressive_snapshot(b"NOTVTT\n\n", "vtt").is_none());
    let partial_vtt = b"WEBVTT\n\n00:00.000 --> 00:01.000\nFirst\n\n00:02.000 --> 00:03.000\nHalf";
    assert_eq!(
        extract_progressive_snapshot(partial_vtt, "vtt").unwrap(),
        b"WEBVTT\n\n00:00.000 --> 00:01.000\nFirst\n\n"
    );
}

#[tokio::test]
async fn two_pass_merge_deduplicates_overlap_and_publishes_atomically() {
    let pass2_ass = concat!(
        "[Script Info]\nTitle: Episode\n\n[Events]\n",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
        "Dialogue: 0,0:00:00.00,0:00:02.00,Default,,0,0,0,,Intro\n",
        "Dialogue: 0,0:00:10.00,0:00:12.00,Default,,0,0,0,,Overlap A\n",
        "Dialogue: 0,0:00:18.00,0:00:20.00,Default,,0,0,0,,Overlap B\n",
    );
    let pass1_ass = concat!(
        "[Script Info]\nTitle: Episode\n\n[Events]\n",
        "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text\n",
        "Dialogue: 0,0:00:10.00,0:00:12.00,Default,,0,0,0,,Overlap A\n",
        "Dialogue: 0,0:00:18.00,0:00:20.00,Default,,0,0,0,,Overlap B\n",
        "Dialogue: 0,0:00:26.00,0:00:28.00,Default,,0,0,0,,Finale\n",
    );
    let merged_ass = String::from_utf8(merge_subtitle_passes(
        "ass",
        pass2_ass.as_bytes(),
        pass1_ass.as_bytes(),
    ))
    .unwrap();
    assert_eq!(merged_ass.matches("Intro").count(), 1);
    assert_eq!(merged_ass.matches("Overlap A").count(), 1);
    assert_eq!(merged_ass.matches("Overlap B").count(), 1);
    assert_eq!(merged_ass.matches("Finale").count(), 1);
    assert!(merged_ass.find("Intro").unwrap() < merged_ass.find("Overlap A").unwrap());
    assert!(merged_ass.find("Overlap B").unwrap() < merged_ass.find("Finale").unwrap());

    // Falls back to Pass 1 header if Pass 2 has no [Events] section.
    let merged_fallback =
        String::from_utf8(merge_subtitle_passes("ass", b"", pass1_ass.as_bytes())).unwrap();
    assert!(merged_fallback.contains("[Events]"));
    assert!(merged_fallback.contains("Finale"));

    let pass2_vtt = "WEBVTT\n\n00:00.000 --> 00:02.000\nIntro\n\n00:10.000 --> 00:12.000\nMid\n";
    let pass1_vtt = "WEBVTT\n\n00:10.000 --> 00:12.000\nMid\n\n00:24.000 --> 00:26.000\nEnd\n";
    let merged_vtt = String::from_utf8(merge_subtitle_passes(
        "vtt",
        pass2_vtt.as_bytes(),
        pass1_vtt.as_bytes(),
    ))
    .unwrap();
    assert!(merged_vtt.starts_with("WEBVTT\n"));
    assert_eq!(merged_vtt.matches("Intro").count(), 1);
    assert_eq!(merged_vtt.matches("Mid").count(), 1);
    assert_eq!(merged_vtt.matches("End").count(), 1);

    // End-to-end atomic merge_validate_and_publish cleans up .part, .backfill, .merged.
    let streams = vec![
        json!({"index": 2, "codec_type": "subtitle", "codec_name": "ass"}),
        json!({"index": 3, "codec_type": "subtitle", "codec_name": "webvtt"}),
    ];
    let dir = tempfile::tempdir().unwrap();
    let extraction = plan_with(streams, false, default_budget()).unwrap();
    let (_, pending) = extraction.prepare_subtitles("s-merge", "https://example.test", vec![]);
    fs::write(dir.path().join("track-2.ass.part"), pass1_ass)
        .await
        .unwrap();
    fs::write(dir.path().join("track-2.ass.backfill"), pass2_ass)
        .await
        .unwrap();
    fs::write(dir.path().join("track-3.vtt.part"), pass1_vtt)
        .await
        .unwrap();
    fs::write(dir.path().join("track-3.vtt.backfill"), pass2_vtt)
        .await
        .unwrap();
    let files = pending
        .merge_validate_and_publish(dir.path())
        .await
        .unwrap();
    assert_eq!(files.len(), 2);
    assert!(dir.path().join("track-2.ass").exists());
    assert!(dir.path().join("track-3.vtt").exists());
    for suffix in [".part", ".backfill", ".merged"] {
        assert!(!dir.path().join(format!("track-2.ass{suffix}")).exists());
        assert!(!dir.path().join(format!("track-3.vtt{suffix}")).exists());
    }
}
