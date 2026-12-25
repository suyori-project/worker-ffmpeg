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
