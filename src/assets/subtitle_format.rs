//! Pure line-safe progressive snapshot extraction and two-pass merge logic for
//! ASS/SSA and WebVTT subtitle streams.
use std::collections::HashSet;

/// Extract a safe, line-complete progressive prefix from a growing staged `.part`
/// subtitle file. Never returns a partial trailing line or header-only prefix
/// without at least one complete cue (`Dialogue:` for ASS/SSA, `-->` for WebVTT).
pub(crate) fn extract_progressive_snapshot<'a>(raw: &'a [u8], format: &str) -> Option<&'a [u8]> {
    if format.eq_ignore_ascii_case("vtt") || format.eq_ignore_ascii_case("webvtt") {
        let trimmed = raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(raw);
        let rest = trimmed.strip_prefix(b"WEBVTT")?;
        if !matches!(rest.first(), Some(b'\n' | b'\r' | b' ' | b'\t')) {
            return None;
        }
        let end_lf = raw
            .windows(2)
            .rposition(|w| w == b"\n\n")
            .map(|idx| idx + 2);
        let end_crlf = raw
            .windows(4)
            .rposition(|w| w == b"\r\n\r\n")
            .map(|idx| idx + 4);
        let end = end_lf.into_iter().chain(end_crlf).max()?;
        let candidate = &raw[..end];
        let norm = normalize_newlines(&String::from_utf8_lossy(candidate));
        let (_, blocks) = split_vtt_blocks(&norm);
        let has_cue = blocks.iter().any(|block| {
            !block.starts_with("NOTE")
                && !block.starts_with("STYLE")
                && !block.starts_with("REGION")
                && block.lines().any(|line| line.contains("-->"))
        });
        return has_cue.then_some(candidate);
    }

    let last_nl = raw.iter().rposition(|&b| b == b'\n')?;
    let complete = &raw[..=last_nl];
    let text = String::from_utf8_lossy(complete);
    let mut in_events = false;
    for (idx, raw_line) in text.split('\n').enumerate() {
        let mut line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if idx == 0 {
            line = line.strip_prefix('\u{feff}').unwrap_or(line);
        }
        let trimmed = line.trim();
        if trimmed.eq_ignore_ascii_case("[events]") {
            in_events = true;
            continue;
        }
        if in_events {
            if starts_with_ignore_ascii_case(trimmed, "dialogue:") {
                return Some(complete);
            }
            if trimmed.starts_with('[') && trimmed.ends_with(']') {
                in_events = false;
            }
        }
    }
    None
}

/// Merge Pass 2 backfill (`0..start+overlap`) with Pass 1 resume window
/// (`start-20s..EOF`), removing exact duplicate events/cues from the overlap.
pub(crate) fn merge_subtitle_passes(format: &str, backfill: &[u8], pass1: &[u8]) -> Vec<u8> {
    if format.eq_ignore_ascii_case("vtt") || format.eq_ignore_ascii_case("webvtt") {
        merge_webvtt(backfill, pass1)
    } else {
        merge_ass(backfill, pass1)
    }
}

fn merge_ass(backfill: &[u8], pass1: &[u8]) -> Vec<u8> {
    let bf_text = String::from_utf8_lossy(backfill);
    let p1_text = String::from_utf8_lossy(pass1);
    let (bf_header, bf_events, bf_has_events) = split_ass_sections(&bf_text);
    let (p1_header, p1_events, p1_has_events) = split_ass_sections(&p1_text);

    let header = if bf_has_events {
        bf_header
    } else if p1_has_events {
        p1_header
    } else if !bf_header.is_empty() {
        bf_header
    } else {
        p1_header
    };

    let mut out = String::with_capacity(backfill.len().saturating_add(pass1.len()));
    for line in header {
        out.push_str(line);
        out.push('\n');
    }
    let mut emitted_from_pass2 = HashSet::with_capacity(bf_events.len());
    for line in bf_events {
        out.push_str(line);
        out.push('\n');
        emitted_from_pass2.insert(line);
    }
    for line in p1_events {
        if !emitted_from_pass2.contains(line) {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.into_bytes()
}

fn split_ass_sections(text: &str) -> (Vec<&str>, Vec<&str>, bool) {
    #[derive(PartialEq, Eq)]
    enum State {
        BeforeEvents,
        AfterEventsHeader,
        InEvents,
    }
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut state = State::BeforeEvents;
    let mut header = Vec::new();
    let mut events = Vec::new();
    for raw_line in text.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim();
        match state {
            State::BeforeEvents => {
                header.push(line);
                if trimmed.eq_ignore_ascii_case("[events]") {
                    state = State::AfterEventsHeader;
                }
            }
            State::AfterEventsHeader => {
                if trimmed.is_empty() {
                    continue;
                }
                if starts_with_ignore_ascii_case(trimmed, "format:") {
                    header.push(line);
                    state = State::InEvents;
                } else {
                    state = State::InEvents;
                    events.push(line);
                }
            }
            State::InEvents => {
                if !trimmed.is_empty() {
                    events.push(line);
                }
            }
        }
    }
    (header, events, state != State::BeforeEvents)
}

fn merge_webvtt(backfill: &[u8], pass1: &[u8]) -> Vec<u8> {
    let bf_norm = normalize_newlines(&String::from_utf8_lossy(backfill));
    let p1_norm = normalize_newlines(&String::from_utf8_lossy(pass1));
    let (bf_header, bf_blocks) = split_vtt_blocks(&bf_norm);
    let (p1_header, p1_blocks) = split_vtt_blocks(&p1_norm);

    let header = bf_header.or(p1_header).unwrap_or("WEBVTT");
    let mut out = String::with_capacity(backfill.len().saturating_add(pass1.len()));
    out.push_str(header);
    out.push('\n');

    let mut emitted_from_pass2 = HashSet::with_capacity(bf_blocks.len());
    for block in bf_blocks {
        out.push('\n');
        out.push_str(block);
        out.push('\n');
        emitted_from_pass2.insert(block);
    }
    for block in p1_blocks {
        if !emitted_from_pass2.contains(block) {
            out.push('\n');
            out.push_str(block);
            out.push('\n');
        }
    }
    out.into_bytes()
}

fn normalize_newlines(s: &str) -> String {
    let s = s.strip_prefix('\u{feff}').unwrap_or(s);
    s.replace("\r\n", "\n").replace('\r', "\n")
}

fn split_vtt_blocks(norm: &str) -> (Option<&str>, Vec<&str>) {
    let mut header = None;
    let mut blocks = Vec::new();
    for raw_block in norm.split("\n\n") {
        let block = raw_block.trim();
        if block.is_empty() {
            continue;
        }
        if header.is_none() && block.starts_with("WEBVTT") {
            header = Some(block);
        } else {
            blocks.push(block);
        }
    }
    (header, blocks)
}

fn starts_with_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .get(..needle.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(needle))
}
