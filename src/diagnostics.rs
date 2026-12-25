//! Sanitized rejection classification, formatting, and structured logging.
//!
//! Never emits signed input URLs, query tokens, credentials, or upstream headers.
use std::process::ExitStatus;

use suyori_contracts::connectrpc::{ConnectError, ErrorCode};
use suyori_contracts::suyori::common::v1::DeliveryMode;

const MAX_REASON_LEN: usize = 256;
const MAX_LABEL_LEN: usize = 32;

/// High-level rejection bucket for structured logs and operator triage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RejectionCategory {
    PolicyRejection,
    CapacityExhausted,
    FontBudget,
    ProbeFailure,
    FfmpegStartup,
    OutputBudget,
    InvalidRequest,
    Timeout,
    UpstreamError,
    Internal,
}

impl RejectionCategory {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::PolicyRejection => "policy_rejection",
            Self::CapacityExhausted => "capacity_exhausted",
            Self::FontBudget => "font_budget",
            Self::ProbeFailure => "probe_failure",
            Self::FfmpegStartup => "ffmpeg_startup",
            Self::OutputBudget => "output_budget",
            Self::InvalidRequest => "invalid_request",
            Self::Timeout => "timeout",
            Self::UpstreamError => "upstream_error",
            Self::Internal => "internal",
        }
    }

    pub(crate) fn classify(err: &ConnectError) -> Self {
        let msg = err.message.as_deref().unwrap_or("").to_ascii_lowercase();
        if msg.contains("capacity reached") {
            return Self::CapacityExhausted;
        }
        if msg.contains("font budget") || msg.contains("font attachment") {
            return Self::FontBudget;
        }
        if msg.contains("scratch budget") || msg.contains("exceeded") && msg.contains("output") {
            return Self::OutputBudget;
        }
        if msg.contains("probe failed") || msg.contains("ffprobe") || msg.contains("media metadata")
        {
            return Self::ProbeFailure;
        }
        if msg.contains("ffmpeg") || msg.contains("no output produced") {
            return Self::FfmpegStartup;
        }
        if msg.contains("policy rejected")
            || msg.contains("bit-depth")
            || msg.contains("preserve_hdr")
            || msg.contains("preserve_ass")
            || msg.contains("cannot display extracted ass")
            || msg.contains("no usable video track")
            || msg.contains("no usable audio track")
        {
            return Self::PolicyRejection;
        }
        match err.code {
            ErrorCode::InvalidArgument => Self::InvalidRequest,
            ErrorCode::DeadlineExceeded => Self::Timeout,
            ErrorCode::ResourceExhausted => Self::CapacityExhausted,
            ErrorCode::FailedPrecondition => Self::PolicyRejection,
            ErrorCode::Unavailable => Self::UpstreamError,
            _ => Self::Internal,
        }
    }
}

/// Safe, non-identifying metadata captured during `StartTransformSession`.
#[derive(Debug, Default)]
pub(crate) struct StartRejectionContext {
    pub source_codec: Option<String>,
    pub source_bit_depth: Option<u32>,
    pub client_max_bit_depth: Option<u32>,
    pub client_platform: Option<String>,
    pub client_player_engine: Option<String>,
    pub planned_mode: Option<DeliveryMode>,
    pub allow_video_transcode: Option<bool>,
    pub preserve_hdr_metadata: Option<bool>,
    pub preserve_ass_subtitles: Option<bool>,
    pub probe_cache_hit: Option<bool>,
}

/// Emit a structured warning for a rejected `ProbeMedia` RPC without secrets.
pub(crate) fn log_probe_rejection(err: &ConnectError, active_probes: usize, max_sessions: u32) {
    let category = RejectionCategory::classify(err);
    let reason = sanitize_reason(err.message.as_deref());
    tracing::warn!(
        operation = "probe_media",
        category = category.as_str(),
        code = ?err.code,
        reason = %reason,
        active_probes,
        max_sessions,
        "probe_media rejected"
    );
}

/// Emit a structured warning for a rejected `StartTransformSession` RPC without secrets.
pub(crate) fn log_start_rejection(
    ctx: &StartRejectionContext,
    err: &ConnectError,
    active_sessions: usize,
    max_sessions: u32,
) {
    let category = RejectionCategory::classify(err);
    let reason = sanitize_reason(err.message.as_deref());
    let platform = ctx
        .client_platform
        .as_deref()
        .map(|s| sanitize_label(s, MAX_LABEL_LEN));
    let player_engine = ctx
        .client_player_engine
        .as_deref()
        .map(|s| sanitize_label(s, MAX_LABEL_LEN));
    let source_codec = ctx
        .source_codec
        .as_deref()
        .map(|s| sanitize_label(s, MAX_LABEL_LEN));
    tracing::warn!(
        operation = "start_transform_session",
        category = category.as_str(),
        code = ?err.code,
        reason = %reason,
        active_sessions,
        max_sessions,
        source_codec = source_codec.as_deref().unwrap_or(""),
        source_bit_depth = ctx.source_bit_depth,
        client_max_bit_depth = ctx.client_max_bit_depth,
        client_platform = platform.as_deref().unwrap_or(""),
        client_player_engine = player_engine.as_deref().unwrap_or(""),
        planned_mode = ctx.planned_mode.map(|m| format!("{m:?}")).unwrap_or_default(),
        allow_video_transcode = ctx.allow_video_transcode,
        preserve_hdr_metadata = ctx.preserve_hdr_metadata,
        preserve_ass_subtitles = ctx.preserve_ass_subtitles,
        probe_cache_hit = ctx.probe_cache_hit,
        "start_transform_session rejected"
    );
}

/// Format a subprocess exit status without leaking command lines or environment.
pub(crate) fn format_exit_status(status: ExitStatus) -> String {
    match status.code() {
        Some(code) => format!("exit code {code}"),
        None => "terminated by signal".into(),
    }
}

/// Strip URLs, query strings, credential/header assignments, and control chars.
pub(crate) fn sanitize_reason(raw: Option<&str>) -> String {
    let text = raw.unwrap_or("").trim();
    if text.is_empty() {
        return "unspecified error".into();
    }
    let mut out = Vec::new();
    let mut redact_next = false;
    for token in text.split_whitespace() {
        let lower = token.to_ascii_lowercase();
        if contains_url_scheme(&lower) {
            out.push("[redacted-url]");
            redact_next = false;
        } else if redact_next {
            out.push("[redacted]");
            redact_next = lower == "bearer" || lower == "basic";
        } else if looks_like_secret_assignment(&lower) {
            out.push("[redacted]");
            redact_next = lower.ends_with(':') || lower == "bearer" || lower == "basic";
        } else {
            out.push(token);
        }
    }
    let joined = out.join(" ");
    let cleaned: String = joined
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_REASON_LEN)
        .collect();
    if cleaned.is_empty() {
        "unspecified error".into()
    } else {
        cleaned
    }
}

fn sanitize_label(raw: &str, max_len: usize) -> String {
    raw.trim()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .take(max_len)
        .collect()
}

fn contains_url_scheme(lower: &str) -> bool {
    [
        "http://", "https://", "file://", "ws://", "wss://", "ftp://", "rtsp://",
    ]
    .iter()
    .any(|scheme| lower.contains(scheme))
}

fn looks_like_secret_assignment(lower: &str) -> bool {
    let trimmed = lower.trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-');
    if lower.starts_with("x-") && lower.contains(':') {
        return true;
    }
    [
        "token=",
        "sig=",
        "signature=",
        "authorization:",
        "authorization=",
        "cookie:",
        "cookie=",
        "set-cookie:",
        "bearer",
        "x-api-key",
        "x-auth",
        "x-token",
    ]
    .iter()
    .any(|prefix| {
        if *prefix == "bearer" {
            trimmed == "bearer"
        } else {
            lower.contains(prefix)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_reason_redacts_urls_tokens_and_headers() {
        let raw = "failed reading https://relay.example.test/media/secret?token=abc123&sig=xyz \
                   with Authorization: Bearer supersecret X-Custom-Auth: leak token=raw";
        let sanitized = sanitize_reason(Some(raw));
        assert!(!sanitized.contains("relay.example.test"));
        assert!(!sanitized.contains("abc123"));
        assert!(!sanitized.contains("sig=xyz"));
        assert!(!sanitized.contains("Authorization"));
        assert!(!sanitized.contains("supersecret"));
        assert!(!sanitized.contains("X-Custom-Auth"));
        assert!(!sanitized.contains("leak"));
        assert!(!sanitized.contains("token=raw"));
        assert!(sanitized.contains("[redacted-url]"));
        assert!(sanitized.contains("[redacted]"));
    }

    #[test]
    fn classify_distinguishes_rejection_categories() {
        let cases = [
            (
                ConnectError::resource_exhausted("transform capacity reached (4/4 slots in use)"),
                RejectionCategory::CapacityExhausted,
            ),
            (
                ConnectError::resource_exhausted("font budget exceeded: 40 > 32"),
                RejectionCategory::FontBudget,
            ),
            (
                ConnectError::data_loss("malformed font attachment: truncated extraction"),
                RejectionCategory::FontBudget,
            ),
            (
                ConnectError::failed_precondition(
                    "video policy rejected: 10-bit h264 exceeds client bit-depth limit (8-bit)",
                ),
                RejectionCategory::PolicyRejection,
            ),
            (
                ConnectError::unavailable("probe failed: ffprobe exited with exit code 1"),
                RejectionCategory::ProbeFailure,
            ),
            (
                ConnectError::unavailable("ffmpeg startup failed: exit code 1"),
                RejectionCategory::FfmpegStartup,
            ),
            (
                ConnectError::deadline_exceeded("transform startup timed out after 120s"),
                RejectionCategory::Timeout,
            ),
            (
                ConnectError::invalid_argument("invalid or disallowed media origin"),
                RejectionCategory::InvalidRequest,
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(RejectionCategory::classify(&err), expected, "{err:?}");
        }
    }

    #[test]
    fn sanitize_reason_bounds_length_and_removes_control_chars() {
        let long = format!("error\r\n{}", "a".repeat(500));
        let sanitized = sanitize_reason(Some(&long));
        assert!(sanitized.len() <= MAX_REASON_LEN);
        assert!(!sanitized.contains('\r') && !sanitized.contains('\n'));
        assert_eq!(sanitize_reason(None), "unspecified error");
        assert_eq!(sanitize_reason(Some("   ")), "unspecified error");
    }
}
