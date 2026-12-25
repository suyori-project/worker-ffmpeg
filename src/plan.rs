//! Container-aware, policy-restricted transform selection.
use suyori_contracts::suyori::common::v1::{
    ClientCapabilities, DeliveryMode, HardwareAccelKind, HdrProfile,
};
use suyori_contracts::suyori::plugin::v1::{MediaStreamDescriptor, TransformPolicyLimits};

use DeliveryMode::*;
use HardwareAccelKind::HARDWARE_ACCEL_KIND_NONE as CPU;

/// An output transport supported by the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputFormat {
    /// Progressive fragmented MP4 for standard `mp4` clients.
    Mp4,
    /// Progressive fragmented MP4 for clients that advertise `fmp4`.
    FragmentedMp4,
    /// Progressive Matroska, preserving supported embedded tracks.
    Matroska,
    /// Progressive WebM for VP8, VP9 or AV1 with Opus/Vorbis.
    Webm,
    /// Progressive HLS with MPEG-TS segments (H.264 + AAC).
    Hls,
    /// Progressive HLS with fragmented MP4 segments (HEVC/AV1/VP9/H.264).
    HlsFmp4,
}

impl OutputFormat {
    pub(crate) fn filename(self) -> &'static str {
        match self {
            Self::Mp4 | Self::FragmentedMp4 => "stream.mp4",
            Self::Matroska => "stream.mkv",
            Self::Webm => "stream.webm",
            Self::Hls | Self::HlsFmp4 => "index.m3u8",
        }
    }

    pub(crate) fn container(self) -> &'static str {
        match self {
            Self::Mp4 | Self::FragmentedMp4 => "mp4",
            Self::Matroska => "mkv",
            Self::Webm => "webm",
            Self::Hls | Self::HlsFmp4 => "hls",
        }
    }

    pub(crate) fn is_hls(self) -> bool {
        matches!(self, Self::Hls | Self::HlsFmp4)
    }
}

/// A deterministic response to the client capability and policy intersection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransformPlan {
    /// Whether at least one compliant mode exists.
    pub feasible: bool,
    /// The least destructive feasible mode, or unspecified.
    pub planned_mode: DeliveryMode,
    /// Chosen video encoder family.
    pub planned_hw_accel: HardwareAccelKind,
    /// Human-readable policy decision. Never includes media URLs.
    pub reason: String,
    /// The chosen playable target.
    pub output: Option<OutputFormat>,
}

impl TransformPlan {
    fn reject(reason: &str) -> Self {
        Self {
            feasible: false,
            planned_mode: DELIVERY_MODE_UNSPECIFIED,
            planned_hw_accel: CPU,
            reason: reason.into(),
            output: None,
        }
    }
}

/// Select remux before audio transcode before video transcode. Descriptors do
/// not carry bit depth, so session startup checks the probed tracks separately.
pub fn plan_transform(
    source: &MediaStreamDescriptor,
    client: &ClientCapabilities,
    limits: &TransformPolicyLimits,
    available: &[HardwareAccelKind],
) -> TransformPlan {
    let hdr = normalized_hdr_profile(source.hdr_profile);
    let copy_video = matches_codec_any(
        &client.video_codecs,
        &client.supplemental_video_codecs,
        &source.video_codec,
    ) && (client.max_height == 0 || source.height <= client.max_height)
        && client_supports_hdr(client, hdr);
    let copy_audio = matches_codec_any(
        &client.audio_codecs,
        &client.supplemental_audio_codecs,
        &source.audio_codec,
    );
    let aac = matches_codec_any(
        &client.audio_codecs,
        &client.supplemental_audio_codecs,
        "aac",
    );

    for (mode, allowed, video, audio) in [
        (
            DELIVERY_MODE_LOSSLESS_REMUX,
            limits.allow_lossless_remux && copy_video && copy_audio,
            source.video_codec.as_str(),
            source.audio_codec.as_str(),
        ),
        (
            DELIVERY_MODE_AUDIO_TRANSCODE,
            limits.allow_audio_transcode && copy_video && aac,
            source.video_codec.as_str(),
            "aac",
        ),
        (
            DELIVERY_MODE_VIDEO_TRANSCODE,
            limits.allow_video_transcode
                && (client.max_bit_depth == 0 || client.max_bit_depth >= 8)
                && aac
                && matches_codec_any(
                    &client.video_codecs,
                    &client.supplemental_video_codecs,
                    "h264",
                ),
            "h264",
            "aac",
        ),
    ] {
        if !allowed {
            continue;
        }
        let Some(output) = choose_container(client, video, audio, mode) else {
            continue;
        };
        let mut encoder = CPU;
        if mode == DELIVERY_MODE_VIDEO_TRANSCODE {
            if limits.preserve_hdr_metadata && is_hdr_profile(hdr) {
                return TransformPlan::reject("preserve_hdr_metadata prevents video re-encoding");
            }
            if limits.preserve_ass_subtitles
                && output != OutputFormat::Matroska
                && !client_supports_ass(client)
            {
                return TransformPlan::reject(
                    "preserve_ass_subtitles requires a compatible subtitle renderer",
                );
            }
            let Some(&hw) = available
                .iter()
                .find(|&&a| a != CPU && a != HardwareAccelKind::HARDWARE_ACCEL_KIND_UNSPECIFIED)
                .or_else(|| available.iter().find(|&&a| a == CPU))
            else {
                return TransformPlan::reject("no configured video encoder was usable");
            };
            encoder = hw;
        }
        return TransformPlan {
            feasible: true,
            planned_mode: mode,
            planned_hw_accel: encoder,
            reason: format!("selected {mode:?} into {}", output.container()),
            output: Some(output),
        };
    }
    TransformPlan::reject("no policy-permitted client codec and container combination")
}

fn choose_container(
    client: &ClientCapabilities,
    video: &str,
    audio: &str,
    mode: DeliveryMode,
) -> Option<OutputFormat> {
    let (v, a) = (normalize_codec_name(video), normalize_codec_name(audio));
    let supports = |name: &str| {
        client
            .direct_containers
            .iter()
            .any(|c| c.eq_ignore_ascii_case(name))
    };
    if mode == DELIVERY_MODE_VIDEO_TRANSCODE && supports("hls") {
        return Some(OutputFormat::Hls);
    }
    let matroska = supports("mkv") || supports("matroska");
    if matroska && !html5_web(client) {
        return Some(OutputFormat::Matroska);
    }
    if supports("webm")
        && matches!(v.as_str(), "vp8" | "vp9" | "av1")
        && matches!(a.as_str(), "vorbis" | "opus")
    {
        return Some(OutputFormat::Webm);
    }
    if matches!(v.as_str(), "h264" | "hevc" | "av1" | "vp9")
        && matches!(a.as_str(), "aac" | "ac3" | "eac3" | "opus" | "mp3")
    {
        if supports("mp4") {
            return Some(OutputFormat::Mp4);
        }
        if supports("fmp4") {
            return Some(OutputFormat::FragmentedMp4);
        }
    }
    // The browser's Matroska demuxer supports a subset of its codec list.
    // Use it only when no compatible WebM or MP4 target is available.
    if matroska && matches!(v.as_str(), "vp9" | "av1") && a == "opus" {
        return Some(OutputFormat::Matroska);
    }
    if supports("hls") {
        if v == "h264" && a == "aac" {
            return Some(OutputFormat::Hls);
        }
        if matches!(v.as_str(), "h264" | "hevc" | "av1" | "vp9")
            && matches!(a.as_str(), "aac" | "ac3" | "eac3" | "opus" | "mp3")
        {
            return Some(OutputFormat::HlsFmp4);
        }
    }
    None
}

pub(crate) fn client_supports_ass(client: &ClientCapabilities) -> bool {
    client
        .subtitle_formats
        .iter()
        .any(|s| matches!(s.trim().to_ascii_lowercase().as_str(), "ass" | "ssa"))
        || client
            .supported_subtitle_renderers
            .iter()
            .any(|r| matches!(r.trim().to_ascii_lowercase().as_str(), "jassub" | "libass"))
}

fn html5_web(client: &ClientCapabilities) -> bool {
    client.platform.trim().eq_ignore_ascii_case("web")
        && client
            .player_engine
            .trim()
            .eq_ignore_ascii_case("html5-video")
}

/// Return the effective maximum video bit depth enforced for a client and codec.
/// Returns `None` when the client specifies no limit.
pub(crate) fn effective_depth_limit(client: &ClientCapabilities, codec: &str) -> Option<u32> {
    let limit = if html5_web(client) && normalize_codec_name(codec) == "h264" {
        match client.max_bit_depth {
            0 => 8,
            other => other.min(8),
        }
    } else {
        client.max_bit_depth
    };
    (limit > 0).then_some(limit)
}

/// Check actual video before copying it and before publishing a session.
/// A single client-wide ceiling cannot express the HTML5 player's AVC limit.
pub(crate) fn accepts_depth(client: &ClientCapabilities, codec: &str, depth: Option<u32>) -> bool {
    match effective_depth_limit(client, codec) {
        None => true,
        Some(limit) => depth.is_some_and(|bits| bits <= limit),
    }
}

pub(crate) fn format_depth_limit(client: &ClientCapabilities, codec: &str) -> String {
    match effective_depth_limit(client, codec) {
        None => "unlimited".into(),
        Some(limit) if html5_web(client) && normalize_codec_name(codec) == "h264" => {
            format!("{limit}-bit (html5-video H.264 limit)")
        }
        Some(limit) => format!("{limit}-bit"),
    }
}

fn normalized_hdr_profile(raw: suyori_contracts::buffa::EnumValue<HdrProfile>) -> HdrProfile {
    match raw.as_known() {
        Some(HdrProfile::HDR_PROFILE_UNSPECIFIED) | None => HdrProfile::HDR_PROFILE_SDR,
        Some(other) => other,
    }
}

pub(crate) fn is_hdr_profile(profile: HdrProfile) -> bool {
    matches!(
        profile,
        HdrProfile::HDR_PROFILE_HDR10
            | HdrProfile::HDR_PROFILE_HDR10_PLUS
            | HdrProfile::HDR_PROFILE_DOLBY_VISION
            | HdrProfile::HDR_PROFILE_HLG
    )
}

fn client_supports_hdr(client: &ClientCapabilities, required: HdrProfile) -> bool {
    if client.supports_tone_mapping {
        return true;
    }
    if client.hdr_profiles.is_empty() {
        return required == HdrProfile::HDR_PROFILE_SDR;
    }
    client
        .hdr_profiles
        .iter()
        .any(|p| normalized_hdr_profile(*p) == required)
}

fn matches_codec_any(primary: &[String], supplemental: &[String], required: &str) -> bool {
    matches_codec(primary, required) || matches_codec(supplemental, required)
}

fn matches_codec(supported: &[String], required: &str) -> bool {
    let target = required.trim();
    if target.is_empty() || supported.is_empty() {
        return false;
    }
    supported
        .iter()
        .any(|candidate| codec_alias_matches(candidate, target))
}

fn codec_alias_matches(candidate: &str, target: &str) -> bool {
    normalize_codec_name(candidate) == normalize_codec_name(target)
}

pub(crate) fn normalize_codec_name(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "h264" | "avc" | "avc1" | "x264" => "h264".to_owned(),
        "h265" | "hevc" | "hev1" | "hvc1" | "x265" => "hevc".to_owned(),
        "av01" | "av1" => "av1".to_owned(),
        "ac-3" | "ac3" => "ac3".to_owned(),
        "e-ac-3" | "ec-3" | "eac3" => "eac3".to_owned(),
        other => other.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn web() -> ClientCapabilities {
        ClientCapabilities {
            platform: " Web ".into(),
            player_engine: " HTML5-Video ".into(),
            direct_containers: vec!["mkv".into(), "mp4".into(), "webm".into()],
            video_codecs: vec!["avc1".into(), "hvc1".into(), "vp9".into(), "av01".into()],
            audio_codecs: vec!["aac".into(), "opus".into()],
            subtitle_formats: vec!["ass".into()],
            max_bit_depth: 10,
            ..Default::default()
        }
    }

    #[test]
    fn web_remux_prefers_playable_targets_and_limits_matroska_fallback() {
        let mut client = web();
        let mode = DELIVERY_MODE_LOSSLESS_REMUX;
        for codec in ["vp9", "av01"] {
            assert_eq!(
                choose_container(&client, codec, "opus", mode),
                Some(OutputFormat::Webm)
            );
        }
        for codec in ["avc", "hvc1"] {
            assert_eq!(
                choose_container(&client, codec, "aac", mode),
                Some(OutputFormat::Mp4)
            );
        }
        client.direct_containers = vec!["matroska".into()];
        for codec in ["vp9", "av1"] {
            assert_eq!(
                choose_container(&client, codec, "opus", mode),
                Some(OutputFormat::Matroska)
            );
            assert_eq!(choose_container(&client, codec, "aac", mode), None);
        }
        for codec in ["avc1", "hevc", "vp8"] {
            assert_eq!(choose_container(&client, codec, "opus", mode), None);
        }
        client.player_engine = "libmpv".into();
        client.direct_containers.push("mp4".into());
        assert_eq!(
            choose_container(&client, "hevc", "aac", mode),
            Some(OutputFormat::Matroska)
        );
    }

    #[test]
    fn depth_limits_apply_only_to_the_selected_codec_and_player() {
        let mut client = web();
        for codec in ["avc", "avc1", "h264", "x264"] {
            assert!(!accepts_depth(&client, codec, Some(10)));
            assert!(accepts_depth(&client, codec, Some(8)));
        }
        for codec in ["hevc", "vp9", "av1"] {
            assert!(accepts_depth(&client, codec, Some(10)));
            assert!(!accepts_depth(&client, codec, Some(12)));
            assert!(!accepts_depth(&client, codec, None));
        }
        client.max_bit_depth = 0;
        assert!(accepts_depth(&client, "hevc", None));
        assert!(!accepts_depth(&client, "h264", Some(10)));
        client.player_engine = "libmpv".into();
        assert!(accepts_depth(&client, "h264", Some(10)));
        client.max_bit_depth = 8;
        assert!(!accepts_depth(&client, "hevc", Some(10)));
        assert!(!accepts_depth(&client, "h264", None));
    }
}
