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
    /// Seekable fragmented MP4.
    Mp4,
    /// Matroska, preserving supported embedded tracks.
    Matroska,
    /// WebM for VP8, VP9 or AV1 with Opus/Vorbis.
    Webm,
    /// HLS with H.264 video and AAC audio.
    Hls,
}

impl OutputFormat {
    pub(crate) fn filename(self) -> &'static str {
        match self {
            Self::Mp4 => "stream.mp4",
            Self::Matroska => "stream.mkv",
            Self::Webm => "stream.webm",
            Self::Hls => "index.m3u8",
        }
    }

    pub(crate) fn container(self) -> &'static str {
        match self {
            Self::Mp4 => "mp4",
            Self::Matroska => "mkv",
            Self::Webm => "webm",
            Self::Hls => "hls",
        }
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

/// Select remux before audio transcode before video transcode. A failed selection
/// is explicit, including when the client cannot consume the available targets.
pub fn plan_transform(
    source: &MediaStreamDescriptor,
    client: &ClientCapabilities,
    limits: &TransformPolicyLimits,
    available: &[HardwareAccelKind],
) -> TransformPlan {
    let hdr = normalized_hdr_profile(source.hdr_profile);
    let copy_video = matches_codec(&client.video_codecs, &source.video_codec)
        && (client.max_height == 0 || source.height <= client.max_height)
        && client_supports_hdr(client, hdr);
    let copy_audio = matches_codec(&client.audio_codecs, &source.audio_codec);
    let aac = matches_codec(&client.audio_codecs, "aac");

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
            limits.allow_video_transcode && aac && matches_codec(&client.video_codecs, "h264"),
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
                && !client
                    .subtitle_formats
                    .iter()
                    .any(|s| matches!(s.to_ascii_lowercase().as_str(), "ass" | "ssa"))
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
    if supports("mkv") || supports("matroska") {
        return Some(OutputFormat::Matroska);
    }
    if supports("webm")
        && matches!(v.as_str(), "vp8" | "vp9" | "av1")
        && matches!(a.as_str(), "vorbis" | "opus")
    {
        return Some(OutputFormat::Webm);
    }
    if (supports("mp4") || supports("fmp4"))
        && matches!(v.as_str(), "h264" | "hevc" | "av1" | "vp9")
        && matches!(a.as_str(), "aac" | "ac3" | "eac3" | "opus" | "mp3")
    {
        return Some(OutputFormat::Mp4);
    }
    if supports("hls") && v == "h264" && a == "aac" {
        return Some(OutputFormat::Hls);
    }
    None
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
    if client.hdr_profiles.is_empty() {
        return required == HdrProfile::HDR_PROFILE_SDR;
    }
    client
        .hdr_profiles
        .iter()
        .any(|p| normalized_hdr_profile(*p) == required)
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
