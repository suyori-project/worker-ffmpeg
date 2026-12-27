//! Convert probe observations to URL-free, cacheable track metadata.
use suyori_contracts::{
    connectrpc::ConnectError,
    suyori::{
        common::v1::{DolbyVisionProfile, HdrProfile},
        plugin::v1::{ProbeMediaResponse, ProbedAudioTrack, ProbedSubtitleTrack},
    },
};

use super::{MAX_HLS_AUDIO_TRACKS, Probe, Stream};
use crate::{assets::is_font, plan::normalize_codec_name};

impl Probe {
    pub(crate) fn identify_webm(&mut self) {
        if self.format.format_name == "matroska,webm" {
            self.format.format_name = "webm".into();
        }
    }

    /// True only when this probe captured every fact required by `start()`
    /// without needing a second `Probe::source` call: video codec, dimensions,
    /// and bit depth; audio codec and channel count for every exposed audio
    /// track; subtitle codec names; and nonzero `extradata_size` for any font
    /// attachment streams.
    pub(crate) fn is_complete_for_transform(&self) -> bool {
        let Ok(video) = self.video() else {
            return false;
        };
        if video.bit_depth().is_none() {
            return false;
        }
        let mut audio_seen = 0usize;
        for s in &self.streams {
            match s.codec_type.as_str() {
                "audio" => {
                    if audio_seen < MAX_HLS_AUDIO_TRACKS
                        && (s.codec_name.is_empty() || s.channels == 0)
                    {
                        return false;
                    }
                    audio_seen += 1;
                }
                "subtitle" if s.codec_name.is_empty() => return false,
                "attachment" if is_font(s) && s.extradata_size == 0 => return false,
                _ => {}
            }
        }
        audio_seen > 0
    }

    pub(crate) fn metadata(&self) -> Result<ProbeMediaResponse, ConnectError> {
        let container = match self.format.format_name.as_str() {
            "" => return Err(ConnectError::data_loss("unknown media container")),
            "matroska,webm" | "matroska" => "mkv",
            "mov,mp4,m4a,3gp,3g2,mj2" => "mp4",
            name => name,
        };
        let mut result = ProbeMediaResponse {
            container: container.into(),
            duration_seconds: self
                .format
                .duration
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite() && *v > 0.0),
            ..Default::default()
        };
        if let Ok(video) = self.video() {
            let (hdr, dv) = video.dynamic_range();
            result.video_codec = Some(normalize_codec_name(&video.codec_name));
            result.width = Some(video.width);
            result.height = Some(video.height);
            result.bit_depth = video.bit_depth();
            result.hdr_profile = hdr.map(Into::into);
            result.dolby_vision_profile = dv.map(Into::into);
        }
        for stream in &self.streams {
            let stream_index = u32::try_from(stream.index)
                .map_err(|_| ConnectError::data_loss("invalid stream index"))?;
            let language =
                || tag(&stream.tags.language, 32).filter(|t| !t.eq_ignore_ascii_case("und"));
            let title = || tag(&stream.tags.title, 256);
            let is_default = stream.disposition.default != 0;
            match stream.codec_type.as_str() {
                "audio" => result.audio_tracks.push(ProbedAudioTrack {
                    stream_index,
                    codec: normalize_codec_name(&stream.codec_name),
                    channels: (stream.channels > 0).then_some(stream.channels),
                    language: language(),
                    title: title(),
                    is_default,
                    ..Default::default()
                }),
                "subtitle" => result.subtitle_tracks.push(ProbedSubtitleTrack {
                    stream_index,
                    codec: normalize_codec_name(&stream.codec_name),
                    language: language(),
                    title: title(),
                    forced: stream.disposition.forced != 0,
                    is_default,
                    hearing_impaired: stream.disposition.hearing_impaired != 0,
                    ..Default::default()
                }),
                "attachment" => {
                    result.attachment_count += 1;
                    result.embedded_font_count += u32::from(is_font(stream));
                }
                _ => {}
            }
        }
        Ok(result)
    }
}

fn tag(raw: &str, limit: usize) -> Option<String> {
    let text = raw.trim();
    (!text.is_empty() && !text.chars().any(char::is_control))
        .then(|| text.chars().take(limit).collect())
}

impl Stream {
    pub(crate) fn bit_depth(&self) -> Option<u32> {
        let raw = self
            .bits_per_raw_sample
            .parse()
            .ok()
            .filter(|d| (1..=32).contains(d));
        match (raw, self.pixel_depth()) {
            (Some(a), Some(b)) if a != b => None,
            (sample, format) => sample.or(format),
        }
    }

    fn pixel_depth(&self) -> Option<u32> {
        // Not all decoders set bits_per_raw_sample. Match known pixel formats,
        // never a bare number such as the chroma subsampling in yuv420p.
        let format = self
            .pix_fmt
            .strip_suffix("le")
            .or_else(|| self.pix_fmt.strip_suffix("be"))
            .unwrap_or(&self.pix_fmt);
        match format {
            "yuv420p" | "yuv422p" | "yuv444p" | "yuvj420p" | "yuvj422p" | "yuvj444p" | "nv12"
            | "nv21" | "gbrp" | "rgb24" | "gray" => Some(8),
            "p010" => Some(10),
            "p012" => Some(12),
            "p016" => Some(16),
            _ => {
                let (family, bits) = format.rsplit_once('p')?;
                if !matches!(
                    family,
                    "yuv420"
                        | "yuv422"
                        | "yuv444"
                        | "yuv440"
                        | "yuva420"
                        | "yuva422"
                        | "yuva444"
                        | "gbr"
                        | "gbra"
                ) {
                    return None;
                }
                bits.parse()
                    .ok()
                    .filter(|d| matches!(d, 9 | 10 | 12 | 14 | 16))
            }
        }
    }

    pub(crate) fn dynamic_range(&self) -> (Option<HdrProfile>, Option<DolbyVisionProfile>) {
        use DolbyVisionProfile::*;
        use HdrProfile::*;

        if let Some(dovi) = self
            .side_data_list
            .iter()
            .find(|s| s.side_data_type == "DOVI configuration record")
        {
            let base = match (dovi.dv_profile, dovi.dv_bl_signal_compatibility_id) {
                (Some(5), _) => Some(DOLBY_VISION_PROFILE_DV_ONLY),
                (Some(7 | 8), Some(1)) => Some(DOLBY_VISION_PROFILE_DV_HDR10),
                _ => None,
            };
            return (Some(HDR_PROFILE_DOLBY_VISION), base);
        }
        let hdr = match self.color_transfer.as_str() {
            "smpte2084"
                if self
                    .side_data_list
                    .iter()
                    .any(|s| s.side_data_type.contains("HDR10+")) =>
            {
                Some(HDR_PROFILE_HDR10_PLUS)
            }
            "smpte2084" => Some(HDR_PROFILE_HDR10),
            "arib-std-b67" => Some(HDR_PROFILE_HLG),
            "bt709" | "bt470m" | "bt470bg" | "smpte170m" | "iec61966-2-1" => Some(HDR_PROFILE_SDR),
            _ => None,
        };
        (hdr, None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn optional_observations_are_not_guessed_from_cover_images_or_unknown_fields() {
        let probe: Probe = serde_json::from_value(json!({
            "format":{"format_name":"matroska,webm","duration":"NaN"},
            "streams":[
                {"codec_type":"video","codec_name":"png","width":10,"height":10,"disposition":{"attached_pic":1}},
                {"codec_type":"video","codec_name":"hevc","width":300,"height":150,"pix_fmt":"yuv420p10le"},
                {"index":2,"codec_type":"audio","codec_name":"opus","tags":{"language":"und"}},
                {"index":3,"codec_type":"attachment","codec_name":"bin_data"}
            ]
        })).unwrap();
        let data = probe.metadata().unwrap();
        assert_eq!(data.video_codec.as_deref(), Some("hevc"));
        assert_eq!(data.bit_depth, Some(10));
        assert!(data.duration_seconds.is_none() && data.hdr_profile.is_none());
        assert!(data.audio_tracks[0].language.is_none() && data.audio_tracks[0].channels.is_none());
        assert_eq!((data.attachment_count, data.embedded_font_count), (1, 0));
    }

    #[test]
    fn depth_requires_trusted_fields_and_consistent_measurements() {
        for (format, raw, expected) in [
            ("yuv420p", "8", Some(8)),
            ("p010le", "", Some(10)),
            ("yuv420p10le", "10", Some(10)),
            ("yuv422p12be", "", Some(12)),
            ("", "10", Some(10)),
            ("yuv420p10le", "8", None),
            ("unsupportedp10", "0", None),
            ("", "", None),
        ] {
            let stream = Stream {
                pix_fmt: format.into(),
                bits_per_raw_sample: raw.into(),
                ..Default::default()
            };
            assert_eq!(stream.bit_depth(), expected);
        }
    }

    #[test]
    fn dolby_vision_precedes_pq_and_needs_positive_evidence_of_an_hdr10_base() {
        use DolbyVisionProfile::*;
        for (profile, compatibility, expected) in [
            (5, 0, Some(DOLBY_VISION_PROFILE_DV_ONLY)),
            (8, 1, Some(DOLBY_VISION_PROFILE_DV_HDR10)),
            (8, 4, None),
        ] {
            let track: Stream = serde_json::from_value(json!({
                "color_transfer":"smpte2084",
                "side_data_list":[{"side_data_type":"DOVI configuration record","dv_profile":profile,
                "dv_bl_signal_compatibility_id":compatibility}]
            })).unwrap();
            assert_eq!(
                track.dynamic_range(),
                (Some(HdrProfile::HDR_PROFILE_DOLBY_VISION), expected)
            );
        }
    }
}
