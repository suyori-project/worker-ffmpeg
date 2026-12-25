//! Upfront VOD HLS playlist synthesis and segment boundary calculation.
use crate::DEFAULT_HLS_SEGMENT_SECS;

/// Target VOD HLS segment duration in seconds (`6.0s`).
pub(crate) const HLS_TARGET_SEGMENT_SECS: f64 = DEFAULT_HLS_SEGMENT_SECS as f64;
/// Minimum trailing segment duration; shorter tails fold into the prior segment.
pub(crate) const MIN_FINAL_SEGMENT_SECS: f64 = 0.5;

/// Immutable upfront VOD HLS playlist covering the full episode timeline.
#[derive(Debug, Clone)]
pub(crate) struct VodPlaylist {
    /// Segment boundaries `[s_0, s_1, ..., s_N]` where `s_0 = 0.0` and `s_N = duration`.
    boundaries: Vec<f64>,
    #[cfg(test)]
    target_duration: u32,
    m3u8: String,
}

impl VodPlaylist {
    /// Build a uniform `target_secs` grid for `VideoTranscode` (or fallback).
    pub(crate) fn uniform(duration: f64, target_secs: f64) -> Self {
        let total = sanitize_duration(duration);
        let step = if target_secs.is_finite() && target_secs >= 1.0 {
            target_secs
        } else {
            HLS_TARGET_SEGMENT_SECS
        };
        let mut boundaries = vec![0.0];
        let mut cursor = step;
        while cursor < total {
            if total - cursor < MIN_FINAL_SEGMENT_SECS {
                break;
            }
            boundaries.push(cursor);
            cursor += step;
        }
        boundaries.push(total);
        Self::from_boundaries(boundaries)
    }

    /// Greedily group sorted source video keyframes into `~target_secs` segments.
    pub(crate) fn from_keyframes(duration: f64, keyframes: &[f64], target_secs: f64) -> Self {
        let total = sanitize_duration(duration);
        let step = if target_secs.is_finite() && target_secs >= 1.0 {
            target_secs
        } else {
            HLS_TARGET_SEGMENT_SECS
        };
        let mut sorted: Vec<f64> = keyframes
            .iter()
            .copied()
            .filter(|t| t.is_finite() && *t > 0.0 && *t < total)
            .collect();
        sorted.sort_by(f64::total_cmp);
        sorted.dedup_by(|a, b| (*a - *b).abs() < 1e-4);

        if sorted.is_empty() {
            return Self::uniform(total, step);
        }

        let mut boundaries = vec![0.0];
        let mut seg_start = 0.0;
        for kf in sorted {
            if kf - seg_start >= step && total - kf >= MIN_FINAL_SEGMENT_SECS {
                boundaries.push(kf);
                seg_start = kf;
            }
        }
        boundaries.push(total);
        Self::from_boundaries(boundaries)
    }

    fn from_boundaries(boundaries: Vec<f64>) -> Self {
        let mut max_dur = 1.0f64;
        for pair in boundaries.windows(2) {
            let dur = (pair[1] - pair[0]).max(0.001);
            if dur > max_dur {
                max_dur = dur;
            }
        }
        let target_duration = (max_dur.ceil() as u32).max(1);
        let mut m3u8 = format!(
            "#EXTM3U\n\
             #EXT-X-VERSION:7\n\
             #EXT-X-TARGETDURATION:{target_duration}\n\
             #EXT-X-MEDIA-SEQUENCE:0\n\
             #EXT-X-PLAYLIST-TYPE:VOD\n\
             #EXT-X-INDEPENDENT-SEGMENTS\n\
             #EXT-X-MAP:URI=\"init.mp4\"\n"
        );
        for (idx, pair) in boundaries.windows(2).enumerate() {
            let dur = (pair[1] - pair[0]).max(0.001);
            m3u8.push_str(&format!("#EXTINF:{dur:.6},\nseg_{idx:05}.m4s\n"));
        }
        m3u8.push_str("#EXT-X-ENDLIST\n");
        Self {
            boundaries,
            #[cfg(test)]
            target_duration,
            m3u8,
        }
    }

    pub(crate) fn segment_count(&self) -> usize {
        self.boundaries.len().saturating_sub(1)
    }

    pub(crate) fn segment_start(&self, idx: usize) -> Option<f64> {
        (idx < self.segment_count()).then(|| self.boundaries[idx])
    }

    pub(crate) fn segment_for_position(&self, pos_secs: f64) -> usize {
        let count = self.segment_count();
        if count <= 1 || !pos_secs.is_finite() || pos_secs <= 0.0 {
            return 0;
        }
        let mut chosen = 0usize;
        for (idx, &boundary) in self.boundaries.iter().enumerate().take(count) {
            if boundary <= pos_secs + 1e-6 {
                chosen = idx;
            } else {
                break;
            }
        }
        chosen.min(count - 1)
    }

    pub(crate) fn m3u8(&self) -> &str {
        &self.m3u8
    }

    #[cfg(test)]
    pub(crate) fn boundaries(&self) -> &[f64] {
        &self.boundaries
    }

    #[cfg(test)]
    pub(crate) fn target_duration(&self) -> u32 {
        self.target_duration
    }
}

fn sanitize_duration(duration: f64) -> f64 {
    if duration.is_finite() && duration > 0.0 {
        duration
    } else {
        HLS_TARGET_SEGMENT_SECS
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uniform_grid_folds_tiny_tail_and_renders_complete_vod_playlist() {
        let folded = VodPlaylist::uniform(12.2, 6.0);
        assert_eq!(folded.boundaries(), &[0.0, 6.0, 12.2]);
        assert_eq!(folded.segment_count(), 2);
        assert_eq!(folded.target_duration(), 7);
        assert!(folded.m3u8().contains("#EXT-X-VERSION:7"));
        assert!(folded.m3u8().contains("#EXT-X-PLAYLIST-TYPE:VOD"));
        assert!(folded.m3u8().contains("#EXT-X-INDEPENDENT-SEGMENTS"));
        assert!(folded.m3u8().contains("#EXT-X-MAP:URI=\"init.mp4\""));
        assert!(folded.m3u8().contains("#EXTINF:6.000000,\nseg_00000.m4s\n"));
        assert!(folded.m3u8().contains("#EXTINF:6.200000,\nseg_00001.m4s\n"));
        assert!(folded.m3u8().ends_with("#EXT-X-ENDLIST\n"));

        let kept = VodPlaylist::uniform(12.5, 6.0);
        assert_eq!(kept.boundaries(), &[0.0, 6.0, 12.0, 12.5]);
        assert_eq!(kept.segment_count(), 3);

        let short = VodPlaylist::uniform(3.25, 6.0);
        assert_eq!(short.boundaries(), &[0.0, 3.25]);
        assert_eq!(short.segment_count(), 1);
    }

    #[test]
    fn greedy_keyframe_grouping_aligns_boundaries_and_clamps_resume_position() {
        let keyframes = [0.0, 2.5, 5.0, 7.5, 10.0, 14.0, 19.5, 24.0, 29.8];
        let playlist = VodPlaylist::from_keyframes(30.0, &keyframes, 6.0);
        // 0 -> 7.5 (7.5s), 7.5 -> 14.0 (6.5s), 14.0 -> 24.0 (10.0s), 24.0 -> 30.0 (6.0s; 29.8 folded)
        assert_eq!(playlist.boundaries(), &[0.0, 7.5, 14.0, 24.0, 30.0]);
        assert_eq!(playlist.target_duration(), 10);
        assert_eq!(playlist.segment_for_position(0.0), 0);
        assert_eq!(playlist.segment_for_position(7.4), 0);
        assert_eq!(playlist.segment_for_position(7.5), 1);
        assert_eq!(playlist.segment_for_position(15.0), 2);
        assert_eq!(playlist.segment_for_position(999.0), 3);
    }
}
