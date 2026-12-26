//! Bounded, short-TTL in-memory probe cache for `ProbeMedia` -> `StartTransformSession`.
//!
//! Keys store only SHA-256 digests of the validated internal relay origin, path,
//! and sorted request headers — never raw URLs, query tokens, or header values.
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::probe::Probe;

/// Maximum number of cached probe observations retained in memory.
pub(crate) const DEFAULT_PROBE_CACHE_CAPACITY: usize = 128;
/// Default reuse window between `ProbeMedia` and `StartTransformSession`.
pub(crate) const DEFAULT_PROBE_CACHE_TTL: Duration = Duration::from_secs(30);

/// Non-reversible source identity key (origin + path digest, sorted headers digest).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ProbeCacheKey {
    origin_path_digest: [u8; 32],
    headers_digest: [u8; 32],
}

impl ProbeCacheKey {
    /// Derive a key from validated URL origin/path (excluding query/fragment)
    /// and sorted lowercase `(header_name, header_value)` pairs.
    pub(crate) fn compute(origin: &str, path: &str, headers: &[(String, String)]) -> Self {
        let mut op = Sha256::new();
        op.update(b"suyori-probe-origin-path-v1\0");
        op.update((origin.len() as u64).to_be_bytes());
        op.update(origin.as_bytes());
        op.update((path.len() as u64).to_be_bytes());
        op.update(path.as_bytes());

        let mut sorted: Vec<(&str, &str)> = headers
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        sorted.sort_unstable();

        let mut hd = Sha256::new();
        hd.update(b"suyori-probe-headers-v1\0");
        for (name, value) in sorted {
            hd.update((name.len() as u64).to_be_bytes());
            hd.update(name.as_bytes());
            hd.update((value.len() as u64).to_be_bytes());
            hd.update(value.as_bytes());
        }

        Self {
            origin_path_digest: op.finalize().into(),
            headers_digest: hd.finalize().into(),
        }
    }
}

struct CachedProbe {
    probe: Arc<Probe>,
    declared_size: u64,
    observed_size: u64,
    expires_at: Instant,
    last_access: u64,
}

impl CachedProbe {
    fn matches_size(&self, requested_size: u64) -> bool {
        if requested_size == 0 {
            return true;
        }
        if self.observed_size > 0 && self.observed_size != requested_size {
            return false;
        }
        if self.declared_size > 0 && self.declared_size != requested_size {
            return false;
        }
        true
    }
}

struct CachedKeyframes {
    keyframes: Option<Arc<[f64]>>,
    declared_size: u64,
    expires_at: Instant,
    last_access: u64,
}

impl CachedKeyframes {
    fn matches_size(&self, requested_size: u64) -> bool {
        requested_size == 0 || self.declared_size == 0 || self.declared_size == requested_size
    }
}

struct CacheState {
    entries: HashMap<ProbeCacheKey, CachedProbe>,
    keyframes: HashMap<ProbeCacheKey, CachedKeyframes>,
    clock_seq: u64,
}

/// Bounded LRU-ish + TTL cache shared across RPC handlers in `WorkerFfmpegPlugin`.
pub(crate) struct ProbeCache {
    capacity: usize,
    ttl: Duration,
    state: Mutex<CacheState>,
}

impl Default for ProbeCache {
    fn default() -> Self {
        Self::with_policy(DEFAULT_PROBE_CACHE_CAPACITY, DEFAULT_PROBE_CACHE_TTL)
    }
}

impl ProbeCache {
    pub(crate) fn with_policy(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity,
            ttl,
            state: Mutex::new(CacheState {
                entries: HashMap::new(),
                keyframes: HashMap::new(),
                clock_seq: 0,
            }),
        }
    }

    /// Insert a probe only if it captured complete transform-planning facts
    /// and neither the cache TTL nor `source_expiry` has already elapsed.
    pub(crate) async fn insert(
        &self,
        key: ProbeCacheKey,
        probe: Arc<Probe>,
        declared_size: u64,
        observed_size: u64,
        source_expiry: Option<SystemTime>,
    ) {
        if self.capacity == 0 || self.ttl.is_zero() || !probe.is_complete_for_transform() {
            return;
        }
        let Some(effective_ttl) = self.effective_ttl(source_expiry) else {
            return;
        };
        let now = Instant::now();
        let mut state = self.state.lock().await;
        state.entries.retain(|_, entry| entry.expires_at > now);
        if !state.entries.contains_key(&key)
            && state.entries.len() >= self.capacity
            && let Some(oldest_key) = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.last_access)
                .map(|(k, _)| *k)
        {
            state.entries.remove(&oldest_key);
        }
        state.clock_seq = state.clock_seq.saturating_add(1);
        let seq = state.clock_seq;
        state.entries.insert(
            key,
            CachedProbe {
                probe,
                declared_size,
                observed_size,
                expires_at: now + effective_ttl,
                last_access: seq,
            },
        );
    }

    /// Return a cached probe only when present, unexpired, size-consistent, and complete.
    pub(crate) async fn get(&self, key: &ProbeCacheKey, requested_size: u64) -> Option<Arc<Probe>> {
        let now = Instant::now();
        let mut state = self.state.lock().await;
        let expired = state
            .entries
            .get(key)
            .is_some_and(|entry| entry.expires_at <= now);
        if expired {
            state.entries.retain(|_, entry| entry.expires_at > now);
            return None;
        }
        let valid = state.entries.get(key).is_some_and(|entry| {
            entry.matches_size(requested_size) && entry.probe.is_complete_for_transform()
        });
        if !valid {
            return None;
        }
        state.clock_seq = state.clock_seq.saturating_add(1);
        let seq = state.clock_seq;
        let entry = state.entries.get_mut(key)?;
        entry.last_access = seq;
        Some(Arc::clone(&entry.probe))
    }

    /// Cache parsed container keyframes (including `None` for unindexed sources)
    /// under `key` with the same bounded LRU + TTL policy.
    pub(crate) async fn insert_keyframes(
        &self,
        key: ProbeCacheKey,
        keyframes: Option<Vec<f64>>,
        declared_size: u64,
        source_expiry: Option<SystemTime>,
    ) {
        if self.capacity == 0 || self.ttl.is_zero() {
            return;
        }
        let Some(effective_ttl) = self.effective_ttl(source_expiry) else {
            return;
        };
        let now = Instant::now();
        let mut state = self.state.lock().await;
        state.keyframes.retain(|_, entry| entry.expires_at > now);
        if !state.keyframes.contains_key(&key)
            && state.keyframes.len() >= self.capacity
            && let Some(oldest_key) = state
                .keyframes
                .iter()
                .min_by_key(|(_, entry)| entry.last_access)
                .map(|(k, _)| *k)
        {
            state.keyframes.remove(&oldest_key);
        }
        state.clock_seq = state.clock_seq.saturating_add(1);
        let seq = state.clock_seq;
        state.keyframes.insert(
            key,
            CachedKeyframes {
                keyframes: keyframes.map(Arc::<[f64]>::from),
                declared_size,
                expires_at: now + effective_ttl,
                last_access: seq,
            },
        );
    }

    /// Return cached container keyframes (`Some(Some(kfs))` or `Some(None)`) when
    /// present, unexpired, and size-consistent; returns `None` on cache miss.
    pub(crate) async fn get_keyframes(
        &self,
        key: &ProbeCacheKey,
        requested_size: u64,
    ) -> Option<Option<Arc<[f64]>>> {
        let now = Instant::now();
        let mut state = self.state.lock().await;
        let expired = state
            .keyframes
            .get(key)
            .is_some_and(|entry| entry.expires_at <= now);
        if expired {
            state.keyframes.retain(|_, entry| entry.expires_at > now);
            return None;
        }
        let valid = state
            .keyframes
            .get(key)
            .is_some_and(|entry| entry.matches_size(requested_size));
        if !valid {
            return None;
        }
        state.clock_seq = state.clock_seq.saturating_add(1);
        let seq = state.clock_seq;
        let entry = state.keyframes.get_mut(key)?;
        entry.last_access = seq;
        Some(entry.keyframes.as_ref().map(Arc::clone))
    }

    fn effective_ttl(&self, source_expiry: Option<SystemTime>) -> Option<Duration> {
        match source_expiry {
            Some(expiry) => match expiry.duration_since(SystemTime::now()) {
                Ok(remaining) if !remaining.is_zero() => Some(self.ttl.min(remaining)),
                _ => None,
            },
            None => Some(self.ttl),
        }
    }

    #[cfg(test)]
    async fn len(&self) -> usize {
        self.state.lock().await.entries.len()
    }

    #[cfg(test)]
    async fn keyframes_len(&self) -> usize {
        self.state.lock().await.keyframes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn complete_probe() -> Arc<Probe> {
        Arc::new(
            serde_json::from_value(json!({
                "format": {"format_name": "matroska,webm", "duration": "10.0"},
                "streams": [
                    {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080, "pix_fmt": "yuv420p"},
                    {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2},
                    {"index": 2, "codec_type": "subtitle", "codec_name": "ass"},
                    {"index": 3, "codec_type": "attachment", "codec_name": "ttf", "extradata_size": 1024}
                ]
            }))
            .unwrap(),
        )
    }

    fn incomplete_probe_missing_depth() -> Arc<Probe> {
        Arc::new(
            serde_json::from_value(json!({
                "format": {"format_name": "matroska,webm"},
                "streams": [
                    {"index": 0, "codec_type": "video", "codec_name": "h264", "width": 1920, "height": 1080},
                    {"index": 1, "codec_type": "audio", "codec_name": "aac", "channels": 2}
                ]
            }))
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn caches_complete_probe_and_matches_header_and_size_identity() {
        let cache = ProbeCache::with_policy(4, Duration::from_secs(30));
        let key = ProbeCacheKey::compute(
            "http://media-relay:8080",
            "/media/streams/ep1",
            &[("x-auth".into(), "secret-1".into())],
        );
        cache.insert(key, complete_probe(), 0, 4096, None).await;

        assert!(cache.get(&key, 0).await.is_some());
        assert!(cache.get(&key, 4096).await.is_some());
        assert!(cache.get(&key, 8192).await.is_none());

        let diff_headers = ProbeCacheKey::compute(
            "http://media-relay:8080",
            "/media/streams/ep1",
            &[("x-auth".into(), "secret-2".into())],
        );
        assert!(cache.get(&diff_headers, 4096).await.is_none());

        let diff_path = ProbeCacheKey::compute(
            "http://media-relay:8080",
            "/media/streams/ep2",
            &[("x-auth".into(), "secret-1".into())],
        );
        assert!(cache.get(&diff_path, 4096).await.is_none());
    }

    #[tokio::test]
    async fn rejects_incomplete_and_expired_entries_and_bounds_capacity() {
        let cache = ProbeCache::with_policy(2, Duration::from_millis(40));
        let k1 = ProbeCacheKey::compute("http://relay:8080", "/1", &[]);
        let k2 = ProbeCacheKey::compute("http://relay:8080", "/2", &[]);
        let k3 = ProbeCacheKey::compute("http://relay:8080", "/3", &[]);

        cache
            .insert(k1, incomplete_probe_missing_depth(), 100, 100, None)
            .await;
        assert!(cache.get(&k1, 100).await.is_none());
        assert_eq!(cache.len().await, 0);

        cache.insert(k1, complete_probe(), 100, 100, None).await;
        cache.insert(k2, complete_probe(), 100, 100, None).await;
        // Touch k1 so k2 becomes the least-recently-used entry.
        assert!(cache.get(&k1, 100).await.is_some());
        cache.insert(k3, complete_probe(), 100, 100, None).await;
        assert_eq!(cache.len().await, 2);
        assert!(cache.get(&k2, 100).await.is_none());
        assert!(cache.get(&k1, 100).await.is_some());

        tokio::time::sleep(Duration::from_millis(55)).await;
        assert!(cache.get(&k1, 100).await.is_none());
        assert_eq!(cache.len().await, 0);
    }

    #[tokio::test]
    async fn respects_source_expiry_shorter_than_cache_ttl() {
        let cache = ProbeCache::with_policy(4, Duration::from_secs(30));
        let key = ProbeCacheKey::compute("http://relay:8080", "/short", &[]);
        let past = SystemTime::now() - Duration::from_secs(1);
        cache
            .insert(key, complete_probe(), 10, 10, Some(past))
            .await;
        assert!(cache.get(&key, 10).await.is_none());

        let soon = SystemTime::now() + Duration::from_millis(40);
        cache
            .insert(key, complete_probe(), 10, 10, Some(soon))
            .await;
        assert!(cache.get(&key, 10).await.is_some());
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert!(cache.get(&key, 10).await.is_none());
    }

    #[tokio::test]
    async fn caches_keyframes_with_size_identity_lru_capacity_and_expiry() {
        let cache = ProbeCache::with_policy(2, Duration::from_millis(60));
        let k1 = ProbeCacheKey::compute("http://relay:8080", "/ep1.mkv", &[]);
        let k2 = ProbeCacheKey::compute("http://relay:8080", "/ep2.mkv", &[]);
        let k3 = ProbeCacheKey::compute("http://relay:8080", "/ep3.mkv", &[]);

        assert!(cache.get_keyframes(&k1, 4096).await.is_none());
        cache
            .insert_keyframes(k1, Some(vec![0.0, 4.2, 8.5]), 4096, None)
            .await;
        // Cached `None` (unindexed source) distinguishes hit (`Some(None)`) from miss (`None`).
        cache.insert_keyframes(k2, None, 2048, None).await;

        assert_eq!(
            cache.get_keyframes(&k1, 4096).await.flatten().as_deref(),
            Some(&[0.0, 4.2, 8.5][..])
        );
        assert!(cache.get_keyframes(&k1, 0).await.is_some());
        assert!(cache.get_keyframes(&k1, 9999).await.is_none());
        assert_eq!(cache.get_keyframes(&k2, 2048).await, Some(None));

        // Touch k1 so k2 is LRU, then insert k3 to evict k2.
        assert!(cache.get_keyframes(&k1, 4096).await.is_some());
        cache
            .insert_keyframes(k3, Some(vec![0.0, 5.0]), 1024, None)
            .await;
        assert_eq!(cache.keyframes_len().await, 2);
        assert!(cache.get_keyframes(&k2, 2048).await.is_none());
        assert!(cache.get_keyframes(&k1, 4096).await.is_some());

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(cache.get_keyframes(&k1, 4096).await.is_none());
        assert_eq!(cache.keyframes_len().await, 0);
    }
}
