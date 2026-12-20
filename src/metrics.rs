//! Process-local Prometheus counters and capacity. Only static labels and
//! integer samples cross this boundary, never request or session data.
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

use suyori_plugin_sdk::axum::{
    Router,
    extract::State,
    http::header::{CACHE_CONTROL, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS},
    response::IntoResponse,
    routing::get,
};
use tokio::sync::TryAcquireError;

use crate::WorkerFfmpegPlugin;

#[derive(Default)]
struct Counter(AtomicU64);

impl Counter {
    fn increment(&self) {
        // Saturate instead of wrapping. These samples never coordinate work.
        let mut current = self.value();
        while let Some(next) = current.checked_add(1) {
            match self
                .0
                .compare_exchange_weak(current, next, Relaxed, Relaxed)
            {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    fn value(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

#[derive(Default)]
pub(crate) struct Outcomes {
    success: Counter,
    failure: Counter,
}

impl Outcomes {
    pub fn observe(&self, success: bool) {
        if success {
            self.success.increment();
        } else {
            self.failure.increment();
        }
    }
}

#[derive(Default)]
pub(crate) struct Metrics {
    pub probe: Outcomes,
    pub preview: Outcomes,
    pub start: Outcomes,
    pub stop: Outcomes,
    pub lazy_preview: Arc<Outcomes>,
    playback_rejections: Counter,
    probe_rejections: Counter,
}

impl Metrics {
    pub fn rejected_playback(&self, error: TryAcquireError) {
        if error == TryAcquireError::NoPermits {
            self.playback_rejections.increment();
        }
    }

    pub fn rejected_probe(&self, error: TryAcquireError) {
        if error == TryAcquireError::NoPermits {
            self.probe_rejections.increment();
        }
    }

    fn render(&self, limit: usize, playback: usize, probes: usize) -> String {
        let mut body = format!(
            "# HELP suyori_worker_slots Configured concurrent slots per pool.\n\
             # TYPE suyori_worker_slots gauge\n\
             suyori_worker_slots{{pool=\"playback\"}} {limit}\n\
             suyori_worker_slots{{pool=\"probe\"}} {limit}\n\
             # HELP suyori_worker_slots_in_use Reserved slots including work in progress.\n\
             # TYPE suyori_worker_slots_in_use gauge\n\
             suyori_worker_slots_in_use{{pool=\"playback\"}} {playback}\n\
             suyori_worker_slots_in_use{{pool=\"probe\"}} {probes}\n\
             # HELP suyori_worker_capacity_rejections_total Requests refused because a pool was full.\n\
             # TYPE suyori_worker_capacity_rejections_total counter\n\
             suyori_worker_capacity_rejections_total{{pool=\"playback\"}} {}\n\
             suyori_worker_capacity_rejections_total{{pool=\"probe\"}} {}\n\
             # HELP suyori_worker_operations_total Completed worker calls and on-demand preview jobs by outcome.\n\
             # TYPE suyori_worker_operations_total counter\n",
            self.playback_rejections.value(),
            self.probe_rejections.value(),
        );
        for (operation, counts) in [
            ("probe", &self.probe),
            ("preview", &self.preview),
            ("start", &self.start),
            ("stop", &self.stop),
            ("lazy_preview", self.lazy_preview.as_ref()),
        ] {
            for (outcome, count) in [("success", &counts.success), ("failure", &counts.failure)] {
                body.push_str(&format!(
                    "suyori_worker_operations_total{{operation=\"{operation}\",outcome=\"{outcome}\"}} {}\n",
                    count.value()
                ));
            }
        }
        body
    }
}

impl WorkerFfmpegPlugin {
    pub(crate) fn metrics_router(&self) -> Router {
        Router::new()
            .route("/metrics", get(scrape))
            .with_state(self.clone())
    }
}

async fn scrape(State(worker): State<WorkerFfmpegPlugin>) -> impl IntoResponse {
    let inner = &worker.inner;
    let limit = inner.config.max_concurrent_sessions as usize;
    let body = inner.metrics.render(
        limit,
        worker.active_session_count(),
        limit - inner.probes.available_permits(),
    );
    (
        [
            (CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8"),
            (CACHE_CONTROL, "no-store"),
            (X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_observations_do_not_lose_updates_or_wrap() {
        let counts = Outcomes::default();
        counts.failure.0.store(u64::MAX - 1, Relaxed);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    for _ in 0..1000 {
                        counts.observe(true);
                    }
                    counts.observe(false);
                });
            }
        });
        assert_eq!(counts.success.value(), 8000);
        assert_eq!(counts.failure.value(), u64::MAX);
    }

    #[test]
    fn shutdown_is_not_saturation() {
        let metrics = Metrics::default();
        metrics.rejected_probe(TryAcquireError::Closed);
        metrics.rejected_playback(TryAcquireError::Closed);
        assert_eq!(metrics.probe_rejections.value(), 0);
        assert_eq!(metrics.playback_rejections.value(), 0);
    }
}
