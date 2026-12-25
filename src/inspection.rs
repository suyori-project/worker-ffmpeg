//! Standalone inspection and ready previews for an authorized source stream.
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use suyori_contracts::{
    buffa_types::google::protobuf::Timestamp,
    connectrpc::ConnectError,
    suyori::plugin::v1::{
        GenerateTrickplayRequest, GenerateTrickplayResponse, MediaStreamDescriptor,
        ProbeMediaRequest, ProbeMediaResponse,
    },
};
use tokio::time::timeout;
use uuid::Uuid;

use crate::{
    WorkerFfmpegPlugin, lifecycle::tools_available, probe::Probe, session, source::Upstream,
    trickplay::Settings,
};

const MAX_PROBE_SECONDS: u64 = 8;
const MAX_RENDER_SECONDS: u64 = 120;

impl WorkerFfmpegPlugin {
    pub(crate) async fn inspect(
        &self,
        req: ProbeMediaRequest,
    ) -> Result<ProbeMediaResponse, ConnectError> {
        let cfg = &self.inner.config;
        let declared_size = req.source_stream.as_option().map_or(0, |s| s.size_bytes);
        let (upstream, expiry) = self.authorize(req.source_stream.as_option())?;
        let cache_key = upstream.probe_cache_key();
        let _slot = self.inner.probes.try_acquire().map_err(|error| {
            self.inner.metrics.rejected_probe(error);
            let max = cfg.max_concurrent_sessions;
            let active = max as usize - self.inner.probes.available_permits();
            ConnectError::resource_exhausted(format!(
                "probe capacity reached ({active}/{max} slots in use)"
            ))
        })?;
        let limit = lifetime(expiry, cfg.startup_timeout_secs.min(MAX_PROBE_SECONDS))?;
        timeout(limit, async {
            if !tools_available(cfg).await {
                return Err(ConnectError::unavailable(
                    "probe failed: media tools unavailable",
                ));
            }
            let (probe, observed_size) = upstream.inspect(cfg).await?;
            let response = probe.metadata()?;
            if probe.is_complete_for_transform() {
                self.inner
                    .probe_cache
                    .insert(
                        cache_key,
                        Arc::new(probe),
                        declared_size,
                        observed_size,
                        expiry,
                    )
                    .await;
            }
            Ok(response)
        })
        .await
        .map_err(|_| {
            ConnectError::deadline_exceeded(format!(
                "probe failed: media inspection timed out after {}s",
                limit.as_secs()
            ))
        })?
    }

    pub(crate) async fn generate(
        &self,
        req: GenerateTrickplayRequest,
    ) -> Result<GenerateTrickplayResponse, ConnectError> {
        let cfg = &self.inner.config;
        let settings = Settings::requested(&req)?;
        let (upstream, expiry) = self.authorize(req.source_stream.as_option())?;
        let permit = self.reserve_session()?;
        let limit = lifetime(expiry, cfg.startup_timeout_secs.min(MAX_RENDER_SECONDS))?;
        timeout(limit, async {
            let relay = upstream.relay().await?;
            let probe = Probe::source(cfg, relay.port).await?;
            probe.video()?;
            let duration = probe.duration(0.0).ok_or_else(|| {
                ConnectError::failed_precondition(
                    "previews require a finite video duration of at most seven days",
                )
            })?;
            let id = Uuid::now_v7().to_string();
            let base = self.session_url(&id)?;
            let dir = session::scratch(cfg).await?;
            let (sheet, files) = settings
                .generate(cfg, duration, relay.port, dir.path(), &base)
                .await?;
            let now = Instant::now();
            let deadline = deadline(expiry, cfg.session_ttl_secs)?;
            let remaining = deadline
                .duration_since(SystemTime::now())
                .map_err(|_| ConnectError::failed_precondition("expired media source"))?;
            let timestamp = deadline
                .duration_since(UNIX_EPOCH)
                .map_err(|_| ConnectError::internal("invalid preview deadline"))?;
            let session = session::Session::preview_only(dir, permit, now + remaining, files);
            self.publish(id.clone(), session).await?;
            Ok(GenerateTrickplayResponse {
                transform_session_id: id,
                trickplay: Some(sheet).into(),
                expires_at: Some(Timestamp {
                    seconds: timestamp.as_secs() as i64,
                    nanos: timestamp.subsec_nanos() as i32,
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
        })
        .await
        .map_err(|_| ConnectError::deadline_exceeded("preview generation timed out"))?
    }

    fn authorize(
        &self,
        source: Option<&MediaStreamDescriptor>,
    ) -> Result<(Upstream, Option<SystemTime>), ConnectError> {
        let source =
            source.ok_or_else(|| ConnectError::invalid_argument("source_stream required"))?;
        let upstream = Upstream::validate(source, &self.inner.config)?;
        let expiry = source
            .expires_at
            .as_option()
            .map(|stamp| {
                if !(0..=253402300799).contains(&stamp.seconds)
                    || !(0..1_000_000_000).contains(&stamp.nanos)
                {
                    return Err(ConnectError::invalid_argument("invalid media expiry"));
                }
                UNIX_EPOCH
                    .checked_add(Duration::new(stamp.seconds as u64, stamp.nanos as u32))
                    .ok_or_else(|| ConnectError::invalid_argument("invalid media expiry"))
            })
            .transpose()?;
        Ok((upstream, expiry))
    }
}

fn deadline(expiry: Option<SystemTime>, seconds: u64) -> Result<SystemTime, ConnectError> {
    let now = SystemTime::now();
    let end = now + Duration::from_secs(seconds);
    if expiry.is_some_and(|time| time <= now) {
        return Err(ConnectError::failed_precondition("expired media source"));
    }
    Ok(expiry.map_or(end, |time| time.min(end)))
}

fn lifetime(expiry: Option<SystemTime>, seconds: u64) -> Result<Duration, ConnectError> {
    deadline(expiry, seconds)?
        .duration_since(SystemTime::now())
        .map_err(|_| ConnectError::failed_precondition("expired media source"))
}
