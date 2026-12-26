//! Out-of-process FFmpeg playback transforms with signed HTTP media delivery.
#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod assets;
mod command;
mod config;
mod diagnostics;
mod hls;
mod http;
mod inspection;
mod lifecycle;
mod metrics;
mod plan;
mod probe;
mod probe_cache;
mod process;
mod progressive;
mod session;
mod source;
mod trickplay;

pub use command::{FfmpegInvocation, build_ffmpeg_args};
pub use config::*;
pub use plan::{OutputFormat, TransformPlan, plan_transform};

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};

use suyori_contracts::buffa::MessageField;
use suyori_contracts::connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use suyori_contracts::suyori::common::v1::DeliveryMode::*;
use suyori_contracts::suyori::common::v1::HardwareAccelKind;
use suyori_contracts::suyori::plugin::v1::{
    GenerateTrickplayRequest, GenerateTrickplayResponse, GetTransformCapabilitiesRequest,
    GetTransformCapabilitiesResponse, PlanTransformRequest, PlanTransformResponse,
    PlaybackTransformPluginService, PlaybackTransformPluginServiceExt, PluginManifest,
    ProbeMediaRequest, ProbeMediaResponse, StartTransformSessionRequest,
    StartTransformSessionResponse, StopTransformSessionRequest, StopTransformSessionResponse,
    TransformCapabilities,
};
use suyori_plugin_sdk::PluginServer;
use tokio::sync::{Mutex, OnceCell, Semaphore};

use crate::command::available_encoders;
use crate::source::Upstream;

/// Plugin identifier registered with Suyori core.
pub const PLUGIN_ID: &str = "worker_ffmpeg";

struct Inner {
    config: WorkerFfmpegConfig,
    manifest: PluginManifest,
    key: [u8; 32],
    slots: Arc<Semaphore>,
    preview_slots: Arc<Semaphore>,
    probes: Semaphore,
    tools_cache: OnceCell<bool>,
    ffmpeg_major_cache: OnceCell<Option<u32>>,
    encoders_cache: OnceCell<Vec<HardwareAccelKind>>,
    probe_cache: probe_cache::ProbeCache,
    metrics: metrics::Metrics,
    sessions: Mutex<HashMap<String, session::Session>>,
    reaper: OnceLock<()>,
}

/// Shared transform lifecycle. A single instance owns all RPC and HTTP routes.
#[derive(Clone)]
pub struct WorkerFfmpegPlugin {
    inner: Arc<Inner>,
}

impl WorkerFfmpegPlugin {
    /// Validate operator settings, then create a process-local signing key.
    pub fn try_new(config: WorkerFfmpegConfig) -> Result<Self, WorkerFfmpegError> {
        config.validate()?;
        config.warn_if_low_output_budget();
        let cap = config.max_concurrent_sessions as usize;
        let slots = Arc::new(Semaphore::new(cap));
        let preview_slots = Arc::new(Semaphore::new(cap));
        Ok(Self {
            inner: Arc::new(Inner {
                probes: Semaphore::new(cap),
                tools_cache: OnceCell::new(),
                ffmpeg_major_cache: OnceCell::new(),
                encoders_cache: OnceCell::new(),
                probe_cache: probe_cache::ProbeCache::default(),
                metrics: metrics::Metrics::default(),
                config,
                manifest: lifecycle::build_manifest()?,
                key: rand::random(),
                slots,
                preview_slots,
                sessions: Mutex::new(HashMap::new()),
                reaper: OnceLock::new(),
            }),
        })
    }

    /// Number of active transform compute permits, excluding previews and idle cached sessions.
    pub fn active_session_count(&self) -> usize {
        self.inner.config.max_concurrent_sessions as usize - self.inner.slots.available_permits()
    }

    /// Cached check for whether `ffmpeg` and `ffprobe` binaries are executable.
    pub(crate) async fn tools_available(&self) -> bool {
        *self
            .inner
            .tools_cache
            .get_or_init(|| async { lifecycle::tools_available(&self.inner.config).await })
            .await
    }

    /// Cached major version parsed from `ffmpeg -version` for this plugin instance.
    pub(crate) async fn ffmpeg_major_version(&self) -> Option<u32> {
        *self
            .inner
            .ffmpeg_major_cache
            .get_or_init(|| async {
                lifecycle::detect_ffmpeg_major_version(&self.inner.config).await
            })
            .await
    }

    /// FFmpeg < 6.0 evaluates `-f segment -segment_times` against absolute
    /// output packet PTS instead of offsetting by the reference stream's first PTS.
    pub(crate) async fn use_absolute_segment_times(&self) -> bool {
        self.ffmpeg_major_version()
            .await
            .is_some_and(|major| major < 6)
    }

    /// Cached probe of usable configured hardware/software H.264 encoders.
    pub(crate) async fn available_encoders(&self) -> Vec<HardwareAccelKind> {
        self.inner
            .encoders_cache
            .get_or_init(|| async { available_encoders(&self.inner.config).await })
            .await
            .clone()
    }

    /// Assemble the ConnectRPC service for SDK conformance tests.
    pub fn server(&self) -> PluginServer {
        let worker = self.clone();
        PluginServer::with_lifecycle(self.clone())
            .register(move |router| Arc::new(worker).register(router))
    }

    /// Serve internal RPCs and metrics alongside the signed media routes.
    pub fn router(&self) -> suyori_plugin_sdk::axum::Router {
        self.server()
            .with_http_routes(self.media_router().merge(self.metrics_router()))
    }

    /// Revoke all session URLs, cancel outstanding operations and release files.
    pub async fn shutdown(&self) {
        self.inner.slots.close();
        self.inner.preview_slots.close();
        self.inner.probes.close();
        let active: Vec<_> = self
            .inner
            .sessions
            .lock()
            .await
            .drain()
            .map(|(_, session)| session)
            .collect();
        for session in active {
            session.close().await;
        }
    }
}

impl PlaybackTransformPluginService for WorkerFfmpegPlugin {
    async fn probe_media<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, ProbeMediaRequest>,
    ) -> ServiceResult<impl Encodable<ProbeMediaResponse> + Send + use<'a>> {
        let result = self.inspect(request.to_owned_message()).await;
        if let Err(ref err) = result {
            let max = self.inner.config.max_concurrent_sessions;
            let active_probes = max as usize - self.inner.probes.available_permits();
            diagnostics::log_probe_rejection(err, active_probes, max);
        }
        self.inner.metrics.probe.observe(result.is_ok());
        result.map(Response::new)
    }

    async fn generate_trickplay<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, GenerateTrickplayRequest>,
    ) -> ServiceResult<impl Encodable<GenerateTrickplayResponse> + Send + use<'a>> {
        let result = self.generate(request.to_owned_message()).await;
        self.inner.metrics.preview.observe(result.is_ok());
        result.map(Response::new)
    }

    async fn get_transform_capabilities<'a>(
        &'a self,
        _ctx: RequestContext,
        _request: ServiceRequest<'_, GetTransformCapabilitiesRequest>,
    ) -> ServiceResult<impl Encodable<GetTransformCapabilitiesResponse> + Send + use<'a>> {
        let cfg = &self.inner.config;
        let (hardware, tools) = tokio::join!(self.available_encoders(), self.tools_available());
        let mut modes = vec![
            DELIVERY_MODE_LOSSLESS_REMUX.into(),
            DELIVERY_MODE_AUDIO_TRANSCODE.into(),
        ];
        if !hardware.is_empty() {
            modes.push(DELIVERY_MODE_VIDEO_TRANSCODE.into());
        }
        Ok(Response::new(GetTransformCapabilitiesResponse {
            capabilities: MessageField::some(TransformCapabilities {
                supported_modes: modes,
                hardware_accel: hardware.into_iter().map(Into::into).collect(),
                preserves_hdr_metadata: true,
                preserves_ass_subtitles: true,
                preserves_embedded_fonts: true,
                preserves_chapters: true,
                max_concurrent_sessions: cfg.max_concurrent_sessions,
                active_sessions: self.active_session_count() as u32,
                supports_probe_media: tools,
                supports_generate_trickplay: tools,
                ..Default::default()
            }),
            ..Default::default()
        }))
    }

    async fn plan_transform<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, PlanTransformRequest>,
    ) -> ServiceResult<impl Encodable<PlanTransformResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let source = req
            .source_stream
            .into_option()
            .ok_or_else(|| ConnectError::invalid_argument("source_stream required"))?;
        let cfg = &self.inner.config;
        Upstream::validate(&source, cfg)?;
        let limits = req.limits.into_option().unwrap_or_default();
        let encoders = if limits.allow_video_transcode {
            self.available_encoders().await
        } else {
            vec![]
        };
        let plan = plan_transform(
            &source,
            &req.client.into_option().unwrap_or_default(),
            &limits,
            &encoders,
        );
        Ok(Response::new(PlanTransformResponse {
            feasible: plan.feasible,
            planned_mode: plan.planned_mode.into(),
            planned_hw_accel: plan.planned_hw_accel.into(),
            reason: plan.reason,
            ..Default::default()
        }))
    }

    async fn start_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, StartTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StartTransformSessionResponse> + Send + use<'a>> {
        let mut diag = diagnostics::StartRejectionContext::default();
        let result = self.start(request.to_owned_message(), &mut diag).await;
        if let Err(ref err) = result {
            diagnostics::log_start_rejection(
                &diag,
                err,
                self.active_session_count(),
                self.inner.config.max_concurrent_sessions,
            );
        }
        self.inner.metrics.start.observe(result.is_ok());
        result.map(Response::new)
    }

    async fn stop_transform_session<'a>(
        &'a self,
        _ctx: RequestContext,
        request: ServiceRequest<'_, StopTransformSessionRequest>,
    ) -> ServiceResult<impl Encodable<StopTransformSessionResponse> + Send + use<'a>> {
        let req = request.to_owned_message();
        let id = req.transform_session_id.trim();
        let result = if id.is_empty() {
            Err(ConnectError::invalid_argument(
                "transform_session_id required",
            ))
        } else {
            let removed = self.inner.sessions.lock().await.remove(id);
            if let Some(session) = removed {
                session.close().await;
            }
            Ok(StopTransformSessionResponse::default())
        };
        self.inner.metrics.stop.observe(result.is_ok());
        result.map(Response::new)
    }
}
