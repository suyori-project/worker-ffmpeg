//! Only a signed, live session can reach a known output file.
use std::path::PathBuf;
use std::time::Instant;

use hmac::{Hmac, Mac};
use sha2::Sha256;
use suyori_contracts::connectrpc::ConnectError;
use suyori_plugin_sdk::axum::{
    Router,
    extract::{Path, Request, State},
    http::{HeaderValue, Method, StatusCode, header::*},
    response::{IntoResponse, Response},
    routing::get,
};
use tower_http::{
    cors::{Any, CorsLayer},
    services::ServeFile,
};
use tower_service::Service;

use crate::{WorkerFfmpegPlugin, trickplay::Preview};

type Signature = Hmac<Sha256>;

impl WorkerFfmpegPlugin {
    fn sign(&self, id: &str) -> Result<Signature, ConnectError> {
        let mut tag = Signature::new_from_slice(&self.inner.key)
            .map_err(|_| ConnectError::internal("session signing unavailable"))?;
        tag.update(id.as_bytes());
        Ok(tag)
    }

    pub(crate) fn session_url(&self, id: &str) -> Result<String, ConnectError> {
        let tag = hex::encode(self.sign(id)?.finalize().into_bytes());
        Ok(format!(
            "{}/sessions/{id}/{tag}",
            self.inner.config.public_base_url.trim_end_matches('/')
        ))
    }

    async fn asset(
        &self,
        id: &str,
        tag: &str,
        filename: &str,
    ) -> Option<(PathBuf, &'static str, Option<Preview>, Instant)> {
        let signature = hex::decode(tag).ok()?;
        self.sign(id).ok()?.verify_slice(&signature).ok()?;
        let sessions = self.inner.sessions.lock().await;
        let session = sessions.get(id)?;
        if session.expires <= Instant::now() {
            return None;
        }
        let (mime, preview) = if let (Some(mime), Some(render)) =
            (Preview::mime(filename), session.preview.as_ref())
        {
            (mime, Some(render.clone()))
        } else {
            (session.content_type(filename)?, None)
        };
        Some((
            session.dir.path().join(filename),
            mime,
            preview,
            session.expires,
        ))
    }

    pub(crate) fn media_router(&self) -> Router {
        Router::new()
            .route("/sessions/{id}/{signature}/{filename}", get(serve_asset))
            .layer(
                CorsLayer::new()
                    .allow_origin(Any)
                    .allow_methods([Method::GET, Method::HEAD])
                    .allow_headers([RANGE, IF_RANGE])
                    .expose_headers([ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, RETRY_AFTER]),
            )
            .with_state(self.clone())
    }
}

async fn serve_asset(
    State(worker): State<WorkerFfmpegPlugin>,
    Path((id, tag, file)): Path<(String, String, String)>,
    request: Request,
) -> Result<Response, StatusCode> {
    let (path, mime, preview, expires) = worker
        .asset(&id, &tag, &file)
        .await
        .ok_or(StatusCode::NOT_FOUND)?;
    if let Some(render) = preview
        && !render.ready().await
    {
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            [(RETRY_AFTER, "2"), (CACHE_CONTROL, "no-store")],
        )
            .into_response());
    }
    if Instant::now() >= expires {
        return Err(StatusCode::NOT_FOUND);
    }
    let mut response = ServeFile::new(path)
        .call(request)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .into_response();
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(mime));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
    headers.insert(X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    Ok(response)
}
