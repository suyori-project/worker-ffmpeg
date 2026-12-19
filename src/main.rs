//! Standalone ConnectRPC binary for `suyori-worker-ffmpeg`.

#![forbid(unsafe_code)]

use std::net::SocketAddr;
use std::process::ExitCode;

use suyori_worker_ffmpeg::{WorkerFfmpegConfig, WorkerFfmpegPlugin};

const DEFAULT_LISTEN_ADDR: &str = "0.0.0.0:8081";

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .json()
        .init();

    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "suyori-worker-ffmpeg exited with error");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), String> {
    let raw_addr =
        std::env::var("SUYORI_LISTEN_ADDR").unwrap_or_else(|_| DEFAULT_LISTEN_ADDR.to_owned());
    let addr: SocketAddr = raw_addr
        .parse()
        .map_err(|err| format!("invalid SUYORI_LISTEN_ADDR `{raw_addr}`: {err}"))?;

    let config = WorkerFfmpegConfig::from_env().map_err(|err| err.to_string())?;
    let worker = WorkerFfmpegPlugin::try_new(config).map_err(|err| err.to_string())?;

    let result = suyori_plugin_sdk::bind_axum(addr, worker.router())
        .await
        .map_err(|err| err.to_string())?
        .serve_until_signal()
        .await;
    worker.shutdown().await;
    result.map_err(|err| err.to_string())
}
