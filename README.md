# Suyori FFmpeg Playback Transform Worker

> **Status: Pre-alpha planner scaffold — paused pending Milestone 1.** Follow project progress on the [Suyori Roadmap](https://github.com/orgs/suyori-project/projects/1).

Optional out-of-process playback transform worker for [Suyori](https://github.com/suyori-project), licensed under `AGPL-3.0-or-later`.

## Current Implementation Reality

- **Implemented (partial):** `PluginService` and `PlaybackTransformPluginService` ConnectRPC surface, delivery-mode cascade planner (`plan_transform`), FFmpeg argument construction, and fail-closed `HealthCheck` verifying `ffmpeg -version` availability.
- **Not yet implemented:** The current `Dockerfile` uses distroless without installing `ffmpeg` or GPU libraries (so `HealthCheck` fails closed with `UNHEALTHY` in that container), no HTTP handler serves generated streams or HLS segments on `:8081`, remux targets are not yet matched to `client.direct_containers`, and no real FFmpeg decode/seek integration tests exist yet.

## Configuration

| Environment Variable | Required | Default | Description |
| --- | --- | --- | --- |
| `SUYORI_LISTEN_ADDR` | No | `0.0.0.0:8081` | ConnectRPC listen address |
| `FFMPEG_BIN` | No | `ffmpeg` | Path or executable name for the external `ffmpeg` binary |
| `SUYORI_WORKER_PUBLIC_BASE_URL` | No | `http://127.0.0.1:8081` | Base URL used when building session stream/playlist URLs |
| `SUYORI_WORKER_HW_ACCEL` | No | `none` | Comma-separated hardware accelerator priority list (`none`, `vaapi`, `qsv`, `nvenc`) |
| `SUYORI_WORKER_MAX_SESSIONS` | No | `4` | Maximum concurrent active transform sessions before returning `RESOURCE_EXHAUSTED` |
| `SUYORI_WORKER_VAAPI_DEVICE` | No | `/dev/dri/renderD128` | Render node path passed to `-hwaccel_device` for VA-API |
| `SUYORI_WORKER_WORK_DIR` | No | `<temp_dir>/suyori-worker-ffmpeg` | Ephemeral directory for per-session output files and HLS segments |
| `SUYORI_WORKER_SPAWN_PROCESSES` | No | `true` | Spawn child `ffmpeg` processes (`false` enables dry-run planning mode, reporting `DEGRADED` health) |

## FFmpeg Licensing Notice

This service invokes an external `ffmpeg` binary out-of-process rather than statically or dynamically linking `libav*`. When packaging a runtime image containing FFmpeg, audit `ffmpeg -buildconf` and preserve the applicable LGPL/GPL license notices as described in [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md).

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```
