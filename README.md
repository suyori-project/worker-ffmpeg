# Suyori FFmpeg playback worker

An optional transform service for [Suyori](https://github.com/suyori-project). Core handles playback policy and chooses when to send a stream to this worker. The worker prefers a lossless remux, then an audio conversion to AAC, then H.264 video encoding if permitted.

## Deployment

Run one worker per scratch directory. Keep the ConnectRPC listener on a trusted internal network. Route **only** `/sessions/` from the browser-facing origin to this listener, preserving the path after any reverse proxy prefix. Do not log these paths. They grant temporary access to the session's media. Keep a session and its stop request on the worker that created it.

Configure `SUYORI_WORKER_ALLOWED_ORIGINS` with the exact trusted HTTP(S) origins the worker may fetch. For example, an internal storage endpoint could use `http://plugin-runner:50051`. Include explicit ports for non-default listeners. Redirects, filesystem inputs and credentials embedded in URL authorities are rejected. A local relay supplies approved request headers to the source without putting them in FFmpeg arguments.

Use ephemeral, size-limited storage for the scratch directory. A normal stop, shutdown or expiry releases the session and its files. A process restart invalidates all signed URLs. Discard the scratch volume when replacing a failed process. The worker runs as UID and GID 65532 in the image.

| Setting | Default | Purpose |
| --- | --- | --- |
| `SUYORI_WORKER_ALLOWED_ORIGINS` | Required | Comma-separated upstream origins |
| `SUYORI_LISTEN_ADDR` | `0.0.0.0:8081` | Internal ConnectRPC and HTTP listener |
| `SUYORI_WORKER_PUBLIC_BASE_URL` | `http://127.0.0.1:8081` | External address, optionally including a proxy prefix |
| `SUYORI_WORKER_WORK_DIR` | `$TMPDIR/suyori-worker-ffmpeg` | Absolute scratch path |
| `SUYORI_WORKER_MAX_SESSIONS` | `4` | Concurrent starts and ready sessions combined |
| `SUYORI_WORKER_SESSION_TTL_SECS` | `14400` | Lifetime after startup |
| `SUYORI_WORKER_STARTUP_TIMEOUT_SECS` | `120` | Time limit to prepare playable output |
| `SUYORI_WORKER_MAX_OUTPUT_BYTES` | `8589934592` | Monitored per-session output budget |
| `SUYORI_WORKER_HW_ACCEL` | `none` | Hardware preference order, e.g. `vaapi,qsv,nvenc,none`. Include `none` to allow software fallback |
| `SUYORI_WORKER_VAAPI_DEVICE` | `/dev/dri/renderD128` | VA-API and QSV render node |
| `FFMPEG_BIN`, `FFPROBE_BIN` | `ffmpeg`, `ffprobe` | External media executables |

The Linux image includes FFmpeg, Intel media drivers and Mesa VA-API drivers. Hardware encoding requires a compatible host device and device permissions. NVENC additionally requires the host NVIDIA runtime. The worker tests each configured encoder with a real frame before advertising it. Check `GET /healthz` for readiness. See [third-party notices](THIRD_PARTY_NOTICES.md) for licensing.

## Playback behavior

The worker probes actual source tracks and checks the output for video packets. It selects the first video and audio tracks. It serves completed fragmented MP4, Matroska or WebM files with HTTP range support. File startup includes time to produce the complete file, so set the core plugin timeout accordingly. Clients that support HLS can advertise `hls` for progressive H.264 video transcodes. A playable playlist and first segment must exist before the session is returned.

Matroska output can copy subtitles, attachments and chapters. A policy requiring ASS preservation rejects incompatible output while [embedded subtitle extraction](https://github.com/suyori-project/worker-ffmpeg/issues/4) is pending. HDR re-encoding is refused when metadata preservation is required.

## Verification

Run the Rust checks in the project toolchain. The container test also requires Docker, Python 3 and FFmpeg with the x264 encoder. Set `CONTAINER_ENGINE=podman` for Podman.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
cargo deny check
docker build -t suyori-worker:test .
python3 tests/container.py
```

The container test uses a separate HTTP origin, exercises the SDK over ConnectRPC and decodes generated media after seeking. It verifies URL revocation, capacity, expiry, restart and cleanup. Hardware encoders need separate testing on a host with the corresponding device.
