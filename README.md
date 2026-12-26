# Suyori FFmpeg playback worker

An optional transform service for [Suyori](https://github.com/suyori-project). Core handles playback policy and chooses when to send a stream to this worker. The worker prefers a lossless remux, then an audio conversion to AAC, then H.264 video encoding if permitted.

## Deployment

Run one worker per scratch directory. Keep the ConnectRPC listener on a trusted internal network. Route **only** `/sessions/` from the browser-facing origin to this listener, preserving the path after any reverse proxy prefix. Do not log these paths. They grant temporary access to the session's media. Keep a session and its stop request on the worker that created it.

Configure `SUYORI_MEDIA_RELAY_ORIGIN` with the exact trusted internal HTTP(S) origin of the Suyori `media-relay` service (for example, `http://suyori-media-relay:8090`). Include explicit ports for non-default listeners. Multi-origin CDN allowlists (`SUYORI_WORKER_ALLOWED_ORIGINS`), redirects, filesystem inputs and credentials embedded in URL authorities are rejected. A local loopback relay supplies approved request headers to the relay origin without putting them in FFmpeg arguments.

Use ephemeral, size-limited storage for the scratch directory. A normal stop, shutdown or expiry terminates active FFmpeg processes, releases the session and removes its files. A process restart invalidates all signed URLs. Discard the scratch volume when replacing a failed process. The worker runs as UID and GID 65532 in the image.

| Setting | Default | Purpose |
| --- | --- | --- |
| `SUYORI_MEDIA_RELAY_ORIGIN` | Required | Single exact internal `media-relay` HTTP(S) origin |
| `SUYORI_LISTEN_ADDR` | `0.0.0.0:8081` | Internal ConnectRPC and HTTP listener |
| `SUYORI_WORKER_PUBLIC_BASE_URL` | `http://127.0.0.1:8081` | External address, optionally including a proxy prefix |
| `SUYORI_WORKER_WORK_DIR` | `$TMPDIR/suyori-worker-ffmpeg` | Absolute scratch path |
| `SUYORI_WORKER_MAX_SESSIONS` | `4` | Combined transform and preview session limit, plus an independent probe limit of the same size |
| `SUYORI_WORKER_SESSION_TTL_SECS` | `14400` | Lifetime after startup |
| `SUYORI_WORKER_STARTUP_TIMEOUT_SECS` | `120` | Time limit to prepare playable output |
| `SUYORI_WORKER_MAX_OUTPUT_BYTES` | `8589934592` | Monitored per-session output budget (8 GiB; warns at startup below 1 GiB) |
| `SUYORI_WORKER_MAX_FONTS` | `64` | Maximum embedded fonts retained per session (1–256) |
| `SUYORI_WORKER_MAX_FONT_BYTES` | `16777216` | Maximum bytes per embedded font attachment (16 MiB; 12 B–64 MiB) |
| `SUYORI_WORKER_MAX_FONT_TOTAL_BYTES` | `134217728` | Maximum combined embedded font bytes per session (128 MiB; up to 512 MiB) |
| `SUYORI_WORKER_HW_ACCEL` | `none` | Hardware preference order, e.g. `vaapi,qsv,nvenc,none`. Include `none` to allow software fallback |
| `SUYORI_WORKER_VAAPI_DEVICE` | `/dev/dri/renderD128` | VA-API and QSV render node |
| `FFMPEG_BIN`, `FFPROBE_BIN` | `ffmpeg`, `ffprobe` | External media executables |

The Linux image includes FFmpeg, Intel media drivers and Mesa VA-API drivers. Hardware encoding requires a compatible host device and device permissions. NVENC additionally requires the host NVIDIA runtime. The worker tests each configured encoder with a real frame before advertising it. Check `GET /healthz` for readiness. See [third-party notices](THIRD_PARTY_NOTICES.md) for licensing.

## Monitoring

Scrape `GET /metrics` on the trusted internal listener using Prometheus. Keep this unauthenticated route off the browser-facing origin. Each worker reports aggregate counts with fixed labels. Counters reset on restart.

Compare `suyori_worker_slots_in_use` with `suyori_worker_slots` for each `pool`. The `playback` pool holds transform and preview sessions, including starts in progress. The `probe` pool handles standalone inspections. `suyori_worker_capacity_rejections_total` counts requests refused because that pool was full.

`suyori_worker_operations_total` counts completed `probe`, `preview`, `start` and `stop` calls by `operation` and `outcome` (`success` or `failure`). Failures include capacity rejections. Repeated stops count as successful calls. The `lazy_preview` operation counts each on-demand render once, even when multiple clients fetch its assets. `suyori_worker_probe_cache_total` tracks `hit` and `miss` probe-reuse lookups during `StartTransformSession`. `suyori_worker_fonts_dropped_total` counts embedded font attachments skipped when graceful degradation applies.

## Playback behavior

The worker probes actual source tracks and verifies non-empty video packets before publishing a session. It selects the first video and audio tracks and delivers progressive output across lossless remux, audio-only transcode and video transcode without waiting for full-file completion.

For MP4 and fMP4 output, the worker emits progressive fragmented MP4 (`moov` + `moof` + `mdat` per keyframe) and streams bytes live while FFmpeg continues writing. Once FFmpeg completes, full HTTP byte-range requests (`206 Partial Content`) and `HEAD` `Content-Length` are served directly.

For HLS output, the worker uses atomic event playlists with 4-second segments: MPEG-TS segments (`seg_%05d.ts`) for H.264 + AAC and fragmented MP4 segments (`init.mp4` + `seg_%05d.m4s`) for HEVC, AV1, VP9 or alternate audio codecs. The session is returned as soon as the first playable segment and any embedded fonts are written.

For Matroska and WebM output, the session is returned after the first complete cluster is verified and streams progressively while FFmpeg finishes. For the web client with the `html5-video` engine, the worker prefers compatible WebM or MP4 output and uses Matroska only for VP9 or AV1 with Opus. Native and WebGPU players can request Matroska to retain embedded tracks.

`PlanTransform` uses the supplied descriptor and client capabilities (including supplemental decoders, subtitle renderers and client tone mapping). `StartTransformSession` checks the actual video before copying and verifies the produced first fragment before publishing. A positive `max_bit_depth` requires a known depth within that limit. Zero leaves the limit unspecified. The built-in `html5-video` web player also requires H.264 at 8 bits or less. When copy is unsafe, the worker can encode H.264 only if policy permits it. HDR re-encoding is refused when metadata preservation is required.

## Inspecting a source and previewing direct playback

Use `GetTransformCapabilities` to check `supports_probe_media` and `supports_generate_trickplay`. Both calls take an authorized `source_stream` with the required request headers and any known expiry.

`ProbeMedia` returns the detected container, primary video, audio and subtitle tracks in source order, and counts of attachments and fonts. Track indices refer to the original container. Missing HDR information stays unset. The worker creates no session and returns no source URL or headers.

Inspection requires an origin that honors HTTP byte ranges with fixed-length, unencoded 206 responses. Each call has at most eight seconds and 128 requests. All seeks combined may read up to 64 MiB or 93.75% of the file, whichever is smaller. A shorter startup timeout or source lifetime takes precedence. If the worker cannot reach an MP4 index within these limits, inspection fails.

`GenerateTrickplay` produces a ready WebVTT index and JPEG sheet without changing direct playback. The default tile size is 160 × 90 pixels at five-second intervals. Set `tile_width` (1–640), `tile_height` (1–360), and `interval_seconds` (1–604800) as needed. Read the effective interval from `trickplay` because the worker may increase it to limit the image size. The video must have a known duration of at most seven days. Rendering must finish within 120 seconds, the startup timeout and the remaining source lifetime.

Bind the returned `transform_session_id` to the authenticated playback session. Call `StopTransformSession` on the same worker when playback ends or switches sources. Repeated stops are safe. The signed URLs expire by `expires_at`, which never exceeds a known source expiry.

## Subtitles, chapters and previews

Set `client.subtitle_formats` to the supported values (`ass`, `ssa`, `webvtt` or `vtt`) or `client.supported_subtitle_renderers` (`jassub`, `libass`). The session response includes matching tracks in `embedded_subtitles`. Embedded TrueType and OpenType fonts are validated and published immediately on progressive startup; sidecar subtitle downloads wait until FFmpeg flushes and validates all cues (returning HTTP 503 with `Retry-After: 1` if still processing after 8 seconds). A policy requiring ASS preservation rejects non-Matroska output if the player cannot use styled subtitles.

The worker extracts up to 16 subtitle tracks (4 MiB each) and attached TrueType or OpenType fonts up to the configured budgets (`SUYORI_WORKER_MAX_FONTS`, `SUYORI_WORKER_MAX_FONT_BYTES`, `SUYORI_WORKER_MAX_FONT_TOTAL_BYTES`) into the private session directory. When an input exceeds the font budget, `preserve_ass_subtitles` enforces strict rejection; otherwise the worker retains fonts that fit within budget and emits a warning and metric. Malformed attachments are always rejected. Matroska output can also retain the original embedded tracks.

For `StartTransformSession`, the `chapters` list uses seconds from the requested start position. For inputs with a known duration of at most seven days, `trickplay` describes a JPEG sheet and a WebVTT index. Request either URL to start rendering. Simultaneous requests share one job. Each cue references a tile relative to the index URL. A request still waiting after 8 seconds receives HTTP 503 with `Retry-After: 1`. The rendering budget is 120 seconds.

These assets use the same signed path and lifetime as the video. Stopping the transform cancels pending work, revokes all URLs and deletes the session files.

## Verification

Run the Rust checks in the project toolchain. The container test also requires Docker, Python 3, FFmpeg with 10-bit x264, libvpx and libass, and Fontconfig with DejaVu Sans and an OpenType font (for example, Debian’s `fonts-freefont-otf`). Set `CONTAINER_ENGINE=podman` for Podman.

```bash
python3 scripts/check_provider_agnostic.py
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
cargo deny check
docker build -t suyori-worker:test .
python3 tests/container.py
```

The container test uses a separate HTTP origin, exercises the SDK over ConnectRPC and decodes generated media after seeking. It checks bounded range reads, multitrack metadata, HDR, libass-rendered pixels, extracted fonts, chapter offsets and decoded preview tiles. It also verifies URL revocation, capacity, timeouts, expiry, restart and cleanup. The test checks the metric series before and after restart and runs `promtool check metrics` when available. Hardware encoders need separate testing on a host with the corresponding device.
