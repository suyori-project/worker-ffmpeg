# Suyori FFmpeg Playback Transform Worker

Optional out-of-process playback transform worker for [Suyori](https://github.com/suyori-project), licensed under `AGPL-3.0-or-later`.

`suyori-worker-ffmpeg` implements `suyori.plugin.v1.PluginService` and `suyori.plugin.v1.PlaybackTransformPluginService` (`manifest id: worker_ffmpeg`). Suyori core prefers direct play and CDN redirects first; when a client cannot play a container or codec natively, core delegates remuxing or transcoding to this worker along a strict fidelity cascade:

1. **Lossless remux** (`DELIVERY_MODE_LOSSLESS_REMUX`): copies video, audio, ASS/SSA subtitles, embedded fonts, chapters, and HDR metadata untouched (`-map 0 -c:v copy -c:a copy -c:s copy`).
2. **Audio-only transcode** (`DELIVERY_MODE_AUDIO_TRANSCODE`): copies video, HDR metadata, and ASS/SSA subtitles untouched while transcoding incompatible audio to AAC (`-c:v copy -c:a aac -b:a 192k -c:s copy`).
3. **Hardware-accelerated video transcode** (`DELIVERY_MODE_VIDEO_TRANSCODE`, last resort): transcodes video to HLS using configured hardware acceleration (VA-API, Intel QSV, or NVIDIA NVENC) with software `libx264` fallback and optional bitrate ceilings, while enforcing `preserve_ass_subtitles` and `preserve_hdr_metadata` policy limits.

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
| `SUYORI_WORKER_SPAWN_PROCESSES` | No | `true` | Spawn child `ffmpeg` processes (`false` enables dry-run session planning/tracking) |

## FFmpeg Licensing Notice

This service invokes an external `ffmpeg` binary out-of-process rather than statically or dynamically linking `libav*`. If you build a custom runtime image or redistribute an FFmpeg binary alongside `suyori-worker-ffmpeg`, audit `ffmpeg -buildconf` and preserve the applicable LGPL/GPL license notices as described in [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md).

## Related Documentation

- Playback negotiation and worker architecture: [`suyori-project/docs`](https://github.com/suyori-project/docs)
- Plugin wire contracts (`playback.proto`, `plugin.proto`): [`suyori-project/contracts`](https://github.com/suyori-project/contracts)
- Contribution guidelines: [`CONTRIBUTING.md`](https://github.com/suyori-project/.github/blob/main/CONTRIBUTING.md)

## Building and Testing

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --locked
```
