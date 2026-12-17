# Repository Instructions (`worker-ffmpeg`)

## Scope
Optional public Suyori `PLUGIN_CATEGORY_PLAYBACK_TRANSFORM` worker plugin (`AGPL-3.0-or-later`) implementing `suyori.plugin.v1.PluginService` and `suyori.plugin.v1.PlaybackTransformPluginService`.

## Architectural Rules
- Thin mediator only: evaluate transform feasibility, construct deterministic FFmpeg argv lists with zero shell interpolation, manage active sessions against `max_concurrent_sessions`, and translate capabilities into ConnectRPC v1 contracts. Core owns ranking, release selection, and overall playback negotiation.
- Preserve fidelity cascade: prefer `DELIVERY_MODE_LOSSLESS_REMUX` -> `DELIVERY_MODE_AUDIO_TRANSCODE` -> last-resort `DELIVERY_MODE_VIDEO_TRANSCODE` with configured hardware acceleration (`vaapi`, `qsv`, `nvenc`, or software fallback). Enforce `preserve_ass_subtitles` and `preserve_hdr_metadata` limits strictly.
- Keep `#![forbid(unsafe_code)]` and `#![warn(missing_docs)]` on `src/lib.rs`, with zero `.unwrap()` or `.expect()` in production paths.
- Never invoke shells (`sh -c`); pass explicit argv vectors directly to `tokio::process::Command`.
- Never link `libav*` libraries directly in this crate, and document FFmpeg GPL/LGPL build-flag audit obligations in `THIRD_PARTY_NOTICES.md`.

## Validation
Run `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --locked`, and `cargo-deny check`. Sign commits with `git commit -S`.
