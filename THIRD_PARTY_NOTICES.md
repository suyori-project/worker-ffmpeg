# Third-Party Notices

`suyori-project/worker-ffmpeg` is licensed under `AGPL-3.0-or-later`.

## Rust Dependencies

Key direct Rust dependencies (audited via `deny.toml` and `cargo-deny` in CI):
- `suyori-contracts`, `suyori-plugin-sdk` (`MIT OR Apache-2.0`) — Suyori ConnectRPC v1 contracts and plugin runtime SDK
- `tokio`, `tracing`, `tracing-subscriber` (`MIT`) — Async runtime, process management, and structured logging
- `futures-util` (`MIT OR Apache-2.0`) — Streaming bounded HTTP reads to FFprobe
- `thiserror`, `url`, `uuid`, `serde`, `serde_json`, `tempfile` (`MIT OR Apache-2.0`) — Typed errors, URL validation, and UUIDv7 session identifiers
- `reqwest`, `tower-http`, `tower-service` — Rustls-backed upstream requests, CORS and range delivery (MIT or Apache-2.0, see package licenses)
- `rand`, `sha2`, `hmac`, `hex` (`MIT OR Apache-2.0`) — session keys and signed media paths

## External FFmpeg Binary Build-Flag Audit Requirement

`suyori-worker-ffmpeg` invokes the external `ffmpeg` and `ffprobe` executables configured by `FFMPEG_BIN` and `FFPROBE_BIN`. It does not link FFmpeg libraries (`libavcodec`, `libavformat`, `libavutil`) statically or dynamically.

Because FFmpeg's effective license depends on the compile-time flags used to build the distributed binary (per Suyori licensing policy / ADR-0010):
- An LGPL FFmpeg build (`LGPL-2.1-or-later` or `LGPL-3.0-or-later`) excludes `--enable-gpl` and `--enable-nonfree`.
- A GPL FFmpeg build (`--enable-gpl`, e.g. with `libx264`) is governed by `GPL-2.0-or-later` or `GPL-3.0-or-later` (with `--enable-version3`).
- Builds compiled with `--enable-nonfree` are **unredistributable** and must not be shipped in container images or release artifacts.

Before distributing any container image or binary bundle that includes `ffmpeg`, operators and release engineers must inspect `ffmpeg -buildconf` and `ffmpeg -L`, verify no `--enable-nonfree` components are linked, preserve FFmpeg's copyright and license texts, and provide corresponding source offers where required by the applicable GPL/LGPL terms.

## Container distribution

The linux/amd64 runtime installs the Debian Bookworm `ffmpeg` package with GPL features enabled, including libx264. The image build records the installed executable's `-buildconf` and `-L` output under `/usr/share/doc/ffmpeg/` and rejects `--enable-nonfree`. It retains Debian copyright notices for FFmpeg, Mesa VA drivers, Intel media drivers, libmfx and libva under `/usr/share/doc/<package>/copyright`. Host GPU devices and NVIDIA drivers are not included.

The installed package versions are available from `dpkg-query -W`. Corresponding Debian sources are indexed by [package and version](https://sources.debian.org/), including [FFmpeg](https://sources.debian.org/src/ffmpeg/). Distributors must ensure that recipients can obtain the matching source for the binaries they receive.
