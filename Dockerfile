FROM docker.io/library/debian:bookworm-slim AS media
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates ffmpeg \
        mesa-va-drivers intel-media-va-driver libmfx1 libva-drm2 \
    && rm -rf /var/lib/apt/lists/* \
    && ffmpeg -hide_banner -buildconf > /usr/share/doc/ffmpeg/buildconf.txt 2>&1 \
    && ! grep -q -- '--enable-nonfree' /usr/share/doc/ffmpeg/buildconf.txt \
    && ffmpeg -hide_banner -L > /usr/share/doc/ffmpeg/license.txt 2>&1 \
    && ffprobe -version

FROM docker.io/library/rust:1-slim-bookworm AS dependencies
WORKDIR /src
RUN apt-get update \
    && apt-get install -y --no-install-recommends build-essential cmake pkg-config \
    && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && touch src/main.rs
RUN cargo fetch --locked
FROM dependencies AS builder
COPY src ./src
RUN cargo build --release --locked --bin suyori-worker-ffmpeg

FROM media
COPY --from=builder /src/target/release/suyori-worker-ffmpeg /usr/local/bin/suyori-worker-ffmpeg
COPY LICENSE THIRD_PARTY_NOTICES.md /usr/share/doc/suyori-worker-ffmpeg/
USER 65532:65532
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/suyori-worker-ffmpeg"]
