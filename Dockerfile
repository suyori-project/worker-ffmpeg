FROM rust:1-slim-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release --locked --bin suyori-worker-ffmpeg

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=builder /src/target/release/suyori-worker-ffmpeg /usr/local/bin/suyori-worker-ffmpeg
USER 65532:65532
EXPOSE 8081
ENTRYPOINT ["/usr/local/bin/suyori-worker-ffmpeg"]
