//! Exercise the published Protobuf contract against the test containers.
use suyori_contracts::suyori::common::v1::ClientCapabilities;
use suyori_contracts::suyori::plugin::v1::{
    MediaStreamDescriptor, StartTransformSessionRequest, TransformPolicyLimits,
};
use suyori_plugin_sdk::conformance::{MediaFixtures, assert_plugin_conformance_uri_with_media};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint = std::env::var("WORKER_FIXTURE_ENDPOINT")?.parse()?;
    let mut source = MediaStreamDescriptor {
        stream_url: "http://media-relay:8080/styled.mkv".into(),
        video_codec: "h264".into(),
        audio_codec: "aac".into(),
        container: "mkv".into(),
        ..Default::default()
    };
    source
        .required_headers
        .insert("X-Fixture".into(), "worker".into());
    let fixture = StartTransformSessionRequest {
        source_stream: Some(source).into(),
        client: Some(ClientCapabilities {
            direct_containers: vec!["mp4".into()],
            video_codecs: vec!["h264".into()],
            audio_codecs: vec!["aac".into()],
            subtitle_formats: vec!["ass".into()],
            ..Default::default()
        })
        .into(),
        limits: Some(TransformPolicyLimits {
            allow_lossless_remux: true,
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert_plugin_conformance_uri_with_media(
        &endpoint,
        &MediaFixtures {
            transform: Some(fixture),
            ..Default::default()
        },
    )
    .await?;
    Ok(())
}
