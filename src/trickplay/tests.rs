use super::*;

#[test]
fn bounded_sheet_and_no_cues_past_duration() {
    let layout = Layout::new(82.25, Settings::DEFAULT);
    assert_eq!((layout.columns, layout.rows), (16, 2));
    assert!(
        layout
            .cues()
            .contains("00:01:20.000 --> 00:01:22.250\npreview.jpg#xywh=0,90,160,90")
    );
    assert_eq!(
        Layout::new(10.0, Settings::DEFAULT)
            .cues()
            .matches("-->")
            .count(),
        2
    );
    assert!(Layout::new(604800.0, Settings::DEFAULT).count <= MAX_TILES);
    assert_eq!(timestamp(3702345), "01:01:42.345");
}

#[tokio::test]
async fn preview_ready_distinguishes_pending_ready_failed_and_expired() {
    let (done, completed) = watch::channel(false);
    let preview = Preview {
        requested: Arc::new(Notify::new()),
        completed,
    };

    // Still rendering past wait limit before expiry -> Pending (retryable 503).
    assert_eq!(
        preview
            .clone()
            .ready_within(
                Instant::now() + Duration::from_secs(10),
                Duration::from_millis(25),
            )
            .await,
        PreviewState::Pending
    );

    // Session expires before wait limit -> Failed (terminal 404).
    assert_eq!(
        preview
            .clone()
            .ready_within(
                Instant::now() + Duration::from_millis(20),
                Duration::from_secs(5),
            )
            .await,
        PreviewState::Failed
    );

    // Render completes successfully -> Ready (200).
    done.send(true).unwrap();
    assert_eq!(
        preview
            .ready_within(
                Instant::now() + Duration::from_secs(10),
                Duration::from_secs(5),
            )
            .await,
        PreviewState::Ready
    );

    // Render task exits with failure and drops sender -> Failed (404, not 503 forever).
    let (failed_tx, failed_rx) = watch::channel(false);
    let failed = Preview {
        requested: Arc::new(Notify::new()),
        completed: failed_rx,
    };
    drop(failed_tx);
    assert_eq!(
        failed
            .ready_within(
                Instant::now() + Duration::from_secs(10),
                Duration::from_secs(5),
            )
            .await,
        PreviewState::Failed
    );
}
