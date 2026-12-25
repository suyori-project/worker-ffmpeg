use super::*;

fn valid_config() -> WorkerFfmpegConfig {
    WorkerFfmpegConfig {
        media_relay_origin: "http://media-relay:8080".into(),
        ..Default::default()
    }
}

#[test]
fn default_output_budget_supports_multi_gib_episodes() {
    let cfg = valid_config();
    assert_eq!(cfg.max_output_bytes, 8 * 1024 * 1024 * 1024);
    assert_eq!(RECOMMENDED_MIN_OUTPUT_BYTES, 1024 * 1024 * 1024);
    assert_eq!(cfg.idle_timeout_secs, DEFAULT_IDLE_TIMEOUT_SECS);
    assert_eq!(DEFAULT_IDLE_TIMEOUT_SECS, 300);
    assert_eq!(DEFAULT_HLS_SEGMENT_SECS, 6);
    assert!(!cfg.is_output_budget_low());
    assert!(cfg.validate().is_ok());

    let low = WorkerFfmpegConfig {
        max_output_bytes: 512 * 1024 * 1024,
        ..valid_config()
    };
    assert!(low.is_output_budget_low());
    assert!(low.validate().is_ok());

    let min_ok = WorkerFfmpegConfig {
        max_output_bytes: MIN_OUTPUT_BYTES,
        ..valid_config()
    };
    assert!(min_ok.is_output_budget_low());
    assert!(min_ok.validate().is_ok());

    for bad in [
        WorkerFfmpegConfig {
            max_output_bytes: MIN_OUTPUT_BYTES - 1,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            max_output_bytes: MAX_OUTPUT_BYTES + 1,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            idle_timeout_secs: 0,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            idle_timeout_secs: 604801,
            ..valid_config()
        },
    ] {
        assert!(bad.validate().is_err(), "expected invalid config: {bad:?}");
    }
}

#[test]
fn font_budget_defaults_and_bounds_are_validated() {
    let cfg = valid_config();
    assert_eq!(cfg.max_fonts, 64);
    assert_eq!(cfg.max_font_bytes, 32 * 1024 * 1024);
    assert_eq!(cfg.max_font_total_bytes, 256 * 1024 * 1024);
    assert!(cfg.validate().is_ok());

    for bad in [
        WorkerFfmpegConfig {
            max_fonts: 0,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            max_fonts: MAX_FONTS_LIMIT + 1,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            max_font_bytes: MIN_FONT_BYTES - 1,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            max_font_bytes: MAX_FONT_BYTES_LIMIT + 1,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            max_font_total_bytes: MAX_FONT_TOTAL_BYTES_LIMIT + 1,
            ..valid_config()
        },
        WorkerFfmpegConfig {
            max_font_bytes: 32 * 1024 * 1024,
            max_font_total_bytes: 16 * 1024 * 1024,
            ..valid_config()
        },
    ] {
        assert!(bad.validate().is_err(), "expected invalid config: {bad:?}");
    }
}
