"""Container verification for probe reuse, font budgets, and sanitized rejection logs."""
import json
import metrics


def check_probe_reuse_and_logs(stack, fetch):
    before = metrics.scrape(stack, fetch)["probe_cache_total"]
    # ProbeMedia populates the cache for multi.mkv.
    info = stack.rpc("ProbeMedia", {
        "sourceStream": {
            "streamUrl": "http://media-relay:8080/multi.mkv",
            "requiredHeaders": {"X-Fixture": "worker"},
            "supportsByteRange": True,
        }
    })
    assert info["container"] == "mkv" and info["embeddedFontCount"] == 2

    # StartTransformSession with the same origin/path/headers hits the probe cache.
    res = stack.start("multi.mkv")
    after = metrics.scrape(stack, fetch)["probe_cache_total"]
    assert after["hit"] == before["hit"] + 1, (before, after)
    assert after["miss"] == before["miss"], (before, after)
    stack.stop(res)
    print("PASS container probe cache hit across ProbeMedia -> StartTransformSession")


def check_font_budget_and_sanitized_logs(stack, engine, fetch):
    # Styled MKV has 2 embedded fonts; container runs with SUYORI_WORKER_MAX_FONTS=1.
    strict_req = {
        "sourceStream": {
            "streamUrl": "http://media-relay:8080/styled.mkv?sig=SECRET_SIG_TOKEN_42",
            "requiredHeaders": {"X-Fixture": "worker"},
            "videoCodec": "h264",
            "audioCodec": "aac",
            "container": "mkv",
        },
        "client": {
            "directContainers": ["mp4"],
            "videoCodecs": ["h264"],
            "audioCodecs": ["aac"],
            "subtitleFormats": ["ass", "webvtt"],
            "supportsEmbeddedFonts": True,
            "supportsChapters": True,
            "maxHeight": 1080,
            "maxAudioChannels": 2,
        },
        "limits": {
            "allowLosslessRemux": True,
            "allowAudioTranscode": True,
            "allowVideoTranscode": False,
            "preserveHdrMetadata": True,
            "preserveAssSubtitles": True,
        },
    }
    err = stack.rpc("StartTransformSession", strict_req, "resource_exhausted")
    assert "font budget exceeded" in err["message"], err
    stack.empty()

    # With preserveAssSubtitles=False, degrade gracefully and retain 1 font.
    before_drops = metrics.scrape(stack, fetch)["fonts_dropped_total"]["budget"]
    degraded_req = {**strict_req, "limits": {**strict_req["limits"], "preserveAssSubtitles": False}}
    res = stack.rpc("StartTransformSession", degraded_req)
    ass = next(t for t in res["embeddedSubtitles"] if t["format"] == "ass")
    assert len(ass["fontUrls"]) == 1, ass
    after_drops = metrics.scrape(stack, fetch)["fonts_dropped_total"]["budget"]
    assert after_drops == before_drops + 1, (before_drops, after_drops)
    stack.stop(res)

    logs = engine("logs", stack.worker)
    assert "SECRET_SIG_TOKEN_42" not in logs, "leaked signed query token in worker logs"
    assert "http://media-relay:8080/styled.mkv" not in logs, "leaked media URL in worker logs"
    parsed_warn = False
    for line in logs.splitlines():
        try:
            entry = json.loads(line)
        except json.JSONDecodeError:
            continue
        fields = entry.get("fields", {})
        if fields.get("operation") == "start_transform_session" and fields.get("category") == "font_budget":
            parsed_warn = True
            break
    assert parsed_warn, f"expected structured font_budget rejection log:\n{logs}"
    print("PASS configurable font budget strict rejection, graceful degradation, metric and sanitized logs")
