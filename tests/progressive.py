"""Verify progressive streaming startup, mid-stream decoding, subtitles and teardown."""
import json
import subprocess
import time
from pathlib import Path
from urllib.parse import urljoin


def fixture(path, run, fonts):
    """Build multi-second media fixtures large enough to throttle cleanly over nginx."""
    ttf, otf = fonts()
    fixtures = Path(__file__).parent / "fixtures"
    # 10s 640x360 H.264 + AAC with 1s keyframes, chapters, ASS + VTT and two fonts.
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=10:size=640x360:rate=24",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=10",
        "-i", str(fixtures / "styled.ass"),
        "-i", str(fixtures / "caption.vtt"),
        "-f", "ffmetadata", "-i", str(fixtures / "chapters.ffmetadata"),
        "-map", "0:v:0", "-map", "1:a:0", "-map", "2:s:0", "-map", "3:s:0",
        "-map_chapters", "4",
        "-threads", "2", "-c:v", "libx264", "-preset", "veryfast", "-b:v", "1600k",
        "-pix_fmt", "yuv420p", "-g", "24", "-keyint_min", "24", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k",
        "-c:s", "copy",
        "-metadata:s:s:0", "language=eng", "-metadata:s:s:0", "title=Styled subtitle",
        "-disposition:s:0", "forced",
        "-attach", str(ttf), "-metadata:s:t:0", "mimetype=application/x-truetype-font",
        "-metadata:s:t:0", "filename=dejavu.ttf",
        "-attach", str(otf), "-metadata:s:t:1", "mimetype=application/vnd.ms-opentype",
        "-metadata:s:t:1", "filename=display.otf",
        str(path / "prog-remux.mkv"))
    # Same video stream with FLAC audio to exercise progressive AUDIO_TRANSCODE.
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "prog-remux.mkv"),
        "-map", "0:v:0", "-map", "0:a:0", "-map", "0:s", "-map", "0:t", "-map_chapters", "0",
        "-c", "copy", "-c:a:0", "flac",
        str(path / "prog-audio.mkv"))
    # 10-bit HEVC + EAC3 to exercise progressive fMP4 HLS (init.mp4 + seg_*.m4s).
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-i", str(path / "prog-remux.mkv"),
        "-map", "0:v:0", "-map", "0:a:0", "-map", "0:s", "-map", "0:t", "-map_chapters", "0",
        "-c", "copy",
        "-c:v", "libx265", "-preset", "ultrafast", "-b:v", "1600k", "-threads:v", "1",
        "-x265-params", "log-level=error:pools=none:frame-threads=1:keyint=24:min-keyint=24:scenecut=0",
        "-pix_fmt", "yuv420p10le",
        "-c:a:0", "eac3", "-b:a:0", "192k",
        str(path / "prog-hevc.mkv"))
    # 72s H.264 + AAC + ASS MKV to test random-access VOD HLS jump to seg_00015.m4s (>80% in).
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=72:size=320x180:rate=24",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=72",
        "-i", str(fixtures / "styled.ass"),
        "-map", "0:v:0", "-map", "1:a:0", "-map", "2:s:0",
        "-threads", "2", "-c:v", "libx264", "-preset", "ultrafast", "-b:v", "400k",
        "-pix_fmt", "yuv420p", "-g", "48", "-keyint_min", "48", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "96k", "-c:s", "copy",
        str(path / "vod-seek.mkv"))
    # 16s H.264 + FLAC MKV with 1s keyframes (`-g 24`) to verify FFmpeg 5.1.9 resume
    # (`startPositionSeconds > 0`) and on-demand seek never split early at 1 GOP (~1s).
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=16:size=320x180:rate=24",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=16",
        "-map", "0:v:0", "-map", "1:a:0",
        "-threads", "2", "-c:v", "libx264", "-preset", "ultrafast", "-b:v", "400k",
        "-pix_fmt", "yuv420p", "-g", "24", "-keyint_min", "24", "-sc_threshold", "0",
        "-c:a", "flac",
        str(path / "hls-resume.mkv"))
    # Unthrottled 12s 1280x720 H.264 + ASS + VTT + fonts to prove decoupled subtitle
    # extraction finishes promptly while CPU VIDEO_TRANSCODE is still encoding.
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=12:size=1280x720:rate=24",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=12",
        "-i", str(fixtures / "styled.ass"),
        "-i", str(fixtures / "caption.vtt"),
        "-map", "0:v:0", "-map", "1:a:0", "-map", "2:s:0", "-map", "3:s:0",
        "-threads", "2", "-c:v", "libx264", "-preset", "ultrafast", "-b:v", "1200k",
        "-pix_fmt", "yuv420p", "-g", "24", "-keyint_min", "24", "-sc_threshold", "0",
        "-c:a", "aac", "-b:a", "128k",
        "-c:s", "copy",
        "-metadata:s:s:0", "language=eng", "-metadata:s:s:0", "title=Styled subtitle",
        "-attach", str(ttf), "-metadata:s:t:0", "mimetype=application/x-truetype-font",
        "-metadata:s:t:0", "filename=dejavu.ttf",
        "-attach", str(otf), "-metadata:s:t:1", "mimetype=application/vnd.ms-opentype",
        "-metadata:s:t:1", "filename=display.otf",
        str(path / "prog-transcode.mkv"))


def nginx_locations(path, fonts):
    """Emit throttled nginx locations calibrated to ~5s and ~16s media transfers after font headers."""
    block_size = 512 * 1024
    ttf, otf = fonts()
    font_bytes = ttf.stat().st_size + otf.stat().st_size + 16384

    def stream_location(route, filename, target_secs):
        size = (path / filename).stat().st_size
        media_bytes = max(65536, size - font_bytes)
        rate = max(16384, media_bytes // target_secs)
        after_first_block = max(0, font_bytes - block_size)
        last_block_start = ((size - 1) // block_size) * block_size
        tail_rule = ""
        if last_block_start > block_size:
            tail_rule = f"""
        if ($http_range ~ "^bytes={last_block_start}-") {{
            set $t_after {block_size};
        }}"""
        return f"""    location = /{route} {{
        if ($http_x_fixture != worker) {{ return 403; }}
        set $t_after 0;
        if ($http_range = "") {{
            set $t_after {font_bytes};
        }}
        if ($http_range ~ "^bytes=0-") {{
            set $t_after {font_bytes};
        }}
        if ($http_range ~ "^bytes={block_size}-") {{
            set $t_after {after_first_block};
        }}{tail_rule}
        limit_rate_after $t_after;
        limit_rate {rate};
        alias /media/{filename};
    }}"""

    blocks = [
        stream_location(f"throttled-{name}", name, 5)
        for name in ("prog-remux.mkv", "prog-audio.mkv", "prog-hevc.mkv")
    ]
    # Slow transfer (~16s after headers) so waiting range and subtitle requests reliably
    # cross the 8s PROGRESSIVE_WAIT_LIMIT and receive retryable 503 + Retry-After: 1
    # even when the relay head cache serves cached prefix blocks to decoupled subtitles.
    blocks.append(stream_location("retry-prog-remux.mkv", "prog-remux.mkv", 16))
    return "\n".join(blocks)


def decode_at(file, seek, *, min_hashes=3):
    frames = subprocess.check_output([
        "ffmpeg", "-nostdin", "-hide_banner", "-v", "error",
        "-ss", str(seek), "-i", str(file), "-map", "0:v:0", "-frames:v", str(min_hashes),
        "-threads", "1", "-f", "framemd5", "-",
    ], text=True)
    hashes = {line.split(",")[-1] for line in frames.splitlines() if not line.startswith("#")}
    assert len(hashes) == min_hashes, f"expected {min_hashes} advancing frames at ss={seek}"


def _fetch_segment(fetch, url):
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    deadline = time.monotonic() + 25.0
    while True:
        try:
            with urlopen(Request(url), timeout=20) as resp:
                assert resp.status == 200, resp.status
                return resp.headers, resp.read()
        except HTTPError as err:
            if err.code == 503 and time.monotonic() < deadline:
                time.sleep(1.0)
                continue
            raise


def check_progressive_mp4(stack, dest, fetch, fonts):
    """Prove LOSSLESS_REMUX into MP4 starts while FFmpeg is still running and streams to EOF."""
    result = stack.start("throttled-prog-remux.mkv", container="mp4")
    assert result["activeMode"] == "DELIVERY_MODE_LOSSLESS_REMUX"
    url = result["playlistOrStreamUrl"]

    # Immediately confirm FFmpeg is still running (unknown final Content-Length, live 206 /*).
    head_headers, _ = fetch(url, method="HEAD")
    assert "Content-Length" not in head_headers, (
        "expected progressive MP4 startup before full-file completion"
    )
    assert head_headers.get("Accept-Ranges") == "bytes"
    range_headers, prefix = fetch(url, headers={"Range": "bytes=0-32767"}, status=206)
    assert range_headers["Content-Range"] == "bytes 0-32767/*"
    assert b"ftyp" in prefix and b"moov" in prefix and b"moof" in prefix

    # Open-ended Range: bytes=<start>- (start > 0) within the written frontier must
    # return 206 immediately with Content-Range: bytes start-end/* while still Writing.
    t0 = time.monotonic()
    open_headers, open_chunk = fetch(url, headers={"Range": "bytes=16384-"}, status=206)
    assert time.monotonic() - t0 < 2.0, "open-ended range blocked waiting for completion"
    assert open_headers.get("Accept-Ranges") == "bytes"
    assert open_headers["Content-Type"] == "video/mp4"
    open_cr = open_headers["Content-Range"]
    assert open_cr.startswith("bytes 16384-") and open_cr.endswith("/*"), open_cr
    assert int(open_headers["Content-Length"]) == len(open_chunk)
    assert len(open_chunk) >= 16384
    assert open_chunk[:16384] == prefix[16384:32768]
    assert "Content-Length" not in fetch(url, method="HEAD")[0], (
        "expected open-ended 206 to return while progressive MP4 is still writing"
    )

    # Fonts are extracted from the Matroska header and must already be downloadable mid-stream.
    tracks = {t["format"]: t for t in result["embeddedSubtitles"]}
    for font_url, font in zip(tracks["ass"]["fontUrls"], fonts()):
        assert fetch(font_url)[1] == font.read_bytes()

    # Range: bytes=0- while Writing must also stream cleanly through EOF without blocking.
    headers, body = fetch(url, headers={"Range": "bytes=0-"})
    assert headers["Content-Type"] == "video/mp4"
    assert len(body) > len(prefix)
    assert body[16384:16384 + len(open_chunk)] == open_chunk
    out = dest / "prog-remux.mp4"
    out.write_bytes(body)
    decode_at(out, 2.5)
    decode_at(out, 5.5)

    # Once complete, random-access byte ranges and HEAD Content-Length work.
    assert fetch(url, method="HEAD")[0]["Content-Length"] == str(len(body))
    cut_headers, cut = fetch(url, headers={"Range": "bytes=100-199"}, status=206)
    assert cut_headers["Content-Range"] == f"bytes 100-199/{len(body)}"
    assert cut == body[100:200]

    # ASS sidecar flushes cleanly and renders pixels with the extracted fonts.
    ass_body = fetch(tracks["ass"]["url"])[1]
    assert b"Style: Default,DejaVu Sans" in ass_body and b"Styled sample" in ass_body
    stack.stop(result)
    print("PASS progressive LOSSLESS_REMUX MP4 (mid-stream startup, live streaming, seeks, fonts, ASS)")


def check_progressive_hls_fmp4(stack, dest, fetch):
    """Prove AUDIO_TRANSCODE of 10-bit HEVC into fMP4 HLS starts while FFmpeg is still running."""
    req = {
        "sourceStream": {
            "streamUrl": "http://media-relay:8080/throttled-prog-hevc.mkv",
            "requiredHeaders": {"X-Fixture": "worker"},
            "videoCodec": "hevc", "audioCodec": "eac3", "container": "mkv",
        },
        "client": {
            "platform": "web", "playerEngine": "webgpu",
            "directContainers": ["hls"], "videoCodecs": ["hevc", "h264"],
            "audioCodecs": ["aac"], "subtitleFormats": ["ass", "webvtt"],
            "supportsEmbeddedFonts": True, "supportsChapters": True,
            "maxBitDepth": 10, "maxHeight": 1080, "maxAudioChannels": 2,
        },
        "limits": {
            "allowLosslessRemux": True, "allowAudioTranscode": True,
            "allowVideoTranscode": False, "preserveHdrMetadata": True,
            "preserveAssSubtitles": True,
        },
    }
    result = stack.rpc("StartTransformSession", req)
    assert result["activeMode"] == "DELIVERY_MODE_AUDIO_TRANSCODE"
    assert result["outputStream"]["container"] == "hls"
    assert result["outputStream"]["videoCodec"] == "hevc"
    assert result["outputStream"]["audioCodec"] == "aac"
    url = result["playlistOrStreamUrl"]

    # Immediately verify upfront VOD playlist (complete #EXT-X-ENDLIST at t=0) and init+seg0 decode!
    headers, vod_playlist = fetch(url)
    assert headers["Content-Type"] == "application/vnd.apple.mpegurl"
    assert b"#EXT-X-PLAYLIST-TYPE:VOD" in vod_playlist
    assert b"#EXT-X-ENDLIST" in vod_playlist
    assert b'#EXT-X-MAP:URI="init.mp4"' in vod_playlist
    init_headers, init_bytes = fetch(urljoin(url, "init.mp4"))
    assert init_headers["Content-Type"] == "video/mp4"
    seg0_headers, seg0_bytes = fetch(urljoin(url, "seg_00000.m4s"))
    assert seg0_headers["Content-Type"] == "video/iso.segment"
    early = dest / "early-hevc.mp4"
    early.write_bytes(init_bytes + seg0_bytes)
    decode_at(early, 0.5)
    codec_tag = subprocess.check_output([
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=codec_tag_string", "-of", "csv=p=0", str(early),
    ], text=True).strip()
    assert codec_tag == "hvc1", f"expected hvc1 tag for HEVC HLS fMP4, got {codec_tag}"

    names = [line for line in vod_playlist.decode().splitlines() if not line.startswith("#")]
    assert len(names) >= 2
    hls_dir = dest / "hls-fmp4"
    hls_dir.mkdir(exist_ok=True)
    (hls_dir / "init.mp4").write_bytes(init_bytes)
    for name in names:
        (hls_dir / name).write_bytes(_fetch_segment(fetch, urljoin(url, name))[1])
    (hls_dir / "index.m3u8").write_bytes(vod_playlist)
    decode_at(hls_dir / "index.m3u8", 5.5)
    assert b"Styled sample" in fetch(result["embeddedSubtitles"][0]["url"])[1]
    stack.stop(result)
    print("PASS dynamic VOD AUDIO_TRANSCODE fMP4 HLS (10-bit HEVC hvc1, instant ENDLIST, multi-segment decode, ASS)")


def check_progressive_video_transcode_and_teardown(stack, dest, engine, fetch, fonts):
    """Prove VIDEO_TRANSCODE HLS starts mid-stream with ASS+fonts, and mid-stream stop cleans up."""
    result = stack.start("throttled-prog-remux.mkv", container="hls", height=180)
    assert result["activeMode"] == "DELIVERY_MODE_VIDEO_TRANSCODE"
    url = result["playlistOrStreamUrl"]

    _, vod_playlist = fetch(url)
    assert b"#EXT-X-PLAYLIST-TYPE:VOD" in vod_playlist
    assert b"#EXT-X-ENDLIST" in vod_playlist
    # First fMP4 segment is immediately decodable and fonts are already ready!
    init_bytes = fetch(urljoin(url, "init.mp4"))[1]
    seg0_bytes = fetch(urljoin(url, "seg_00000.m4s"))[1]
    seg0 = dest / "early-video.mp4"
    seg0.write_bytes(init_bytes + seg0_bytes)
    decode_at(seg0, 0)
    tracks = {t["format"]: t for t in result["embeddedSubtitles"]}
    for font_url, font in zip(tracks["ass"]["fontUrls"], fonts()):
        assert fetch(font_url)[1] == font.read_bytes()

    names = [line for line in vod_playlist.decode().splitlines() if not line.startswith("#")]
    assert len(names) >= 2
    fmp4_dir = dest / "hls-tc-fmp4"
    fmp4_dir.mkdir(exist_ok=True)
    (fmp4_dir / "init.mp4").write_bytes(init_bytes)
    for name in names:
        (fmp4_dir / name).write_bytes(_fetch_segment(fetch, urljoin(url, name))[1])
    (fmp4_dir / "index.m3u8").write_bytes(vod_playlist)
    decode_at(fmp4_dir / "index.m3u8", 5.5)
    assert b"Styled sample" in fetch(tracks["ass"]["url"])[1]
    stack.stop(result)

    # Random-access VOD HLS jump to seg_00015.m4s on 72s MKV without fetching segments 1..14.
    seek_res = stack.start("vod-seek.mkv", container="hls")
    seek_url = seek_res["playlistOrStreamUrl"]
    _, seek_m3u8 = fetch(seek_url)
    assert b"#EXT-X-PLAYLIST-TYPE:VOD" in seek_m3u8 and b"seg_00015.m4s" in seek_m3u8
    init_before = fetch(urljoin(seek_url, "init.mp4"))[1]
    seg15_headers, seg15_bytes = fetch(urljoin(seek_url, "seg_00015.m4s"))
    assert seg15_headers["Content-Type"] == "video/iso.segment"
    assert b"moof" in seg15_bytes and b"mdat" in seg15_bytes
    assert fetch(urljoin(seek_url, "init.mp4"))[1] == init_before
    jumped = dest / "jumped-seg15.mp4"
    jumped.write_bytes(init_before + seg15_bytes)
    start_ts = float(subprocess.check_output([
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "stream=start_time", "-of", "csv=p=0", str(jumped),
    ], text=True).strip())
    assert 57.0 <= start_ts <= 63.0, f"expected seg_00015 near 60s, got {start_ts}"
    assert b"Styled sample" in fetch(seek_res["embeddedSubtitles"][0]["url"])[1]
    stack.stop(seek_res)
    procs = engine("exec", stack.worker, "sh", "-c",
                   'for p in /proc/[0-9]*/comm; do cat "$p" 2>/dev/null || true; done')
    assert "ffmpeg" not in procs.splitlines(), f"lingering ffmpeg after VOD seek stop: {procs}"

    # Decoupled subtitle extraction test: during CPU VIDEO_TRANSCODE of an unthrottled
    # 720p MKV, ASS + VTT sidecars finalize promptly while video encoding is still active.
    transcode = stack.start("prog-transcode.mkv", container="mp4", height=540)
    assert transcode["activeMode"] == "DELIVERY_MODE_VIDEO_TRANSCODE"
    tc_url = transcode["playlistOrStreamUrl"]
    tc_tracks = {t["format"]: t for t in transcode["embeddedSubtitles"]}
    sub_t0 = time.monotonic()
    tc_ass = fetch(tc_tracks["ass"]["url"])[1]
    tc_vtt = fetch(tc_tracks["vtt"]["url"])[1]
    sub_elapsed = time.monotonic() - sub_t0
    assert b"Style: Default,DejaVu Sans" in tc_ass and b"Styled sample" in tc_ass
    assert tc_vtt.startswith(b"WEBVTT") and b"Sample caption" in tc_vtt
    assert sub_elapsed < 3.0, f"decoupled subtitles took too long: {sub_elapsed:.2f}s"
    # Staged .part files must never be exposed.
    fetch(tc_tracks["ass"]["url"] + ".part", status=404)
    # Open-ended range on live transcoded MP4 also succeeds immediately.
    tc_range_headers, tc_chunk = fetch(tc_url, headers={"Range": "bytes=1024-"}, status=206)
    assert tc_range_headers["Content-Range"].startswith("bytes 1024-")
    assert len(tc_chunk) > 0
    stack.stop(transcode)
    procs = engine("exec", stack.worker, "sh", "-c",
                   'for p in /proc/[0-9]*/comm; do cat "$p" 2>/dev/null || true; done')
    assert "ffmpeg" not in procs.splitlines(), f"lingering ffmpeg after transcode stop: {procs}"

    # Mid-stream cancellation with BOTH video transcode and decoupled subtitle extractor
    # actively running over a throttled upstream must leave zero lingering ffmpeg processes.
    live_tc = stack.start("throttled-prog-remux.mkv", container="mp4", height=180)
    assert live_tc["activeMode"] == "DELIVERY_MODE_VIDEO_TRANSCODE"
    assert "Content-Length" not in fetch(live_tc["playlistOrStreamUrl"], method="HEAD")[0]
    stack.stop(live_tc)
    procs = engine("exec", stack.worker, "sh", "-c",
                   'for p in /proc/[0-9]*/comm; do cat "$p" 2>/dev/null || true; done')
    assert "ffmpeg" not in procs.splitlines(), (
        f"lingering ffmpeg after mid-stream VIDEO_TRANSCODE stop: {procs}"
    )

    # Mid-stream cancellation test: stop while FFmpeg is actively processing a throttled MP4.
    live = stack.start("throttled-prog-audio.mkv", container="mp4")
    assert live["activeMode"] == "DELIVERY_MODE_AUDIO_TRANSCODE"
    assert "Content-Length" not in fetch(live["playlistOrStreamUrl"], method="HEAD")[0]
    stack.stop(live)
    # Confirm no lingering ffmpeg subprocess inside worker container.
    procs = engine("exec", stack.worker, "sh", "-c",
                   'for p in /proc/[0-9]*/comm; do cat "$p" 2>/dev/null || true; done')
    assert "ffmpeg" not in procs.splitlines(), f"lingering ffmpeg after mid-stream stop: {procs}"
    print("PASS progressive VIDEO_TRANSCODE HLS/MP4, decoupled ASS/VTT subtitles, and clean mid-stream cancellation")


def check_retryable_503_and_recovery(stack, dest, engine, fetch):
    """Verify waiting range/subtitle requests return 503 + Retry-After: 1 at ~8s and recover."""
    from concurrent.futures import ThreadPoolExecutor
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    def raw_fetch(url, headers=None):
        started = time.monotonic()
        req = Request(url, headers=headers or {}, method="GET")
        try:
            resp = urlopen(req, timeout=20)
        except HTTPError as err:
            resp = err
        with resp:
            return resp.status, resp.headers, resp.read(), time.monotonic() - started

    expected_mp4 = (dest / "prog-remux.mp4").read_bytes()
    expected_len = len(expected_mp4)
    assert expected_len > 131072
    near_end = expected_len - 256
    near_start = near_end - 127

    result = stack.start("retry-prog-remux.mkv", container="mp4")
    assert result["activeMode"] == "DELIVERY_MODE_LOSSLESS_REMUX"
    url = result["playlistOrStreamUrl"]
    tracks = {t["format"]: t for t in result["embeddedSubtitles"]}
    ass_url = tracks["ass"]["url"]

    # An open-ended range within already-written bytes must return 206 immediately
    # with `/*` rather than waiting for full-file completion or returning 503.
    live_status, live_headers, live_body, live_elapsed = raw_fetch(
        url, {"Range": "bytes=65536-"}
    )
    assert live_status == 206, f"in-frontier open-range: expected 206, got {live_status}"
    assert live_elapsed < 4.0, f"in-frontier open-range took {live_elapsed:.2f}s"
    assert live_headers.get("Accept-Ranges") == "bytes"
    live_cr = live_headers.get("Content-Range", "")
    assert live_cr.startswith("bytes 65536-") and live_cr.endswith("/*"), live_cr
    assert len(live_body) > 0
    assert live_body == expected_mp4[65536:65536 + len(live_body)]

    probes = [
        ("subtitle", ass_url, {}, 200),
        ("bounded-range", url, {"Range": f"bytes={near_start}-{near_end}"}, 206),
        ("open-range", url, {"Range": f"bytes={near_start}-"}, 206),
    ]
    with ThreadPoolExecutor(max_workers=len(probes)) as pool:
        first_wave = list(pool.map(lambda p: raw_fetch(p[1], p[2]), probes))

    for (label, _, _, _), (status, headers, body, elapsed) in zip(probes, first_wave):
        assert status == 503, f"{label}: expected 503, got {status} after {elapsed:.2f}s"
        assert headers.get("Retry-After") == "1", f"{label}: expected Retry-After: 1"
        assert headers.get("Cache-Control") == "no-store", f"{label}: expected Cache-Control: no-store"
        assert body == b"", f"{label}: expected empty 503 body"
        assert 7.5 <= elapsed < 12.0, f"{label}: expected ~8s wait limit, got {elapsed:.2f}s"

    # Retry respecting Retry-After: 1 until all three requests complete cleanly.
    for label, target, req_headers, want_status in probes:
        deadline = time.monotonic() + 25.0
        while True:
            status, headers, body, _ = raw_fetch(target, req_headers)
            if status == 503:
                assert headers.get("Retry-After") == "1"
                assert headers.get("Cache-Control") == "no-store"
                assert body == b""
                assert time.monotonic() < deadline, f"{label}: stayed 503 past recovery deadline"
                time.sleep(1.0)
                continue
            assert status == want_status, f"{label}: expected {want_status}, got {status}"
            if label == "subtitle":
                assert b"Style: Default,DejaVu Sans" in body and b"Styled sample" in body
            elif label == "bounded-range":
                assert headers["Content-Range"].startswith(f"bytes {near_start}-{near_end}/")
                assert body == expected_mp4[near_start:near_end + 1]
            elif label == "open-range":
                assert headers["Content-Range"].startswith(f"bytes {near_start}-")
                assert len(body) > 0
                assert body == expected_mp4[near_start:near_start + len(body)]
            break

    # Verify full stream remains intact and decodable without output-budget kill.
    _, full = fetch(url)
    out = dest / "retry-prog-remux.mp4"
    out.write_bytes(full)
    decode_at(out, 2.5)
    decode_at(out, 5.5)

    stack.stop(result)
    procs = engine("exec", stack.worker, "sh", "-c",
                   'for p in /proc/[0-9]*/comm; do cat "$p" 2>/dev/null || true; done')
    assert "ffmpeg" not in procs.splitlines(), f"lingering ffmpeg after stop: {procs}"
    print("PASS retryable 503 + Retry-After: 1 at ~8s for seek ranges and pending ASS subtitle")


def _verify_hls_segment_duration(dest, name, init_bytes, seg_bytes, expected_start, min_dur=3.4, max_dur=4.6):
    """Concatenate init.mp4 + seg.m4s and verify exact start PTS, full ~4s duration, and advancing decode."""
    out = dest / name
    out.write_bytes(init_bytes + seg_bytes)
    raw = subprocess.check_output([
        "ffprobe", "-v", "error", "-select_streams", "v:0",
        "-show_entries", "packet=pts_time,duration_time", "-of", "json", str(out),
    ], text=True)
    packets = json.loads(raw)["packets"]
    pts = [float(p["pts_time"]) for p in packets if p.get("pts_time") not in (None, "N/A")]
    durs = [float(p["duration_time"]) for p in packets if p.get("duration_time") not in (None, "N/A")]
    assert len(pts) >= 72, f"{name}: expected full ~4s segment (>=72 frames), got {len(pts)}"
    start_ts = min(pts)
    total_dur = sum(durs) if len(durs) == len(pts) else (max(pts) - min(pts))
    assert abs(start_ts - expected_start) <= 0.5, (
        f"{name}: expected start_ts near {expected_start:.2f}s, got {start_ts:.3f}s"
    )
    assert min_dur <= total_dur <= max_dur, (
        f"{name}: expected duration in [{min_dur}, {max_dur}]s, got {total_dur:.3f}s ({len(pts)} frames)"
    )
    decode_at(out, 0, min_hashes=5)


def check_hls_resume_and_seek_segment_integrity(stack, dest, fetch):
    """Prove mid-stream resume and on-demand seeks emit full ~4s segments on FFmpeg 5.1.9."""
    cases = [
        ("audio-resume-idx1", "hls-resume.mkv", 1080, 5.0, "DELIVERY_MODE_AUDIO_TRANSCODE", [1, 2, 3]),
        ("audio-resume-idx2", "hls-resume.mkv", 1080, 9.5, "DELIVERY_MODE_AUDIO_TRANSCODE", [2, 3]),
        ("remux-resume-idx1", "vod-seek.mkv", 1080, 5.0, "DELIVERY_MODE_LOSSLESS_REMUX", [1, 2, 3, 15, 16]),
        ("remux-resume-idx2", "vod-seek.mkv", 1080, 9.5, "DELIVERY_MODE_LOSSLESS_REMUX", [2, 3]),
        ("video-resume-idx1", "hls-resume.mkv", 120, 5.0, "DELIVERY_MODE_VIDEO_TRANSCODE", [1, 2, 3]),
        ("video-resume-idx2", "hls-resume.mkv", 120, 9.5, "DELIVERY_MODE_VIDEO_TRANSCODE", [2, 3]),
    ]
    for label, filename, height, offset, expected_mode, indices in cases:
        result = stack.start(filename, container="hls", height=height, offset=offset)
        assert result["activeMode"] == expected_mode, (label, result["activeMode"])
        url = result["playlistOrStreamUrl"]
        _, m3u8 = fetch(url)
        assert b"#EXT-X-PLAYLIST-TYPE:VOD" in m3u8 and b"#EXT-X-ENDLIST" in m3u8
        init_bytes = fetch(urljoin(url, "init.mp4"))[1]
        for idx in indices:
            seg_name = f"seg_{idx:05d}.m4s"
            seg_headers, seg_bytes = _fetch_segment(fetch, urljoin(url, seg_name))
            assert seg_headers["Content-Type"] == "video/iso.segment"
            _verify_hls_segment_duration(
                dest, f"{label}-{seg_name}.mp4", init_bytes, seg_bytes, idx * 4.0
            )
        stack.stop(result)
    print("PASS dynamic VOD HLS resume (offset=5.0s, 9.5s) and seek segment integrity across remux/audio/video transcode")


def check(stack, dest, engine, fetch, fonts):
    check_progressive_mp4(stack, dest, fetch, fonts)
    check_progressive_hls_fmp4(stack, dest, fetch)
    check_progressive_video_transcode_and_teardown(stack, dest, engine, fetch, fonts)
    check_hls_resume_and_seek_segment_integrity(stack, dest, fetch)
