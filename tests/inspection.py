"""Direct-play inspection and preview tests using the production worker image."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import re
import subprocess
import time
from urllib.parse import urljoin

# Include a clip where a 16 KiB opening response would leave the index
# inside FFprobe's forward read buffer.
CLIP_DURATIONS = (0.9, 2, 4)


def fixture(path, run):
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=6:size=192x108:rate=24",
        "-threads", "1", "-c:v", "libx264", "-pix_fmt", "yuv420p10le",
        "-vf", "setparams=color_trc=smpte2084:color_primaries=bt2020:colorspace=bt2020nc",
        str(path / "hdr.mkv"))
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=6:size=192x108:rate=24",
        "-threads", "1", "-c:v", "libvpx", "-deadline", "realtime",
        str(path / "video.webm"))
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "styled.mkv"),
        "-f", "lavfi", "-i", "sine=frequency=880:duration=10",
        "-map", "0:v:0", "-map", "0:a:0", "-map", "1:a:0", "-map", "0:s", "-map", "0:t",
        "-c", "copy", "-c:a:1", "flac", "-ac:a:1", "2",
        "-metadata:s:a:0", "language=jpn", "-metadata:s:a:0", "title=Main",
        "-metadata:s:a:1", "language=eng", "-metadata:s:a:1", "title=Dub",
        "-disposition:a:0", "default", "-disposition:a:1", "0",
        "-disposition:s:0", "forced+default", "-disposition:s:1", "hearing_impaired",
        str(path / "multi.mkv"))
    # Keep the MP4 index after the media data to force a backward seek.
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "sample.mkv"),
        "-c", "copy", str(path / "tail.mp4"))
    short_mp4s(path, run)
    # Cover a clip where embedded fonts account for most of the file.
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "multi.mkv"), "-t", "2",
        "-map", "0:v", "-map", "0:a", "-map", "0:s", "-map", "0:t:0", "-c", "copy",
        str(path / "short.mkv"))
    # A sparse tail makes the input larger than the probe budget.
    with (path / "large.mkv").open("wb") as dest:
        dest.write((path / "multi.mkv").read_bytes())
        dest.truncate(32 << 20)


def short_mp4s(path, run):
    ff = ["ffmpeg", "-nostdin", "-v", "error", "-threads", "2"]
    primary = str(path / "clip-seed.mp4")
    run(*ff, "-f", "lavfi", "-i", "testsrc2=size=320x240:rate=12",
        "-f", "lavfi", "-i", "sine=frequency=440", "-t", "4",
        "-c:a", "aac", "-c:v", "libx264", "-threads", "2", "-g", "12", primary)
    for seconds in CLIP_DURATIONS:
        for layout in ("fast", "tail"):
            # No container suffix or channel hints are available to the worker.
            dest = path / f"clip-{layout}-{seconds}"
            flags = ["-movflags", "+faststart"] if layout == "fast" else []
            run(*ff, "-stream_loop", "-1", "-i", primary, "-t", str(seconds),
                "-c:v", "copy", "-ac", "6", "-c:a", "aac", *flags, "-f", "mp4", str(dest))
            data = dest.read_bytes()
            assert (data.index(b"moov") < data.index(b"mdat")) == (layout == "fast")

    # Put more top-level headers before the index than the byte budget permits.
    # Empty free boxes after mdat leave all sample offsets valid.
    data = (path / "clip-tail-2").read_bytes()
    index = data.index(b"moov") - 4
    over = path / "clip-oversize"
    over.write_bytes(data[:index] + b"\x00\x00\x00\x08free" * (1 << 18) + data[index:])
    assert run("ffprobe", "-v", "error", "-select_streams", "a", "-show_entries",
               "stream=channels", "-of", "csv=p=0", str(over)) == "6"


def request(file="multi.mkv", **fields):
    return {"sourceStream": {"streamUrl": "http://media-relay:8080/" + file,
                             "requiredHeaders": {"X-Fixture": "worker"},
                             "supportsByteRange": True, **fields}}


def expiry(seconds):
    return datetime.fromtimestamp(time.time() + seconds, timezone.utc).isoformat().replace("+00:00", "Z")


def ranges(stack, engine, name, size):
    rows = engine("exec", stack.origin, "cat", "/tmp/" + name + "-ranges").splitlines()
    return check_ranges(rows, size)


def check_ranges(rows, size):
    assert 1 <= len(rows) <= 128
    total = 0
    offsets = []
    for row in rows:
        match = re.fullmatch(r"206 bytes=(\d+)-(\d+) (\d+)", row)
        assert match, row
        start, end, sent = map(int, match.groups())
        clamped_end = min(end, size - 1)
        assert 0 <= start <= clamped_end < size and 0 < clamped_end - start + 1 == sent <= 1 << 20
        total += sent
        offsets.append(start)
    if size > 512 << 10:
        assert total <= (size * 15) // 16 and total <= 64 << 20
    else:
        assert len(rows) == 1 and total == size
    return offsets


def inspect_short_mp4s(stack, path, engine):
    names = []
    for seconds in CLIP_DURATIONS:
        for layout in ("fast", "tail"):
            name = f"clip-{layout}-{seconds}"
            for _ in range(12):
                names.append(name)
                media = stack.rpc("ProbeMedia", request(name, container="mkv"))
                assert media["container"] == "mp4" and media["videoCodec"] == "h264"
                audio, = media["audioTracks"]
                assert audio["codec"] == "aac" and audio["channels"] == 6

    names.append("clip-oversize")
    stack.rpc("ProbeMedia", request(names[-1]), "resource_exhausted")
    groups = []
    # Each inspection starts with the single 512 KiB opening range request.
    for row in engine("exec", stack.origin, "cat", "/tmp/clip-ranges").splitlines():
        if row.startswith("206 bytes=0-524287 "):
            groups.append([])
        groups[-1].append(row)
    for name, rows in zip(names, groups, strict=True):
        file = path / name
        size = file.stat().st_size
        offsets = check_ranges(rows, size)
        if name.startswith("clip-tail"):
            if size > 512 << 10:
                index = file.read_bytes().index(b"moov") - 4
                assert offsets[:2] == [0, index] and any(0 < i < index for i in offsets[2:])
            else:
                assert offsets == [0]
    stack.empty()
    print(f"PASS {len(names) - 1} bounded fast-start and tail-indexed MP4 probes, "
          "5.1 AAC and over-budget refusal")


def inspect(stack, path, engine):
    capabilities = stack.rpc("GetTransformCapabilities", {})["capabilities"]
    assert capabilities["supportsProbeMedia"] and capabilities["supportsGenerateTrickplay"]
    details = stack.rpc("ProbeMedia", request("probe.mkv", videoCodec="av1", container="mp4"))
    assert details["container"] == "mkv" and details["videoCodec"] == "h264"
    assert (details["width"], details["height"], details["bitDepth"]) == (320, 180, 8)
    assert 9.9 < details["durationSeconds"] < 10.1 and "hdrProfile" not in details
    first, second = details["audioTracks"]
    assert first == {"streamIndex": 1, "codec": "aac", "channels": 1, "language": "jpn",
                     "title": "Main", "isDefault": True}
    assert second == {"streamIndex": 2, "codec": "flac", "channels": 2, "language": "eng",
                      "title": "Dub"}
    styled, caption = details["subtitleTracks"]
    assert styled == {"streamIndex": 3, "codec": "ass", "language": "eng",
                      "title": "Styled subtitle", "forced": True, "isDefault": True}
    assert caption["codec"] == "webvtt" and caption["streamIndex"] == 4 and caption["hearingImpaired"]
    assert details["attachmentCount"] == details["embeddedFontCount"] == 2
    assert all(s not in json.dumps(details) for s in ("http://", "X-Fixture", "sessionId"))
    assert stack.rpc("ProbeMedia", request("large"))["audioTracks"] == details["audioTracks"]
    ranges(stack, engine, "probe", (path / "multi.mkv").stat().st_size)
    ranges(stack, engine, "large", (path / "large.mkv").stat().st_size)
    short = stack.rpc("ProbeMedia", request("short.mkv"))
    assert short["embeddedFontCount"] == 1 and short["audioTracks"] == details["audioTracks"]
    ranges(stack, engine, "short", (path / "short.mkv").stat().st_size)
    mp4 = stack.rpc("ProbeMedia", request("tail.mp4"))
    assert mp4["container"] == "mp4" and mp4["audioTracks"][0]["codec"] == "aac"
    tail_size = (path / "tail.mp4").stat().st_size
    offsets = ranges(stack, engine, "tail", tail_size)
    if tail_size > 512 << 10:
        assert any(a > b for a, b in zip(offsets, offsets[1:]))
    else:
        assert offsets == [0]
    print("PASS tail-indexed MP4 backward seek and short MKV with a large attachment")
    inspect_short_mp4s(stack, path, engine)
    hdr = stack.rpc("ProbeMedia", request("hdr.mkv"))
    assert hdr["bitDepth"] == 10 and hdr["hdrProfile"] == "HDR_PROFILE_HDR10"
    assert not hdr.get("audioTracks") and not hdr.get("subtitleTracks")
    webm = stack.rpc("ProbeMedia", request("video.webm"))
    assert webm["container"] == "webm" and webm["videoCodec"] == "vp8"
    stack.empty()
    print("PASS bounded HTTP ranges, 10-bit HDR, WebM, two audio tracks, ASS, WebVTT and two fonts")


def failures(stack):
    for name in ("ProbeMedia", "GenerateTrickplay"):
        stack.rpc(name, {}, "invalid_argument")
        stack.rpc(name, request(streamUrl="file:///etc/passwd"), "invalid_argument")
        stack.rpc(name, request(streamUrl="https://example.invalid/"), "invalid_argument")
        stack.rpc(name, request(requiredHeaders={"Range": "bytes=0-"}), "invalid_argument")
        stack.rpc(name, request(expiresAt=expiry(-60)), "failed_precondition")
        stack.rpc(name, request("invalid.mkv"), "unavailable")
    for key, value in (("intervalSeconds", 0), ("tileWidth", 0), ("tileHeight", 10000)):
        stack.rpc("GenerateTrickplay", {**request(), key: value}, "invalid_argument")
    for file, code in (("ignored", "failed_precondition"), ("bad-range", "data_loss"),
                       ("changed-length", "data_loss"), ("redirect", "failed_precondition")):
        stack.rpc("ProbeMedia", request(file), code)
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(stack.rpc, "ProbeMedia", request("slow"), "deadline_exceeded")
        time.sleep(1)
        stack.rpc("ProbeMedia", request(), "resource_exhausted")
        pending.result()
    assert 7 <= time.monotonic() - started < 13
    stack.rpc("GenerateTrickplay", request("slow", expiresAt=expiry(1)), "deadline_exceeded")
    stack.empty()
    assert stack.rpc("ProbeMedia", request())["container"] == "mkv"
    print("PASS denied inputs, range integrity, capacity, deadlines and recovery")


def previews(stack, dest, engine, fetch, scratch):
    result = stack.rpc("GenerateTrickplay", {**request(), "intervalSeconds": 2,
                                            "tileWidth": 128, "tileHeight": 72})
    sheet = result["trickplay"]
    assert result["transformSessionId"] and result["expiresAt"]
    assert (sheet["tileWidth"], sheet["tileHeight"], sheet["intervalSeconds"]) == (128, 72, 2)
    assert sorted(engine("exec", stack.worker, "find", scratch, "-type", "f",
                         "-exec", "basename", "{}", ";").splitlines()) == ["preview.jpg", "trickplay.vtt"]
    stack.rpc("GenerateTrickplay", request(), "resource_exhausted")
    # DirectStream trickplay uses isolated preview_slots and never consumes transform capacity.
    caps = stack.rpc("GetTransformCapabilities", {})["capabilities"]
    assert caps.get("activeSessions", 0) == 0, caps
    concurrent = stack.start("sample.mkv")
    stack.rpc("StopTransformSession", {"transformSessionId": concurrent["transformSessionId"]})
    vtt, sprite = sheet["vttUrl"], sheet["spriteUrls"][0]
    headers, body = fetch(vtt)
    assert headers["Content-Type"].startswith("text/vtt") and body.startswith(b"WEBVTT")
    assert b"00:00:02.000 --> 00:00:04.000\npreview.jpg#xywh=128,0,128,72" in body
    assert urljoin(vtt, "preview.jpg") == sprite
    headers, jpeg = fetch(sprite)
    assert headers["Content-Type"] == "image/jpeg" and headers["Cache-Control"] == "private, no-store"
    assert jpeg.startswith(b"\xff\xd8") and jpeg.endswith(b"\xff\xd9")
    path = dest / "direct.jpg"
    path.write_bytes(jpeg)
    pixels = subprocess.check_output(["ffmpeg", "-v", "error", "-i", str(path), "-filter_threads",
                                      "1", "-f", "rawvideo", "-pix_fmt", "gray", "-"])
    stride = sheet["columns"] * 128
    assert len(pixels) == stride * sheet["rows"] * 72
    tiles = [b"".join(pixels[x:x+128] for x in range(offset, stride * 72, stride))
             for offset in (0, 128)]
    assert tiles[0] != tiles[1] and min(map(max, tiles)) > 100
    fetch(urljoin(vtt, "stream.mp4"), status=404)
    fetch(vtt.rsplit("/", 2)[0] + "/bad/trickplay.vtt", status=404)
    for _ in range(2):
        stack.rpc("StopTransformSession", {"transformSessionId": result["transformSessionId"]})
    for url in (vtt, sprite):
        fetch(url, status=404)
    stack.empty()
    limit = expiry(3)
    short = stack.rpc("GenerateTrickplay", request(expiresAt=limit))
    assert datetime.fromisoformat(short["expiresAt"].replace("Z", "+00:00")) == datetime.fromisoformat(
        limit.replace("Z", "+00:00"))
    assert short["trickplay"]["tileWidth"] == 160
    fetch(short["trickplay"]["vttUrl"])
    time.sleep(4.1)
    fetch(short["trickplay"]["vttUrl"], status=404)
    fetch(short["trickplay"]["spriteUrls"][0], status=404)
    stack.empty()
    print("PASS ready direct-play previews, decoded JPEG tiles, signed URLs, release and source expiry")


def check(stack, path, dest, engine, fetch, scratch):
    inspect(stack, path, engine)
    failures(stack)
    previews(stack, dest, engine, fetch, scratch)


def scratch_failure(stack):
    stack.rpc("GenerateTrickplay", request(), "resource_exhausted")
    stack.empty()
    assert stack.rpc("ProbeMedia", request())["container"] == "mkv"
    print("PASS preview output budget, temporary directory cleanup and probe recovery")
