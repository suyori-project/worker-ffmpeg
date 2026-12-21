"""Verify actual container, decoded depth and preserved tracks over ConnectRPC."""
import json
import subprocess

import inspection
import metrics


def fixture(path, run):
    def convert(name, source, *options):
        run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
            "-i", str(path / source), *options, str(path / name))

    convert("main10.mkv", "multi.mkv",
            "-map", "0:v:0", "-map", "0:a", "-map", "0:s", "-map", "0:t",
            "-map_chapters", "0", "-c", "copy",
            "-c:v", "libx265", "-preset", "ultrafast", "-threads:v", "1",
            "-x265-params", "log-level=error:pools=none:frame-threads=1",
            "-pix_fmt", "yuv420p10le", "-g", "24", "-c:a:0", "eac3", "-b:a:0", "192k")
    convert("avc10.mkv", "sample.mkv", "-c:v", "libx264", "-threads:v", "1",
            "-pix_fmt", "yuv420p10le", "-g", "24", "-c:a", "copy")
    convert("hdr-audio.mkv", "hdr.mkv", "-i", str(path / "sample.mkv"),
            "-map", "0:v:0", "-map", "1:a:0", "-shortest", "-c", "copy")
    convert("vp9.mkv", "sample.mkv", "-t", "4", "-threads:v", "1",
            "-c:v", "libvpx-vp9", "-deadline", "realtime", "-cpu-used", "8",
            "-c:a", "libopus")


def request(file="main10.mkv", *, depth=10, video=False, containers=("mp4", "webm", "mkv")):
    req = inspection.request(file, videoCodec="hevc", audioCodec="eac3", container="mkv")
    req["client"] = {
        "platform": "web", "playerEngine": "html5-video",
        "directContainers": containers, "videoCodecs": ["h264", "hevc", "vp9", "av1"],
        "audioCodecs": ["aac", "opus", "flac"], "subtitleFormats": ["ass", "webvtt"],
        "supportsEmbeddedFonts": True, "supportsChapters": True,
        "maxBitDepth": depth, "maxHeight": 1080, "maxAudioChannels": 2,
    }
    req["limits"] = {
        "allowLosslessRemux": True, "allowAudioTranscode": True,
        "allowVideoTranscode": video, "preserveHdrMetadata": True, "preserveAssSubtitles": True,
    }
    return req


def streams(path):
    return json.loads(subprocess.check_output([
        "ffprobe", "-v", "error", "-of", "json", "-show_streams", "-show_chapters",
        "-show_format", str(path),
    ]))


def frames(path):
    hashes = subprocess.check_output([
        "ffmpeg", "-v", "error", "-i", str(path), "-map", "0:v:0", "-threads", "1",
        "-fps_mode", "passthrough", "-f", "framemd5", "-",
    ], text=True)
    return [row.split(",")[-1].strip() for row in hashes.splitlines() if not row.startswith("#")]


def check_mp4_header(fetch, url, *, fragmented=False, expected_frames=240):
    # Read only the first range of the generated ten-second clip. A browser
    # needs the duration and complete sample table before downloading the file.
    headers, prefix = fetch(url, headers={"Range": "bytes=0-32767"}, status=206)
    assert len(prefix) == 32768 < int(headers["Content-Range"].split("/")[-1])
    # Inspect just the top-level boxes before the first media payload.
    boxes = []
    offset = 0
    while offset + 8 <= len(prefix):
        size = int.from_bytes(prefix[offset:offset + 4], "big")
        boxes.append(prefix[offset + 4:offset + 8])
        if boxes[-1] == b"mdat":
            break
        assert size >= 8
        offset += size
    assert boxes[-1] == b"mdat" and b"moov" in boxes
    assert (b"moof" in boxes) == fragmented
    if fragmented:
        assert b"sidx" in boxes
        return
    metadata = json.loads(subprocess.check_output([
        "ffprobe", "-v", "quiet", "-f", "mov", "-show_entries",
        "stream=codec_type,start_time,duration,nb_frames", "-of", "json", "pipe:0",
    ], input=prefix))
    video, audio = metadata["streams"][:2]
    assert video["codec_type"] == "video" and int(video["nb_frames"]) == expected_frames
    assert audio["codec_type"] == "audio"
    for track in (video, audio):
        assert abs(float(track["duration"]) - 10) < 0.15
        assert abs(float(track["start_time"])) < 0.08


def delivered(stack, req, fetch, decode, path, mode, container, video, audio, pixel_format):
    result = stack.rpc("StartTransformSession", req)
    assert result["activeMode"] == "DELIVERY_MODE_" + mode
    output = result["outputStream"]
    assert output["container"] == container and output["supportsByteRange"]
    assert output["videoCodec"] == video and output["audioCodec"] == audio
    assert output["streamUrl"] == result["playlistOrStreamUrl"]
    headers, body = fetch(output["streamUrl"])
    mime = {"mp4": "video/mp4", "mkv": "video/x-matroska", "webm": "video/webm"}
    assert headers["Content-Type"] == mime[container]
    assert fetch(output["streamUrl"], headers={"Range": "bytes=80-159"}, status=206)[1] == body[80:160]
    path.write_bytes(body)
    if container == "mp4":
        # Frame rate conversion can add a frame. Check the index against
        # decoded output for transcodes and the exact source count for copies.
        expected = len(frames(path)) if mode == "VIDEO_TRANSCODE" else 240
        fragmented = "mp4" not in req["client"]["directContainers"]
        check_mp4_header(fetch, output["streamUrl"], fragmented=fragmented, expected_frames=expected)
    data = streams(path)
    assert data["format"]["format_name"].startswith({"mp4": "mov,mp4", "mkv": "matroska",
                                                    "webm": "matroska,webm"}[container])
    video_track, audio_track = data["streams"][:2]
    assert video_track["codec_name"] == video and video_track["pix_fmt"] == pixel_format
    assert audio_track["codec_name"] == audio
    decode(path)
    return result


def main10(stack, source, dest, fetch, decode, fonts):
    path = dest / "primary.mp4"
    original = streams(source / "main10.mkv")
    assert original["streams"][0]["profile"] == "Main 10"
    assert [s["codec_name"] for s in original["streams"][1:3]] == ["eac3", "flac"]
    req = request()
    plan = stack.rpc("PlanTransform", req)
    assert plan["feasible"] and plan["plannedMode"] == "DELIVERY_MODE_AUDIO_TRANSCODE"
    before = metrics.scrape(stack, fetch)["operations_total"]
    result = delivered(stack, req, fetch, decode, path, "AUDIO_TRANSCODE",
                       "mp4", "hevc", "aac", "yuv420p10le")
    after = metrics.scrape(stack, fetch)["operations_total"]
    assert after["start", "success"] == before["start", "success"] + 1
    assert after["start", "failure"] == before["start", "failure"]
    copied = frames(path)
    assert len(copied) == 240 and copied == frames(source / "main10.mkv")
    pcm = subprocess.check_output(["ffmpeg", "-v", "error", "-i", str(path),
                                   "-map", "0:a:0", "-t", "1", "-ac", "1", "-f", "s16le", "-"])
    assert len(pcm) > 80000 and any(pcm)
    assert [chapter["title"] for chapter in result["chapters"]] == ["Opening", "Episode"]
    tracks = {track["format"]: track for track in result["embeddedSubtitles"]}
    assert b"Styled sample" in fetch(tracks["ass"]["url"])[1]
    assert b"Sample caption" in fetch(tracks["vtt"]["url"])[1]
    font_urls = tracks["ass"]["fontUrls"]
    assert [fetch(url)[1] for url in font_urls] == [font.read_bytes() for font in fonts()]
    stack.stop(result)
    for url in font_urls + [track["url"] for track in tracks.values()]:
        fetch(url, status=404)
    print("PASS one HEVC Main 10 MP4 conversion, 240 identical frames, AAC, seek, ASS, VTT, fonts and chapters")


def check(stack, source, dest, fetch, decode, fonts):
    main10(stack, source, dest, fetch, decode, fonts)

    for containers in [("fmp4",), ("fmp4", "mp4")]:
        path = dest / "layout.mp4"
        result = delivered(stack, request(containers=containers), fetch, decode, path,
                           "AUDIO_TRANSCODE", "mp4", "hevc", "aac", "yuv420p10le")
        stack.stop(result)
    print("PASS full duration and 240 samples in first MP4 range, explicit fMP4, seeks and cleanup")

    # A descriptor has no depth. Startup must inspect the actual stream.
    for req in [
        request(depth=8), request(depth=7, video=True), request(containers=["mkv"]),
        request("avc10.mkv"), request("hdr-audio.mkv", depth=8, video=True),
    ]:
        stack.rpc("StartTransformSession", req, "failed_precondition")
        stack.empty()
    no_styling = request()
    no_styling["client"]["subtitleFormats"] = ["webvtt"]
    stack.rpc("StartTransformSession", no_styling, "failed_precondition")
    stack.empty()

    for req in [request(depth=8, video=True), request("avc10.mkv", video=True)]:
        result = delivered(stack, req, fetch, decode, dest / "converted.mp4", "VIDEO_TRANSCODE",
                           "mp4", "h264", "aac", "yuv420p")
        stack.stop(result)
    stack.stop(delivered(stack, request("sample.mkv", depth=8), fetch, decode, dest / "avc.mp4",
                         "LOSSLESS_REMUX", "mp4", "h264", "aac", "yuv420p"))
    stack.stop(delivered(stack, request(depth=0), fetch, decode, dest / "unspecified.mp4",
                         "AUDIO_TRANSCODE", "mp4", "hevc", "aac", "yuv420p10le"))
    stack.stop(delivered(stack, request("vp9.mkv"), fetch, decode, dest / "test.webm",
                         "LOSSLESS_REMUX", "webm", "vp9", "opus", "yuv420p"))

    native = request()
    native["client"].update(platform="linux", playerEngine="libmpv")
    native["client"]["audioCodecs"].append("eac3")
    path = dest / "native.mkv"
    result = delivered(stack, native, fetch, decode, path, "LOSSLESS_REMUX", "mkv",
                       "hevc", "eac3", "yuv420p10le")
    data = streams(path)
    types = [track["codec_type"] for track in data["streams"]]
    assert types.count("attachment") == types.count("subtitle") == len(data["chapters"]) == 2
    stack.stop(result)
    print("PASS 8-bit output, Hi10P guard, HDR and policy refusals, unknown ceiling, WebM, native MKV and cleanup")

    hdr = request("hdr-audio.mkv")
    hdr["client"].update(platform="linux", playerEngine="libmpv", hdrProfiles=["HDR_PROFILE_HDR10"])
    hdr_path = dest / "hdr-output.mkv"
    result = delivered(stack, hdr, fetch, decode, hdr_path, "LOSSLESS_REMUX", "mkv",
                       "h264", "aac", "yuv420p10le")
    assert result["outputStream"]["hdrProfile"] == "HDR_PROFILE_HDR10"
    assert streams(hdr_path)["streams"][0]["color_transfer"] == "smpte2084"
    stack.stop(result)
    print("PASS native Hi10P copy with HDR transfer metadata intact")
