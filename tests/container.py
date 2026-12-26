"""Run against the production worker image and an independent HTTP media origin."""
import contextlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin
from urllib.request import Request, urlopen

import compatibility
import inspection
import metrics
import progressive
import reliability

ENGINE = os.environ.get("CONTAINER_ENGINE", "docker")
IMAGE = sys.argv[1] if len(sys.argv) > 1 else "suyori-worker:test"
SCRATCH = "/tmp/suyori-worker-ffmpeg"


def run(*args, check=True):
    return subprocess.run(args, check=check, stdout=subprocess.PIPE, text=True).stdout.strip()


def engine(*args, check=True):
    return run(ENGINE, *args, check=check)


def fixture_fonts():
    ttf = Path(run("fc-match", "-f", "%{file}", "DejaVu Sans"))
    otf = next(p for p in sorted(Path(f) for f in run("fc-list", "-f", "%{file}\n").splitlines())
               if p.suffix == ".otf" and p.stat().st_size <= 2**20 and p.read_bytes()[:4] == b"OTTO")
    return ttf, otf


def media(path):
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=10:size=320x180:rate=24",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=10",
        "-threads", "2", "-c:v", "libx264", "-pix_fmt", "yuv420p",
        "-g", "24", "-c:a", "aac", str(path / "sample.mkv"))
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "sample.mkv"),
        "-c:v", "copy", "-c:a", "flac", str(path / "audio.mkv"))
    ttf, otf = fixture_fonts()
    fixtures = Path(__file__).parent / "fixtures"
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "sample.mkv"),
        "-i", str(fixtures / "styled.ass"), "-i", str(fixtures / "caption.vtt"),
        "-f", "ffmetadata", "-i", str(fixtures / "chapters.ffmetadata"),
        "-map", "0:v:0", "-map", "0:a:0", "-map", "1:s:0", "-map", "2:s:0",
        "-map_chapters", "3", "-c", "copy", "-metadata:s:s:0", "language=eng",
        "-metadata:s:s:0", "title=Styled subtitle", "-disposition:s:0", "forced",
        "-attach", str(ttf), "-metadata:s:t:0", "mimetype=application/x-truetype-font",
        "-metadata:s:t:0", "filename=../../forbidden.ttf",
        "-attach", str(otf), "-metadata:s:t:1", "mimetype=application/vnd.ms-opentype",
        "-metadata:s:t:1", "filename=display.otf", str(path / "styled.mkv"))
    (path / "invalid.mkv").write_bytes(b"invalid media")
    inspection.fixture(path, run)
    compatibility.fixture(path, run)
    progressive.fixture(path, run, fixture_fonts)
    throttled_locations = progressive.nginx_locations(path, fixture_fonts)
    (path / "nginx.conf").write_text("""
log_format ranges '$status $http_range $body_bytes_sent';
server {
    listen 8080;
    root /media;
    access_log off;
    location = /redirect { return 302 /sample.mkv; }
    location = /probe.mkv {
        if ($http_x_fixture != worker) { return 403; }
        if ($http_range !~ "^bytes=[0-9]+-[0-9]+$") { return 400; }
        access_log /tmp/probe-ranges ranges;
        alias /media/multi.mkv;
    }
    location = /ignored { max_ranges 0; alias /media/multi.mkv; }
    location = /bad-range { add_header Content-Range 'bytes 5-5/50'; return 206 x; }
    location = /changed-length {
        if ($http_range = bytes=0-524287) { add_header Content-Range 'bytes 0-0/100'; return 206 x; }
        alias /media/clip-tail-2;
    }
    location = /slow { limit_rate 2048; alias /media/multi.mkv; }
    location = /large { alias /media/large.mkv; access_log /tmp/large-ranges ranges; }
    location = /tail.mp4 { access_log /tmp/tail-ranges ranges; }
    location /clip- {
        if ($http_x_fixture != worker) { return 403; }
        access_log /tmp/clip-ranges ranges;
    }
    location = /short.mkv { access_log /tmp/short-ranges ranges; }
""" + throttled_locations + """
    location / { if ($http_x_fixture != worker) { return 403; } }
}
""")
    path.chmod(0o755)
    for file in path.iterdir():
        file.chmod(0o644)


def decode(file):
    """Seek and require three different decoded frames, never just a nonzero file length."""
    frames = run("ffmpeg", "-nostdin", "-hide_banner", "-v", "error",
                 "-ss", "2.5", "-i", str(file), "-map", "0:v:0", "-frames:v", "3",
                 "-threads", "1", "-f", "framemd5", "-")
    hashes = {line.split(",")[-1] for line in frames.splitlines() if not line.startswith("#")}
    assert len(hashes) == 3, "seek produced no advancing decoded frames"


def fetch(url, *, headers=None, method="GET", status=200):
    request = Request(url, headers=headers or {}, method=method)
    try:
        response = urlopen(request, timeout=20)
    except HTTPError as error:
        response = error
    with response:
        assert response.status == status, (response.status, status)
        return response.headers, response.read()


class Stack:
    def __init__(self):
        self.network = "worker-test-" + uuid.uuid4().hex[:12]
        self.origin, self.worker = self.network + "-source", self.network + "-worker"
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.base = f"http://127.0.0.1:{self.port}"

    @contextlib.contextmanager
    def containers(self, path, *, output_budget=8 << 30, session_ttl=15, extra_env=None):
        engine("network", "create", self.network)
        try:
            engine("run", "-d", "--name", self.origin,
                   "--network", self.network, "--network-alias", "media-relay",
                   "-v", f"{path}:/media:ro",
                   "-v", f"{path}/nginx.conf:/etc/nginx/conf.d/default.conf:ro",
                   "docker.io/nginxinc/nginx-unprivileged:1.27-alpine")
            engine("run", "-d", "--name", self.worker, "--network", self.network,
                   "-p", f"127.0.0.1:{self.port}:8081",
                   "--read-only", "--tmpfs", "/tmp:rw,nodev,nosuid,mode=1777,size=256m",
                   "-e", f"SUYORI_WORKER_PUBLIC_BASE_URL={self.base}",
                   "-e", "SUYORI_MEDIA_RELAY_ORIGIN=http://media-relay:8080",
                   "-e", "SUYORI_WORKER_MAX_SESSIONS=1",
                   "-e", f"SUYORI_WORKER_MAX_OUTPUT_BYTES={output_budget}",
                   "-e", f"SUYORI_WORKER_SESSION_TTL_SECS={session_ttl}",
                   *(extra_env or []), IMAGE)
            self.ready()
            yield
        finally:
            engine("rm", "-f", self.worker, self.origin, check=False)
            engine("network", "rm", self.network, check=False)

    def ready(self):
        for _ in range(40):
            try:
                _, body = fetch(self.base + "/healthz")
                if json.loads(body)["state"] == "healthy":
                    return
            except (ConnectionError, URLError, AssertionError):
                pass
            time.sleep(0.25)
        raise RuntimeError("worker did not become healthy")

    def rpc(self, name, request, code=None):
        url = self.base + "/suyori.plugin.v1.PlaybackTransformPluginService/" + name
        headers = {"Content-Type": "application/json", "Connect-Protocol-Version": "1"}
        try:
            with urlopen(Request(url, json.dumps(request).encode(), headers=headers), timeout=30) as r:
                assert code is None, "unexpected success"
                return json.load(r)
        except HTTPError as e:
            error = json.loads(e.read())
            assert error["code"] == code, (name, error["code"], error["message"])
            return error

    def start(self, filename="sample.mkv", *, container="mp4", height=1080, code=None,
              formats=("ass", "webvtt"), offset=0, stream_url=None):
        req = {
            "startPositionSeconds": offset,
            "sourceStream": {"streamUrl": stream_url or ("http://media-relay:8080/" + filename),
                             "requiredHeaders": {"X-Fixture": "worker"},
                             "videoCodec": "h264", "audioCodec": "aac", "container": "mkv"},
            "client": {"directContainers": [container], "videoCodecs": ["h264"],
                       "audioCodecs": ["aac"], "subtitleFormats": formats,
                       "supportsEmbeddedFonts": True, "supportsChapters": True,
                       "maxHeight": height, "maxAudioChannels": 2},
            "limits": {"allowLosslessRemux": True, "allowAudioTranscode": True,
                       "allowVideoTranscode": True, "preserveHdrMetadata": True,
                       "preserveAssSubtitles": True},
        }
        data = self.rpc("StartTransformSession", req, code)
        if code is None:
            output = data["outputStream"]
            assert output["sessionId"] == data["transformSessionId"]
            assert output["streamUrl"] == data["playlistOrStreamUrl"]
            assert output["container"] == container and output["height"] <= height
            assert output["videoCodec"] == "h264" and output["audioCodec"] == "aac"
            assert not output.get("requiredHeaders") and not data.get("headers")
        return data

    def empty(self):
        assert not self.rpc("GetTransformCapabilities", {})["capabilities"].get("activeSessions", 0)
        assert not engine("exec", self.worker, "find", SCRATCH, "-mindepth", "1")

    def stop(self, result):
        for _ in range(2):
            self.rpc("StopTransformSession", {"transformSessionId": result["transformSessionId"]})
        fetch(result["playlistOrStreamUrl"], status=404)
        self.empty()


def files(stack, dest):
    for source, expected in [("sample.mkv", "LOSSLESS_REMUX"), ("audio.mkv", "AUDIO_TRANSCODE")]:
        result = stack.start(source)
        assert result["activeMode"] == "DELIVERY_MODE_" + expected
        url = result["playlistOrStreamUrl"]
        fetch(url.rsplit("/", 2)[0] + "/invalid/stream.mp4", status=404)
        fetch(url.rsplit("/", 1)[0] + "/source.mkv", status=404)
        headers, body = fetch(url)
        assert headers["Content-Type"] == "video/mp4"
        compatibility.check_mp4_header(fetch, url)
        assert fetch(url, method="HEAD")[0]["Content-Length"] == str(len(body))
        # Once FFmpeg finishes, its compute permit is released while the session stays servable.
        for _ in range(20):
            if not stack.rpc("GetTransformCapabilities", {})["capabilities"].get("activeSessions", 0):
                break
            time.sleep(0.05)
        second = stack.start(source)
        stack.rpc("StopTransformSession", {"transformSessionId": second["transformSessionId"]})
        headers, cut = fetch(url, headers={"Range": "bytes=50-149"}, status=206)
        assert headers["Content-Range"] == f"bytes 50-149/{len(body)}"
        assert cut == body[50:150]
        fetch(url, headers={"Range": f"bytes={len(body)+1}-"}, status=416)
        out = dest / "out.mp4"
        out.write_bytes(body)
        decode(out)
        stack.stop(result)
        print(f"PASS {expected}, progressive fMP4, ranges, seek, decode, permit release and cleanup")


def relay_guard(stack):
    """Verify arbitrary non-relay upstream URLs and SSRF targets are rejected."""
    for bad_url in (
        "http://external.example.invalid:8080/sample.mkv",
        "http://127.0.0.1:8081/healthz",
        "http://169.254.169.254/latest/meta-data/",
        "https://media-relay:8080/sample.mkv",
        "http://media-relay:8081/sample.mkv",
        "http://media-relay.evil.test:8080/sample.mkv",
        "file:///etc/passwd",
    ):
        stack.start(stream_url=bad_url, code="invalid_argument")
        stack.empty()
    print("PASS strict media-relay origin enforcement and SSRF rejection")


def fail_closed_startup():
    """Verify worker fails closed without SUYORI_MEDIA_RELAY_ORIGIN or with legacy allowlists."""
    for extra in (
        [],
        ["-e", "SUYORI_WORKER_ALLOWED_ORIGINS=http://media-relay:8080"],
        ["-e", "SUYORI_MEDIA_RELAY_ORIGIN=http://a:8080,http://b:8080"],
    ):
        proc = subprocess.run(
            [ENGINE, "run", "--rm", *extra, IMAGE],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=15,
        )
        assert proc.returncode != 0, f"expected fail-closed startup for {extra}"
    print("PASS fail-closed startup without valid single SUYORI_MEDIA_RELAY_ORIGIN")


def hls(stack, dest):
    result = stack.start(container="hls", height=90)
    assert result["activeMode"] == "DELIVERY_MODE_VIDEO_TRANSCODE"
    assert not result["outputStream"].get("supportsByteRange", False)
    url = result["playlistOrStreamUrl"]
    headers, playlist = fetch(url)
    assert headers["Content-Type"] == "application/vnd.apple.mpegurl"
    assert b"#EXT-X-VERSION:7" in playlist
    assert b"#EXT-X-PLAYLIST-TYPE:VOD" in playlist
    assert b'#EXT-X-MAP:URI="init.mp4"' in playlist
    assert b"#EXT-X-ENDLIST" in playlist
    hls_dir = dest / "vod-hls"
    hls_dir.mkdir(exist_ok=True)
    init_headers, init_bytes = fetch(urljoin(url, "init.mp4"))
    assert init_headers["Content-Type"] == "video/mp4"
    (hls_dir / "init.mp4").write_bytes(init_bytes)
    names = [line for line in playlist.decode().splitlines() if not line.startswith("#")]
    assert len(names) >= 2
    for name in names:
        assert name.startswith("seg_") and name.endswith(".m4s") and "/" not in name
        headers, segment = fetch(urljoin(url, name))
        assert headers["Content-Type"] == "video/iso.segment"
        (hls_dir / name).write_bytes(segment)
    index = hls_dir / "index.m3u8"
    index.write_bytes(playlist)
    decode(index)
    preview = result["trickplay"]["spriteUrls"][0]
    assert fetch(preview)[1].startswith(b"\xff\xd8")
    stack.stop(result)
    fetch(preview, status=404)
    print("PASS dynamic VOD HLS, H.264 scaling, AAC, fMP4 segment serving, seek, decode and cleanup")


def assets(stack, dest):
    caps = stack.rpc("GetTransformCapabilities", {})["capabilities"]
    assert all(caps["preserves" + k] for k in ("AssSubtitles", "EmbeddedFonts", "Chapters", "HdrMetadata"))
    stack.start("styled.mkv", formats=["webvtt"], code="failed_precondition")
    stack.empty()
    result = stack.start("styled.mkv")
    assert result["activeMode"] == "DELIVERY_MODE_LOSSLESS_REMUX"
    chapters = result["chapters"]
    assert [(c["title"], c.get("startSeconds", 0), c["endSeconds"]) for c in chapters] == [
        ("Opening", 0, 3.5), ("Episode", 3.5, 10)]
    tracks = {t["format"]: t for t in result["embeddedSubtitles"]}
    assert set(tracks) == {"ass", "vtt"}
    styled = tracks["ass"]
    assert styled["label"] == "Styled subtitle" and styled["language"] == "eng" and styled["forced"]
    assert not tracks["vtt"].get("fontUrls")
    origin = {"Origin": "https://player.example.test"}
    headers, body = fetch(styled["url"], headers=origin)
    assert headers["Access-Control-Allow-Origin"] == "*"
    assert headers["Content-Type"].startswith("text/x-ssa")
    assert b"Style: Default,DejaVu Sans" in body and b"Styled sample" in body
    (dest / "styled.ass").write_bytes(body)
    (dest / "styled.mp4").write_bytes(fetch(result["playlistOrStreamUrl"])[1])
    (dest / "fonts").mkdir()
    headers, body = fetch(tracks["vtt"]["url"])
    assert headers["Content-Type"].startswith("text/vtt") and b"Sample caption" in body
    assert len(styled["fontUrls"]) == 2
    for url, font in zip(styled["fontUrls"], fixture_fonts()):
        headers, body = fetch(url, headers=origin)
        assert headers["Access-Control-Allow-Origin"] == "*"
        assert headers["Content-Type"] == "font/" + font.suffix[1:]
        assert body == font.read_bytes()
        (dest / "fonts" / font.name).write_bytes(body)
        assert "forbidden" not in url
    assert not engine("exec", stack.worker, "find", "/tmp", "-name", "forbidden.ttf")

    def frame(vf):
        return subprocess.check_output([
            "ffmpeg", "-v", "error", "-filter_threads", "1", "-i", "styled.mp4",
            "-ss", "2", "-vf", vf, "-map", "0:v:0", "-frames:v", "1",
            "-threads", "1", "-f", "rawvideo", "-pix_fmt", "gray", "-",
        ], cwd=dest)

    plain, rendered = frame("null"), frame("ass=styled.ass:fontsdir=fonts")
    assert len(plain) == len(rendered) == 320 * 180
    assert sum(abs(a - b) > 10 for a, b in zip(plain, rendered)) > 100

    sheet = result["trickplay"]
    assert not engine("exec", stack.worker, "find", SCRATCH, "-name", "preview.jpg")
    urls = [sheet["vttUrl"], sheet["spriteUrls"][0]]
    with ThreadPoolExecutor(max_workers=2) as pool:
        (index_headers, cues), (headers, jpeg) = pool.map(fetch, urls)
    assert index_headers["Content-Type"].startswith("text/vtt") and cues.startswith(b"WEBVTT")
    assert b"00:00:05.000 --> " in cues and b"preview.jpg#xywh=160,0,160,90" in cues
    assert headers["Content-Type"] == "image/jpeg" and jpeg[:2] == b"\xff\xd8"
    sprite = dest / "preview.jpg"
    sprite.write_bytes(jpeg)
    dims = run("ffprobe", "-v", "error", "-show_entries", "stream=width,height",
               "-of", "csv=p=0", str(sprite))
    assert dims == f'{sheet["columns"] * sheet["tileWidth"]},{sheet["rows"] * sheet["tileHeight"]}'
    pixels = subprocess.check_output(["ffmpeg", "-v", "error", "-i", str(sprite), "-filter_threads",
                                      "1", "-f", "rawvideo", "-pix_fmt", "gray", "-"])
    width = sheet["columns"] * 160
    first = b"".join(pixels[i:i+160] for i in range(0, width * 90, width))
    second = b"".join(pixels[i+160:i+320] for i in range(0, width * 90, width))
    assert first != second and min(max(first), max(second)) > 100
    stack.stop(result)
    for url in urls + styled["fontUrls"] + [t["url"] for t in tracks.values()]:
        fetch(url, status=404)

    offset = stack.start("styled.mkv", formats=["ass"], offset=2)
    assert [s["format"] for s in offset["embeddedSubtitles"]] == ["ass"]
    assert offset["chapters"][0]["endSeconds"] == 1.5
    stack.stop(offset)
    hls = stack.start("styled.mkv", container="hls", height=90)
    assert b"Styled sample" in fetch(hls["embeddedSubtitles"][0]["url"])[1]
    assert fetch(hls["trickplay"]["spriteUrls"][0])[1].startswith(b"\xff\xd8")
    stack.stop(hls)
    print("PASS libass subtitle pixels, WebVTT, exact TTF and OTF, CORS, chapters, JPEG tiles, WebVTT cues and cleanup")


def main():
    fail_closed_startup()
    stack = Stack()
    with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as out:
        media(Path(tmp))
        with stack.containers(Path(tmp)):
            metrics.check(stack, fetch)
            inspection.check(stack, Path(tmp), Path(out), engine, fetch, SCRATCH)
            reliability.check_probe_reuse_and_logs(stack, fetch)
            os.environ["WORKER_FIXTURE_ENDPOINT"] = stack.base
            run("cargo", "run", "--locked", "--example", "conformance")
            stack.empty()
            print("PASS SDK media conformance over TCP")
            relay_guard(stack)
            for file in ["redirect", "invalid.mkv", "missing.mkv"]:
                stack.start(file, code="unavailable")
                stack.empty()
            files(stack, Path(out))
            hls(stack, Path(out))
            assets(stack, Path(out))
            progressive.check(stack, Path(out), engine, fetch, fixture_fonts)
            compatibility.check(stack, Path(tmp), Path(out), fetch, decode, fixture_fonts)
            result = stack.start("styled.mkv")
            fetch(result["trickplay"]["spriteUrls"][0])
            time.sleep(16.3)
            fetch(result["embeddedSubtitles"][0]["url"], status=404)
            fetch(result["trickplay"]["spriteUrls"][0], status=404)
            fetch(result["playlistOrStreamUrl"], status=404)
            stack.empty()
            old = stack.start()
            engine("restart", stack.worker)
            stack.ready()
            metrics.reset(stack, fetch)
            print("PASS worker restart cleared all counters and released both pools")
            fetch(old["playlistOrStreamUrl"], status=404)
            stack.empty()
            stack.stop(stack.start())
            print("PASS bad input, rejected redirect, expiry, restart and recovery")
        with stack.containers(Path(tmp), session_ttl=45):
            progressive.check_retryable_503_and_recovery(stack, Path(out), engine, fetch)
        with stack.containers(Path(tmp), output_budget=1024):
            logs = engine("logs", stack.worker)
            assert "SUYORI_WORKER_MAX_OUTPUT_BYTES is below recommended" in logs, logs
            stack.start(code="resource_exhausted")
            stack.empty()
            print("PASS MP4 output budget warning, enforcement and temporary directory cleanup")
            inspection.scratch_failure(stack)
            metrics.output_limit(stack, fetch)
        with stack.containers(Path(tmp), extra_env=["-e", "SUYORI_WORKER_MAX_FONTS=1"]):
            reliability.check_font_budget_and_sanitized_logs(stack, engine, fetch)
        with stack.containers(Path(tmp), session_ttl=60,
                              extra_env=["-e", "SUYORI_WORKER_IDLE_TIMEOUT_SECS=2"]):
            idle = stack.start("styled.mkv", container="hls")
            fetch(idle["playlistOrStreamUrl"])
            time.sleep(3.2)
            fetch(idle["playlistOrStreamUrl"], status=404)
            stack.empty()
            procs = engine("exec", stack.worker, "sh", "-c",
                           'for p in /proc/[0-9]*/comm; do cat "$p" 2>/dev/null || true; done')
            assert "ffmpeg" not in procs.splitlines(), f"lingering ffmpeg after idle reap: {procs}"
            print("PASS idle timeout reaping removes session, scratch dir, and ffmpeg children")


if __name__ == "__main__":
    main()
