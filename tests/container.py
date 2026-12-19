"""Run against the production worker image and an independent HTTP media origin."""
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin
from urllib.request import Request, urlopen
import uuid

ENGINE = os.environ.get("CONTAINER_ENGINE", "docker")
IMAGE = sys.argv[1] if len(sys.argv) > 1 else "suyori-worker:test"
SCRATCH = "/tmp/suyori-worker-ffmpeg"


def run(*args, check=True):
    return subprocess.run(args, check=check, stdout=subprocess.PIPE, text=True).stdout.strip()


def engine(*args, check=True):
    return run(ENGINE, *args, check=check)


def media(path):
    run("ffmpeg", "-nostdin", "-v", "error", "-filter_threads", "1",
        "-f", "lavfi", "-i", "testsrc2=duration=10:size=320x180:rate=24",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=10",
        "-threads", "2", "-c:v", "libx264", "-pix_fmt", "yuv420p",
        "-g", "24", "-c:a", "aac", str(path / "sample.mkv"))
    run("ffmpeg", "-nostdin", "-v", "error", "-i", str(path / "sample.mkv"),
        "-c:v", "copy", "-c:a", "flac", str(path / "audio.mkv"))
    (path / "invalid.mkv").write_bytes(b"invalid media")
    (path / "nginx.conf").write_text("""
server {
    listen 8080;
    root /media;
    access_log off;
    location = /redirect { return 302 /sample.mkv; }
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
    def containers(self, path):
        engine("network", "create", self.network)
        try:
            engine("run", "-d", "--name", self.origin,
                   "--network", self.network, "--network-alias", "source",
                   "-v", f"{path}:/media:ro",
                   "-v", f"{path}/nginx.conf:/etc/nginx/conf.d/default.conf:ro",
                   "docker.io/nginxinc/nginx-unprivileged:1.27-alpine")
            engine("run", "-d", "--name", self.worker, "--network", self.network,
                   "-p", f"127.0.0.1:{self.port}:8081",
                   "--read-only", "--tmpfs", "/tmp:rw,nodev,nosuid,mode=1777,size=256m",
                   "-e", f"SUYORI_WORKER_PUBLIC_BASE_URL={self.base}",
                   "-e", "SUYORI_WORKER_ALLOWED_ORIGINS=http://source:8080",
                   "-e", "SUYORI_WORKER_MAX_SESSIONS=1",
                   "-e", "SUYORI_WORKER_SESSION_TTL_SECS=6", IMAGE)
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

    def start(self, filename="sample.mkv", *, container="mp4", height=1080, code=None):
        req = {
            "sourceStream": {"streamUrl": "http://source:8080/" + filename,
                             "requiredHeaders": {"X-Fixture": "worker"},
                             "videoCodec": "h264", "audioCodec": "aac", "container": "mkv"},
            "client": {"directContainers": [container], "videoCodecs": ["h264"],
                       "audioCodecs": ["aac"], "subtitleFormats": ["ass", "webvtt"],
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
        assert result["outputStream"]["supportsByteRange"]
        url = result["playlistOrStreamUrl"]
        stack.start(code="resource_exhausted")
        fetch(url.rsplit("/", 2)[0] + "/invalid/stream.mp4", status=404)
        fetch(url.rsplit("/", 1)[0] + "/source.mkv", status=404)
        headers, body = fetch(url)
        assert headers["Content-Type"] == "video/mp4" and b"moof" in body
        assert int(result["outputStream"]["sizeBytes"]) == len(body)
        assert fetch(url, method="HEAD")[0]["Content-Length"] == str(len(body))
        headers, cut = fetch(url, headers={"Range": "bytes=50-149"}, status=206)
        assert headers["Content-Range"] == f"bytes 50-149/{len(body)}"
        assert cut == body[50:150]
        fetch(url, headers={"Range": f"bytes={len(body)+1}-"}, status=416)
        out = dest / "out.mp4"
        out.write_bytes(body)
        decode(out)
        stack.stop(result)
        print(f"PASS {expected}, fMP4, ranges, seek, decode, capacity and cleanup")


def hls(stack, dest):
    result = stack.start(container="hls", height=90)
    assert result["activeMode"] == "DELIVERY_MODE_VIDEO_TRANSCODE"
    url = result["playlistOrStreamUrl"]
    for _ in range(40):
        headers, playlist = fetch(url)
        if b"#EXT-X-ENDLIST" in playlist:
            break
        time.sleep(0.05)
    assert headers["Content-Type"] == "application/vnd.apple.mpegurl"
    assert b"#EXT-X-ENDLIST" in playlist
    names = [line for line in playlist.decode().splitlines() if not line.startswith("#")]
    assert len(names) >= 2
    for name in names:
        assert name.startswith("seg_") and "/" not in name
        headers, segment = fetch(urljoin(url, name))
        assert headers["Content-Type"] == "video/mp2t"
        (dest / name).write_bytes(segment)
    index = dest / "index.m3u8"
    index.write_bytes(playlist)
    decode(index)
    stack.stop(result)
    print("PASS HLS, H.264 scaling, AAC, segment serving, seek, decode and cleanup")


def main():
    stack = Stack()
    with tempfile.TemporaryDirectory() as tmp, tempfile.TemporaryDirectory() as out:
        media(Path(tmp))
        with stack.containers(Path(tmp)):
            os.environ["WORKER_FIXTURE_ENDPOINT"] = stack.base
            run("cargo", "run", "--locked", "--example", "conformance")
            stack.empty()
            print("PASS SDK media conformance over TCP")
            for file in ["redirect", "invalid.mkv", "missing.mkv"]:
                stack.start(file, code="unavailable")
                stack.empty()
            files(stack, Path(out))
            hls(stack, Path(out))
            result = stack.start()
            time.sleep(7.3)
            fetch(result["playlistOrStreamUrl"], status=404)
            stack.empty()
            old = stack.start()
            engine("restart", stack.worker)
            stack.ready()
            fetch(old["playlistOrStreamUrl"], status=404)
            stack.empty()
            stack.stop(stack.start())
            print("PASS bad input, rejected redirect, expiry, restart and recovery")


if __name__ == "__main__":
    main()
