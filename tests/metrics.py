"""Check the fixed Prometheus series while the real worker handles media."""
from concurrent.futures import ThreadPoolExecutor
import re
import shutil
import subprocess
import time
from urllib.parse import urljoin

import inspection


POOLS = ("playback", "preview", "probe")
OPERATIONS = ("probe", "preview", "start", "stop", "lazy_preview")
POOL_LABELS = {f'pool="{pool}"': pool for pool in POOLS}
CALL_LABELS = {f'operation="{op}",outcome="{outcome}"': (op, outcome)
               for op in OPERATIONS for outcome in ("success", "failure")}
FAMILIES = {
    "slots": ("gauge", POOL_LABELS),
    "slots_in_use": ("gauge", POOL_LABELS),
    "capacity_rejections_total": ("counter", POOL_LABELS),
    "probe_cache_total": ("counter", {'outcome="hit"': "hit", 'outcome="miss"': "miss"}),
    "fonts_dropped_total": ("counter", {'reason="budget"': "budget"}),
    "operations_total": ("counter", CALL_LABELS),
}
ORIGIN = {"Origin": "https://player.example.invalid"}


def scrape(stack, fetch, *, lint=False):
    headers, data = fetch(stack.base + "/metrics", headers=ORIGIN)
    assert headers["Content-Type"] == "text/plain; version=0.0.4; charset=utf-8"
    assert headers["Cache-Control"] == "no-store"
    assert "Access-Control-Allow-Origin" not in headers
    assert len(data) <= 4096 and data.endswith(b"\n") and b"\r" not in data
    lines = iter(data.decode("ascii").splitlines())
    values = {}
    for family, (kind, labels) in FAMILIES.items():
        metric = "suyori_worker_" + family
        assert re.fullmatch(rf"# HELP {metric} [A-Za-z -]+\.", next(lines))
        assert next(lines) == f"# TYPE {metric} {kind}"
        samples = {}
        for _ in labels:
            sample = re.fullmatch(rf"{metric}\{{([^}}]+)\}} (0|[1-9][0-9]*)", next(lines))
            assert sample and sample[1] in labels
            samples[labels[sample[1]]] = int(sample[2])
        assert len(samples) == len(labels)
        values[family] = samples
    assert next(lines, None) is None
    if lint and (tool := shutil.which("promtool")):
        subprocess.run([tool, "check", "metrics"], input=data, check=True, timeout=10)
        print("PASS promtool checked the worker scrape")
    return values


def reset(stack, fetch):
    snapshot = scrape(stack, fetch, lint=True)
    assert snapshot.pop("slots") == {"playback": 1, "preview": 1, "probe": 1}
    assert all(value == 0 for family in snapshot.values() for value in family.values())


def private_asset(url, fetch):
    headers, data = fetch(urljoin(url, "metrics"), headers=ORIGIN, status=404)
    assert b"suyori_worker_" not in data and "version=0.0.4" not in headers.get("Content-Type", "")
    assert b"suyori_worker_" not in fetch(url, headers=ORIGIN)[1]


def check(stack, fetch):
    reset(stack, fetch)
    fetch(stack.base + "/metrics", method="POST", status=405)
    assert stack.rpc("ProbeMedia", inspection.request())["container"] == "mkv"
    preview = stack.rpc("GenerateTrickplay", inspection.request())
    private_asset(preview["trickplay"]["vttUrl"], fetch)
    # Preview occupies only the isolated preview pool, never playback.
    assert scrape(stack, fetch)["slots_in_use"] == {"playback": 0, "preview": 1, "probe": 0}
    stack.rpc("GenerateTrickplay", inspection.request(), "resource_exhausted")

    # Start an actively running throttled transform alongside the preview.
    active = stack.start("throttled-prog-remux.mkv", container="mp4")
    stack.start(code="resource_exhausted")
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(stack.rpc, "ProbeMedia",
                              inspection.request("slow", expiresAt=inspection.expiry(3)),
                              "deadline_exceeded")
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            busy = scrape(stack, fetch)
            if busy["slots_in_use"]["probe"]:
                break
            time.sleep(0.05)
        assert busy["slots_in_use"] == {"playback": 1, "preview": 1, "probe": 1}
        stack.rpc("ProbeMedia", inspection.request(), "resource_exhausted")
        pending.result()
    stack.rpc("StopTransformSession", {"transformSessionId": active["transformSessionId"]})
    stack.rpc("StopTransformSession", {"transformSessionId": preview["transformSessionId"]})
    stack.rpc("StopTransformSession", {}, "invalid_argument")
    stack.start("invalid.mkv", code="unavailable")
    stack.empty()

    result = stack.start()
    private_asset(result["playlistOrStreamUrl"], fetch)
    sheet = result["trickplay"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(fetch, [sheet["vttUrl"], sheet["spriteUrls"][0]]))
    private_asset(sheet["vttUrl"], fetch)
    stack.stop(result)  # Two successful idempotent stop calls.
    done = scrape(stack, fetch, lint=True)
    assert done["slots_in_use"] == {"playback": 0, "preview": 0, "probe": 0}
    assert done["capacity_rejections_total"] == {"playback": 1, "preview": 1, "probe": 1}
    assert done["probe_cache_total"] == {"hit": 0, "miss": 3}
    assert done["fonts_dropped_total"] == {"budget": 0}
    assert done["operations_total"] == {
        ("probe", "success"): 1, ("probe", "failure"): 2,
        ("preview", "success"): 1, ("preview", "failure"): 1,
        ("start", "success"): 2, ("start", "failure"): 2,
        ("stop", "success"): 4, ("stop", "failure"): 1,
        ("lazy_preview", "success"): 1, ("lazy_preview", "failure"): 0,
    }
    assert scrape(stack, fetch) == done
    print("PASS fixed Prometheus series, isolated playback/preview/probe pools, rejections, outcomes and asset isolation")


def output_limit(stack, fetch):
    # A full output directory and a full admission pool both return resource_exhausted.
    # Only an admission failure should increment the capacity rejection counter.
    snapshot = scrape(stack, fetch)
    assert snapshot["operations_total"][("preview", "failure")] == 1
    assert snapshot["capacity_rejections_total"]["playback"] == 0
    assert snapshot["capacity_rejections_total"]["preview"] == 0
    assert snapshot["slots_in_use"]["playback"] == 0
    assert snapshot["slots_in_use"]["preview"] == 0
