#!/usr/bin/env python3
"""Call LocModel local API to generate a video.
Usage: venv/bin/python gen_video.py "a cat running on grass"
LocModel must be running with a video model loaded (e.g. Wan2.2).
"""

import json
import sys
import time
import urllib.error
import urllib.request

BASE = "http://localhost:8686"
prompt = sys.argv[1] if len(sys.argv) > 1 else "a cat running on grass, sunny day"

payload = {
    "prompt": prompt,
    "width": 832,
    "height": 480,
    "fps": 16,
    "steps": 4,
    "seed": -1,
    "wait_seconds": 0,
}


def post(path, data):
    req = urllib.request.Request(
        BASE + path,
        data=json.dumps(data).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return resp.status, resp.read().decode(errors="replace")


def get(path):
    with urllib.request.urlopen(BASE + path, timeout=30) as resp:
        return resp.status, resp.read().decode(errors="replace")


print(f"prompt: {prompt}")
print(f"POST {BASE}/sdcpp/v1/vid_gen")
try:
    status, body = post("/sdcpp/v1/vid_gen", payload)
except urllib.error.URLError as e:
    print(f"FAIL: cannot connect to LocModel at {BASE} ({e})")
    print("Open LocModel, load a video model (e.g. Wan2.2), then run again.")
    sys.exit(1)

print(f"status={status}")
print(body[:2000])

try:
    data = json.loads(body)
except Exception:
    data = {}

job_id = data.get("job_id") or data.get("id") or data.get("jobId")
if not job_id:
    print("No job_id in response. Paste the output above back to Muse.")
    sys.exit(0)

print(f"job_id={job_id}, polling every 30s (CPU rendering can take a long time)...")
for i in range(240):  # up to 2 hours
    time.sleep(30)
    for path in (
        f"/sdcpp/v1/jobs/{job_id}",
        f"/sdcpp/v1/job_status?job_id={job_id}",
        f"/v1/jobs/{job_id}",
    ):
        try:
            status, body = get(path)
            print(f"[{i + 1}] {path} status={status} {body[:500]}")
            break
        except Exception:
            continue
    else:
        print(f"[{i + 1}] job status endpoint not found yet")
    if any(k in body.lower() for k in ("completed", "done", "success", ".mp4")):
        print("DONE. Paste the output above back to Muse.")
        break
