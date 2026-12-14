"""Health file written by main_lib.py, and the check Docker runs against it.

main_lib's status loop rewrites HEALTH_FILE once a minute. `python -m
camrec.health` (the image's HEALTHCHECK) fails when that file is stale --
the event loop is stuck or the process is wedged -- or when any camera's
snapshot ffmpeg has been down longer than HEALTH_MAX_DOWN seconds: it reads
the camera's stream from mediamtx, so that is a camera mediamtx is not getting
(and not recording). Docker then shows the container as unhealthy; it does not
restart it on its own.
"""
import json
import os
import sys
import time

HEALTH_FILE = os.getenv("HEALTH_FILE", "/tmp/aidot-health.json")


def write(streams, down, path=HEALTH_FILE):
    """down: {camera: seconds its ffmpeg has been down, 0 when running}."""
    tmp = f"{path}.tmp"
    with open(tmp, "w") as fh:
        json.dump({"ts": time.time(), "streams": streams,
                   "down_s": down}, fh)
    os.replace(tmp, path)


def check(path=HEALTH_FILE, max_age=180, max_down=600, now=None):
    """(ok, reason)."""
    now = time.time() if now is None else now
    try:
        with open(path) as fh:
            h = json.load(fh)
    except (OSError, ValueError) as ex:
        return False, f"no health file: {ex}"
    age = now - h.get("ts", 0)
    if age > max_age:
        return False, f"health file {age:.0f}s old"
    down = {k: v for k, v in (h.get("down_s") or {}).items() if v > max_down}
    if down:
        return False, "snapshot down: " + ", ".join(f"{k} {v:.0f}s" for k, v in down.items())
    return True, "ok"


if __name__ == "__main__":
    ok, why = check(max_down=float(os.getenv("HEALTH_MAX_DOWN", "600")))
    print(why)
    sys.exit(0 if ok else 1)
