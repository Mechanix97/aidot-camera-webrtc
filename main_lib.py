#!/usr/bin/env python3
"""aidot-webrtc on python-aidot-cameras.

The library holds each camera's session and publishes it into mediamtx as is
(no re-encode). mediamtx records it (record: yes, see mediamtx/mediamtx.yml)
and serves the recordings through its playback server, so this process no
longer records, indexes or consolidates anything: it keeps the camera links
up, keeps now.png fresh from the RTSP feed, and reports health.

AIDOT_LINK=0 runs the snapshot side only, against streams something else
already publishes -- how this is tested without touching a camera.

Configured through environment variables -- see .env.test.example.
"""
import asyncio
import logging
import os
import signal
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from camrec import health  # noqa: E402
from camrec.dvr import prune_old, prune_orphans  # noqa: E402
from camrec.snapshot import RtspSnapshotter  # noqa: E402

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("aidot")



def env(k, default=None, required=False):
    v = os.getenv(k, default)
    if required and not v:
        sys.exit(f"missing environment variable {k}")
    return v


def env_num(k, default, cast=int, minimum=None):
    """A numeric setting, or exit naming the variable -- a typo in .env should
    say which line, not end in a bare ValueError traceback."""
    raw = env(k, str(default))
    try:
        v = cast(raw)
    except ValueError:
        sys.exit(f"{k}={raw!r} is not a valid {cast.__name__}")
    if minimum is not None and v < minimum:
        sys.exit(f"{k}={v} is below the minimum of {minimum}")
    return v


def parse_cameras(spec=None):
    """CAMERAS='frente=<deviceId>:/snap/cam0,patio=<deviceId>:/snap/cam1'
    (same format as main.py; the path is where now.png goes, optional)."""
    out, seen = [], set()
    spec = env("CAMERAS", "") if spec is None else spec
    for part in filter(None, (p.strip() for p in spec.split(","))):
        name, sep, rest = part.partition("=")
        did, _, path = rest.partition(":")
        name, did = name.strip(), did.strip()
        if not sep or not name or not did:
            sys.exit(f"CAMERAS entry {part!r} is not name=<deviceId>[:<path>]")
        if not name.replace("-", "").replace("_", "").isalnum():
            sys.exit(f"CAMERAS name {name!r}: letters, digits, - and _ only "
                     "(it becomes a directory and a stream path)")
        if name in seen:
            sys.exit(f"CAMERAS lists {name!r} twice")
        seen.add(name)
        out.append({"name": name, "device_id": did, "path": path.strip() or None})
    return out


async def status_loop(link, workers, period=60):
    """One line a minute: what each camera's stream is doing, whether its
    snapshot ffmpeg is running, and this process's open fds -- the leak the old
    pipeline had would show here first. Also refreshes the health file the
    Docker healthcheck reads (camrec/health.py), starting right away."""
    while True:
        try:
            _log_status(link, workers)
        except Exception as ex:
            log.warning("status: %s", ex)
        await asyncio.sleep(period)


def _log_status(link, workers):
    if link:
        link.persist()
    states = link.states() if link else {}
    snap = {w.name: (f"down {w.down_for():.0f}s" if w.down_for() else "up")
            + f"/{w.runs}" for w in workers}
    try:
        fds = len(os.listdir("/proc/self/fd"))
    except OSError:
        fds = -1
    log.info("status: streams=%s snapshots(state/runs)=%s fds=%d", states, snap, fds)
    health.write(states, {w.name: round(w.down_for()) for w in workers})


async def legacy_retention_loop(dirs, period=3600):
    """Expire recordings left in the old format (main.py's segments and daily
    files) on the same schedule as before, now that nothing writes there any
    more: video past its retention window, then the sidecars left without
    video. Vigilante keeps showing those days until this has removed them.
    `dirs` is [(path, retention_days)]."""
    loop = asyncio.get_running_loop()
    while True:
        for path, days in dirs:
            try:
                n = await loop.run_in_executor(None, prune_old, path, days)
                n += await loop.run_in_executor(None, prune_orphans, path, days)
                if n:
                    log.info("legacy retention: removed %d files older than %dd in %s",
                             n, days, path)
            except Exception as ex:
                log.warning("legacy retention in %s failed: %s", path, ex)
        await asyncio.sleep(period)


async def main():
    cams = parse_cameras()
    if not cams:
        sys.exit("CAMERAS is empty")
    rtsp_base = env("RTSP_BASE", "rtsp://127.0.0.1:8554").rstrip("/")
    suffix = env("RTSP_PATH_SUFFIX", "")
    use_link = env("AIDOT_LINK", "1") == "1"
    snap_interval = env_num("SNAPSHOT_INTERVAL", 5, float, minimum=0)
    # the old format's directories, if mounted: nothing is recorded there now,
    # but what is there still has to expire (see legacy_retention_loop)
    legacy = [(d, env_num(k, default, minimum=1)) for d, k, default in (
        (env("RECORD_DIR"), "RETENTION_DAYS", 3),
        (env("DAILY_DIR"), "DAILY_RETENTION_DAYS", 15)) if d]

    tasks, workers, link, http = [], [], None, None
    if use_link:
        import aiohttp

        from camrec.link import CameraLink

        http = aiohttp.ClientSession()
        link = CameraLink(http, env("AIDOT_USERNAME", required=True),
                          env("AIDOT_PASSWORD", required=True),
                          env("AIDOT_COUNTRY", "US"), env("AIDOT_TOKEN_FILE"))
        await link.login()
        await link.start(cams, rtsp_base, suffix)
    else:
        log.info("AIDOT_LINK=0: snapshots of what is already published, no camera link")

    for cam in cams:
        url = f"{rtsp_base}/{cam['name']}{suffix}"
        if cam["path"] and snap_interval > 0:
            s = RtspSnapshotter(cam["name"], url, cam["path"],
                                interval=snap_interval)
            workers.append(s)
            tasks.append(asyncio.ensure_future(s.run()))

    if legacy:
        tasks.append(asyncio.ensure_future(legacy_retention_loop(legacy)))
    tasks.append(asyncio.ensure_future(status_loop(link, workers)))

    # docker stop sends SIGTERM (Ctrl-C, SIGINT): end the tasks so each ffmpeg
    # is stopped cleanly and the camera sessions released. The ffmpegs stop in
    # parallel, each within 10 s.
    for sig in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(
            sig, lambda: [t.cancel() for t in tasks])
    started = time.time()
    try:
        await asyncio.gather(*tasks)
    except asyncio.CancelledError:
        pass
    finally:
        log.info("shutting down after %.0fs", time.time() - started)
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        # the cloud may not answer; don't let it hold the shutdown past the
        # container's grace period (docker-compose.test.yml: 30 s)
        if link:
            try:
                await asyncio.wait_for(link.close(), 10)
            except (asyncio.TimeoutError, Exception) as ex:
                log.warning("camera link did not close cleanly: %r", ex)
        if http:
            await http.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
