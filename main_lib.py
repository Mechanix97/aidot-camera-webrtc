#!/usr/bin/env python3
"""aidot-webrtc on python-aidot-cameras.

The library holds each camera's session and publishes it into mediamtx as is
(no re-encode); this process records and snapshots from mediamtx and does the
housekeeping it always did (retention, nightly consolidation).

AIDOT_LINK=0 runs the recorder side only, against streams something else
already publishes -- how this is tested without touching a camera.

Configured through environment variables -- see .env.test.example.
"""
import asyncio
import logging
import os
import signal
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from camrec.dvr import concat_day, prune_old  # noqa: E402
from camrec.rtsp_dvr import RtspSegmentRecorder, RtspSnapshotter  # noqa: E402

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("aidot")

TZ = timezone(timedelta(hours=-3))  # America/Argentina/Buenos_Aires


def env(k, default=None, required=False):
    v = os.getenv(k, default)
    if required and not v:
        sys.exit(f"missing environment variable {k}")
    return v


def parse_cameras():
    """CAMERAS='frente=<deviceId>:/snap/cam0,patio=<deviceId>:/snap/cam1'
    (same format as main.py; the path is where now.png goes, optional)."""
    out = []
    for part in filter(None, (p.strip() for p in env("CAMERAS", "").split(","))):
        name, rest = part.split("=", 1)
        did, _, path = rest.partition(":")
        out.append({"name": name, "device_id": did, "path": path or None})
    return out


async def index_loop(recorders, period=2):
    loop = asyncio.get_running_loop()
    while True:
        await asyncio.sleep(period)
        for r in recorders:
            # one failed write (disk full, a segment deleted mid-probe) must not
            # end the loop: gather() would take the whole process down with it
            try:
                await loop.run_in_executor(None, r.sync_index)
            except Exception as ex:
                log.warning("[%s] index update failed: %s", r.name, ex)


async def status_loop(link, recorders, period=60):
    """One line a minute: what each camera's stream is doing, whether its
    recorder is running, and this process's open fds -- the leak the old
    pipeline had would show here first."""
    while True:
        await asyncio.sleep(period)
        try:
            _log_status(link, recorders)
        except Exception as ex:
            log.warning("status: %s", ex)


def _log_status(link, recorders):
    states = link.states() if link else {}
    rec = {r.name: ("up" if r.is_open() else "down") + f"/{r.runs}" for r in recorders}
    try:
        fds = len(os.listdir("/proc/self/fd"))
    except OSError:
        fds = -1
    log.info("status: streams=%s recorders(up/runs)=%s fds=%d", states, rec, fds)


async def retention_loop(record_dir, retention_days):
    loop = asyncio.get_running_loop()
    while True:
        try:
            n = await loop.run_in_executor(None, prune_old, record_dir, retention_days)
            if n:
                log.info("retention: removed %d files older than %dd in %s",
                         n, retention_days, record_dir)
        except Exception as ex:
            log.warning("retention pass failed: %s", ex)
        await asyncio.sleep(3600)


async def daily_loop(seg_dir, daily_dir, retention_days):
    """Just after midnight, stitch yesterday's segments into one file per
    camera. In an executor: it runs ffmpeg for minutes, and on the event loop
    that froze every camera (the old main.py did exactly that).

    At 00:15, not 00:10: copied segments only cut on a camera keyframe, so a
    segment opened at 23:59:59 can still be open a few seconds past 00:10 --
    and consolidation deletes what it stitched."""
    loop = asyncio.get_running_loop()
    while True:
        now = datetime.now(TZ)
        nxt = now.replace(hour=0, minute=15, second=0, microsecond=0)
        if nxt <= now:
            nxt += timedelta(days=1)
        await asyncio.sleep((nxt - now).total_seconds())
        yesterday = (datetime.now(TZ) - timedelta(days=1)).strftime("%Y%m%d")
        try:
            await loop.run_in_executor(None, concat_day, seg_dir, daily_dir, yesterday)
            n = await loop.run_in_executor(None, prune_old, daily_dir, retention_days)
            if n:
                log.info("daily retention: removed %d files older than %dd", n,
                         retention_days)
        except Exception as ex:
            log.warning("daily consolidation failed: %s", ex)


async def main():
    cams = parse_cameras()
    if not cams:
        sys.exit("CAMERAS is empty")
    rtsp_base = env("RTSP_BASE", "rtsp://127.0.0.1:8554").rstrip("/")
    suffix = env("RTSP_PATH_SUFFIX", "")
    record_dir = env("RECORD_DIR")
    daily_dir = env("DAILY_DIR")
    use_link = env("AIDOT_LINK", "1") == "1"

    tasks, recorders, link, http = [], [], None, None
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
        log.info("AIDOT_LINK=0: recording what is already published, no camera link")

    for cam in cams:
        url = f"{rtsp_base}/{cam['name']}{suffix}"
        if record_dir:
            r = RtspSegmentRecorder(cam["name"], url, os.path.join(record_dir, cam["name"]),
                                    segment_seconds=int(env("SEGMENT_SECONDS", "600")))
            recorders.append(r)
            tasks.append(asyncio.ensure_future(r.run()))
        if cam["path"] and float(env("SNAPSHOT_INTERVAL", "5")) > 0:
            s = RtspSnapshotter(cam["name"], url, cam["path"],
                                interval=float(env("SNAPSHOT_INTERVAL", "5")))
            tasks.append(asyncio.ensure_future(s.run()))

    if recorders:
        tasks.append(asyncio.ensure_future(index_loop(recorders)))
        tasks.append(asyncio.ensure_future(
            retention_loop(record_dir, int(env("RETENTION_DAYS", "3")))))
        if daily_dir:
            tasks.append(asyncio.ensure_future(daily_loop(
                record_dir, daily_dir, int(env("DAILY_RETENTION_DAYS", "15")))))
    tasks.append(asyncio.ensure_future(status_loop(link, recorders)))

    # docker stop sends SIGTERM: end the tasks so each ffmpeg is stopped
    # cleanly (the open segment finalized) and the camera sessions released
    asyncio.get_running_loop().add_signal_handler(
        signal.SIGTERM, lambda: [t.cancel() for t in tasks])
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
        if link:
            await link.close()
        if http:
            await http.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
