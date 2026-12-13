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

from camrec.dvr import concat_day, pending_days, prune_old, prune_orphans  # noqa: E402,E501
from camrec import health  # noqa: E402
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
    pipeline had would show here first. Also refreshes the health file the
    Docker healthcheck reads (camrec/health.py), starting right away."""
    while True:
        try:
            _log_status(link, recorders)
        except Exception as ex:
            log.warning("status: %s", ex)
        await asyncio.sleep(period)


def _log_status(link, recorders):
    if link:
        link.persist()
    states = link.states() if link else {}
    rec = {r.name: (f"down {r.down_for():.0f}s" if r.down_for() else "up")
           + f"/{r.runs}" for r in recorders}
    try:
        fds = len(os.listdir("/proc/self/fd"))
    except OSError:
        fds = -1
    log.info("status: streams=%s recorders(state/runs)=%s fds=%d", states, rec, fds)
    health.write(states, {r.name: round(r.down_for()) for r in recorders})


async def retention_loop(record_dir, retention_days):
    loop = asyncio.get_running_loop()
    while True:
        try:
            n = await loop.run_in_executor(None, prune_old, record_dir, retention_days)
            n += await loop.run_in_executor(None, prune_orphans, record_dir,
                                            retention_days)
            if n:
                log.info("retention: removed %d files older than %dd in %s",
                         n, retention_days, record_dir)
        except Exception as ex:
            log.warning("retention pass failed: %s", ex)
        await asyncio.sleep(3600)


CONSOLIDATE_AT = (0, 15)


async def daily_loop(seg_dir, daily_dir, retention_days):
    """Just after midnight, stitch each finished day's segments into one file
    per camera. In an executor: it runs ffmpeg for minutes, and on the event
    loop that froze every camera (the old main.py did exactly that).

    At 00:15, not 00:10: copied segments only cut on a camera keyframe, so a
    segment opened at 23:59:59 can still be open a few seconds past 00:10 --
    and consolidation deletes what it stitched.

    Every pass -- including one right at startup -- takes *every* finished day
    that still has segments, not just yesterday: a night the process was
    down, or a stitch that failed, is picked up the next time instead of the
    segments sitting there until retention deletes them unstitched."""
    loop = asyncio.get_running_loop()
    first = True
    while True:
        now = datetime.now(TZ)
        at = now.replace(hour=CONSOLIDATE_AT[0], minute=CONSOLIDATE_AT[1],
                         second=0, microsecond=0)
        if not first:
            if at <= now:
                at += timedelta(days=1)
            await asyncio.sleep((at - now).total_seconds())
            now = datetime.now(TZ)
        # before today's cut-off yesterday may still have a segment open
        last_done = now.date() - timedelta(days=0 if (now.hour, now.minute)
                                           >= CONSOLIDATE_AT else 1)
        before = last_done.strftime("%Y%m%d")
        first = False
        try:
            days = await loop.run_in_executor(None, pending_days, seg_dir, before)
            for day in days:
                log.info("consolidating %s", day)
                await loop.run_in_executor(None, concat_day, seg_dir,
                                           daily_dir, day, False)
            n = await loop.run_in_executor(None, prune_old, daily_dir, retention_days)
            n += await loop.run_in_executor(None, prune_orphans, daily_dir,
                                            retention_days)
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
    snap_interval = env_num("SNAPSHOT_INTERVAL", 5, float, minimum=0)
    if daily_dir and not record_dir:
        sys.exit("DAILY_DIR needs RECORD_DIR: there is nothing to consolidate")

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
                                    segment_seconds=env_num("SEGMENT_SECONDS", 600, minimum=10))
            recorders.append(r)
            tasks.append(asyncio.ensure_future(r.run()))
        if cam["path"] and snap_interval > 0:
            s = RtspSnapshotter(cam["name"], url, cam["path"],
                                interval=snap_interval)
            tasks.append(asyncio.ensure_future(s.run()))

    if recorders:
        tasks.append(asyncio.ensure_future(index_loop(recorders)))
        tasks.append(asyncio.ensure_future(
            retention_loop(record_dir, env_num("RETENTION_DAYS", 3, minimum=1))))
        if daily_dir:
            tasks.append(asyncio.ensure_future(daily_loop(
                record_dir, daily_dir, env_num("DAILY_RETENTION_DAYS", 15, minimum=1))))
    tasks.append(asyncio.ensure_future(status_loop(link, recorders)))

    # docker stop sends SIGTERM (Ctrl-C, SIGINT): end the tasks so each ffmpeg
    # is stopped cleanly (the open segment finalized) and the camera sessions
    # released. The ffmpegs stop in parallel, each within 10 s.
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
