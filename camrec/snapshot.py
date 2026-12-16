"""Keep now.png fresh from a camera's RTSP feed in mediamtx, without decoding
the stream in this process: one ffmpeg per camera decodes a keyframe every
few seconds, under a supervisor that restarts it whenever it ends.
"""
import asyncio
import logging
import os
import time

log = logging.getLogger("aidot.snapshot")


class RtspSnapshotter:
    """Keep `<path>/now.png` fresh from the RTSP feed, one picture every
    `interval` seconds, decoding keyframes only so it costs next to nothing.
    Written atomically: Home Assistant never reads half a PNG.

    ffmpeg is restarted whenever it ends. The restart wait doubles from
    `min_wait` up to `max_wait` while runs keep ending quickly (no feed yet:
    the camera is reconnecting), and goes back to `min_wait` after a run that
    lasted `good_run` seconds.
    """

    def __init__(self, name, rtsp_url, path, interval=5,
                 min_wait=1.0, max_wait=15.0, good_run=30.0):
        self.name, self.rtsp_url, self.path, self.interval = name, rtsp_url, path, interval
        self.min_wait, self.max_wait, self.good_run = min_wait, max_wait, good_run
        self.proc = None
        self.runs = 0
        # when ffmpeg last stopped doing its job (None while it is): a run
        # only counts as "up" once it has lasted `good_run` seconds, so a
        # loop of instant failures reads as one long outage, not as many runs
        self.down_since = time.time()
        self._warned_at = 0.0
        os.makedirs(path, exist_ok=True)

    def _cmd(self):
        # RTSP over TCP (no loss inside the host); -timeout gives up on a feed
        # that has gone silent rather than hang on it -- mediamtx normally
        # closes the reader when the publisher leaves, this is the backstop.
        return ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
                "-skip_frame", "nokey", "-rtsp_transport", "tcp", "-timeout", "15000000",
                "-i", self.rtsp_url,
                "-map", "0:v:0", "-vf", f"fps=1/{self.interval}", "-fps_mode", "vfr",
                "-update", "1", "-atomic_writing", "1",
                os.path.join(self.path, "now.png")]

    async def run(self):
        wait = self.min_wait
        try:
            while True:
                started = time.time()
                try:
                    self.proc = await asyncio.create_subprocess_exec(
                        *self._cmd(), stdin=asyncio.subprocess.DEVNULL)
                except OSError as ex:
                    # e.g. EMFILE. Never let this end the loop: a task that
                    # died silently would leave the camera's picture frozen.
                    wait = min(wait * 2, self.max_wait)
                    log.error("[%s] could not start snapshot ffmpeg: %s; retrying in %.0fs",
                              self.name, ex, wait)
                    self._warn_if_down()
                    await asyncio.sleep(wait)
                    continue
                self.runs += 1
                rc = await self._wait_marking_up()
                lasted = time.time() - started
                self.proc = None
                if lasted >= self.good_run:
                    wait = self.min_wait
                    self.down_since = time.time()
                    log.info("[%s] snapshot ended after %.0fs (rc=%s), again in %.0fs",
                             self.name, lasted, rc, wait)
                else:
                    wait = min(wait * 2, self.max_wait)
                    log.debug("[%s] snapshot ended after %.0fs (rc=%s), again in %.0fs",
                              self.name, lasted, rc, wait)
                    self._warn_if_down()
                await asyncio.sleep(wait)
        finally:
            await self.stop()

    async def _wait_marking_up(self):
        """Wait for the running ffmpeg; mark it up once it has lasted
        `good_run` seconds, logging how long it had been down."""
        try:
            return await asyncio.wait_for(asyncio.shield(self.proc.wait()),
                                          self.good_run)
        except asyncio.TimeoutError:
            pass
        if self.down_since is not None:
            down = time.time() - self.down_since
            if self._warned_at:
                log.warning("[%s] snapshot back after %.0fs down", self.name, down)
            self.down_since, self._warned_at = None, 0.0
        return await self.proc.wait()

    def _warn_if_down(self, first_after=120, every=600):
        """Short runs are normal for a few seconds while a camera reconnects;
        a warning once that has gone on for minutes, then every ten."""
        if self.down_since is None:
            return
        down = time.time() - self.down_since
        if down >= first_after and time.time() - self._warned_at >= every:
            self._warned_at = time.time()
            log.warning("[%s] snapshot has not been running for %.0fs (%d attempts)",
                        self.name, down, self.runs)

    def down_for(self):
        """Seconds since ffmpeg last did its job, 0 while it is."""
        return 0.0 if self.down_since is None else time.time() - self.down_since

    async def stop(self):
        proc, self.proc = self.proc, None
        if proc and proc.returncode is None:
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 10)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
