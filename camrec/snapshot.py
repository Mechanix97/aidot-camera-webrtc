"""Keep now.png fresh from a camera's RTSP feed in mediamtx, without decoding
the stream in this process: one ffmpeg per camera decodes a keyframe every
few seconds, under a supervisor that restarts it whenever it ends.

Recording used to live here too (an ffmpeg copying the feed into segments);
mediamtx records it itself now -- see mediamtx/mediamtx.yml.
"""
import asyncio
import logging
import os
import time

log = logging.getLogger("aidot.snapshot")

# ffmpeg's RTSP input: TCP (no loss inside the host), and give up on a feed
# that has gone silent rather than hang on it -- mediamtx normally closes the
# reader when the publisher leaves, this is the backstop.
_RTSP_IN = ["-rtsp_transport", "tcp", "-timeout", "15000000"]


class _Supervised:
    """Run one ffmpeg command for as long as asked, restarting it when it ends.

    The restart wait doubles from `min_wait` up to `max_wait` while runs keep
    ending quickly (no feed yet: the camera is reconnecting), and goes back to
    `min_wait` after a run that lasted `good_run` seconds.
    """

    def __init__(self, name, what, min_wait=1.0, max_wait=15.0, good_run=30.0):
        self.name, self.what = name, what
        self.min_wait, self.max_wait, self.good_run = min_wait, max_wait, good_run
        self.proc = None
        self.runs = 0
        # when this ffmpeg last stopped doing its job (None while it is): a
        # run only counts as "up" once it has lasted `good_run` seconds, so a
        # loop of instant failures reads as one long outage, not as many runs
        self.down_since = time.time()
        self._warned_at = 0.0

    def _cmd(self):
        raise NotImplementedError

    def _on_start(self):
        pass

    async def run(self):
        wait = self.min_wait
        try:
            while True:
                started = time.time()
                self._on_start()
                try:
                    self.proc = await asyncio.create_subprocess_exec(
                        *self._cmd(), stdin=asyncio.subprocess.DEVNULL)
                except OSError as ex:
                    # e.g. EMFILE. Never let this end the loop: a recorder
                    # task that died silently is how one camera once went
                    # eleven days without recording while the other carried on.
                    wait = min(wait * 2, self.max_wait)
                    log.error("[%s] could not start %s ffmpeg: %s; retrying in %.0fs",
                              self.name, self.what, ex, wait)
                    self._warn_if_down()
                    await asyncio.sleep(wait)
                    continue
                self.runs += 1
                rc = await self._wait_marking_up()
                lasted = time.time() - started
                self.proc = None
                wait = self.min_wait if lasted >= self.good_run else min(wait * 2,
                                                                          self.max_wait)
                if lasted >= self.good_run:
                    self.down_since = time.time()
                    log.info("[%s] %s ended after %.0fs (rc=%s), again in %.0fs",
                             self.name, self.what, lasted, rc, wait)
                else:
                    log.debug("[%s] %s ended after %.0fs (rc=%s), again in %.0fs",
                              self.name, self.what, lasted, rc, wait)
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
                log.warning("[%s] %s back after %.0fs down", self.name, self.what, down)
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
            log.warning("[%s] %s has not been running for %.0fs (%d attempts)",
                        self.name, self.what, down, self.runs)

    def down_for(self):
        """Seconds since this ffmpeg last did its job, 0 while it is."""
        return 0.0 if self.down_since is None else time.time() - self.down_since

    async def stop(self):
        proc, self.proc = self.proc, None
        if proc and proc.returncode is None:
            proc.terminate()   # ffmpeg finalizes the current segment on SIGTERM
            try:
                await asyncio.wait_for(proc.wait(), 10)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()


class RtspSnapshotter(_Supervised):
    """Keep `<path>/now.png` fresh from the RTSP feed, one picture every
    `interval` seconds, decoding keyframes only so it costs next to nothing.
    Written atomically (temp file + rename): Home Assistant never reads half
    a PNG."""

    def __init__(self, name, rtsp_url, path, interval=5):
        super().__init__(name, "snapshot")
        self.rtsp_url = rtsp_url
        self.path = path
        self.interval = interval
        os.makedirs(path, exist_ok=True)

    def _cmd(self):
        return ["ffmpeg", "-hide_banner", "-loglevel", "error", "-nostdin", "-y",
                "-skip_frame", "nokey", *_RTSP_IN, "-i", self.rtsp_url,
                "-map", "0:v:0", "-vf", f"fps=1/{self.interval}", "-fps_mode", "vfr",
                "-update", "1", "-atomic_writing", "1",
                os.path.join(self.path, "now.png")]

