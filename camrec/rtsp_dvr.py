"""Record and snapshot a camera from its RTSP feed in mediamtx, without decoding
it in this process.

With python-aidot-cameras publishing each camera straight into mediamtx (the
camera's own H.264, not re-encoded), the recorder no longer needs decoded
frames: ffmpeg copies the video from rtsp://.../<camera> into segmented mp4,
and a second, cheap ffmpeg decodes one keyframe every few seconds into
now.png. That drops the two x264 encodes per camera the old pipeline paid for.

What changes against the frame-fed SegmentRecorder: a stall is no longer
papered over with a held frame. When the camera drops, the publisher leaves
mediamtx, our reader ends, and the next one starts a new session -- so an
outage shows as a gap between sessions, with each segment still stamped with
its true wall-clock start in the session index that build_breaks reads.
"""
import asyncio
import json
import logging
import os
import subprocess
import time

from .dvr import _probe_duration

log = logging.getLogger("aidot.rtsp_dvr")

# ffmpeg's RTSP input: TCP (no loss inside the host), and give up on a feed
# that has gone silent rather than hang on it -- mediamtx normally closes the
# reader when the publisher leaves, this is the backstop.
_RTSP_IN = ["-rtsp_transport", "tcp", "-timeout", "15000000"]


def _stamp_epoch(name):
    """Epoch of a "%Y%m%d-%H%M%S.mp4" segment name, read as local time."""
    try:
        return time.mktime(time.strptime(name[:15], "%Y%m%d-%H%M%S"))
    except ValueError:
        return None


def _probe_fps(path):
    """Frame rate of a segment's video, rounded; None if ffprobe can't tell."""
    try:
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-select_streams", "v:0",
             "-show_entries", "stream=avg_frame_rate", "-of", "csv=p=0", path],
            capture_output=True, text=True, timeout=30).stdout.strip()
        num, _, den = out.partition("/")
        fps = float(num) / float(den or 1)
        return round(fps) if fps > 0 else None
    except (OSError, ValueError, ZeroDivisionError, subprocess.TimeoutExpired):
        return None


def _tz_offset():
    return -time.timezone if not time.localtime().tm_isdst else -time.altzone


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


class RtspSegmentRecorder(_Supervised):
    """Copy a camera's RTSP video into `segment_seconds` mp4 segments.

    Each ffmpeg run is one session, indexed like SegmentRecorder's
    (.session-<epoch>.json with per-segment start epochs), so dvr.build_breaks
    and the nightly consolidation keep working unchanged. With no encoder in
    the way, a segment's strftime name *is* when its first packet was written,
    so the first segment of a session is anchored to its name and each later
    one to where the one before it ended.
    """

    def __init__(self, name, rtsp_url, out_dir, segment_seconds=600):
        super().__init__(name, "recorder")
        self.rtsp_url = rtsp_url
        self.out_dir = out_dir
        self.segment_seconds = segment_seconds
        self._session_start = None
        self._index_path = None
        self._starts = {}
        self._before = set()
        self._fps = None
        os.makedirs(out_dir, exist_ok=True)

    def _cmd(self):
        pattern = os.path.join(self.out_dir, "%Y%m%d-%H%M%S.mp4")
        return ["ffmpeg", "-hide_banner", "-loglevel", "warning", "-nostdin",
                *_RTSP_IN, "-i", self.rtsp_url,
                # video only, as before: the camera's audio is PCMA, which mp4
                # does not carry, and the recordings never had sound
                "-map", "0:v:0", "-c", "copy",
                "-f", "segment", "-segment_time", str(self.segment_seconds),
                "-segment_format", "mp4", "-reset_timestamps", "1", "-strftime", "1",
                "-segment_format_options",
                "movflags=+frag_keyframe+empty_moov+default_base_moof",
                pattern]

    def _on_start(self):
        # Segments already on disk belong to earlier sessions. Telling them
        # apart by ctime is not enough: the last one of the session that just
        # ended was written until a second ago, so it would be claimed here
        # too, anchored first, and the new segments chained onto its end --
        # hiding the outage between the two sessions.
        try:
            self._before = {f for f in os.listdir(self.out_dir) if f.endswith(".mp4")}
        except OSError:
            self._before = set()
        self._session_start = time.time()
        self._index_path = os.path.join(
            self.out_dir, f".session-{int(self._session_start)}.json")
        self._starts = {}
        self._fps = None
        log.info("[%s] recording %s -> %s/ (%ds segments, copy)", self.name,
                 self.rtsp_url, self.out_dir, self.segment_seconds)

    def is_open(self):
        return self.proc is not None and self.proc.returncode is None

    def sync_index(self):
        """Write this session's index: which segments it produced and where
        each starts. Blocking (listdir, ffprobe); run it in an executor."""
        if self._session_start is None:
            return
        try:
            names = sorted(
                f for f in os.listdir(self.out_dir)
                if f.endswith(".mp4") and f not in self._before)
        except OSError:
            return
        fresh = [n for n in names if n not in self._starts]
        if not fresh:
            return
        if self._fps is None:
            # from the first segment once it has some frames (a closed one,
            # or the open one past its first fragment)
            self._fps = _probe_fps(os.path.join(self.out_dir, fresh[0]))
        for n in fresh:
            if not self._starts:
                self._starts[n] = _stamp_epoch(n) or self._session_start
            else:
                prev = max(self._starts, key=self._starts.get)
                self._starts[n] = self._starts[prev] + _probe_duration(
                    os.path.join(self.out_dir, prev))
        tmp = self._index_path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump({"start_epoch": min(self._starts.values()),
                       "fps": self._fps, "tz_offset": _tz_offset(),
                       "segments": sorted(self._starts), "starts": self._starts}, fh)
        os.replace(tmp, self._index_path)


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

