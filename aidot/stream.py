"""Receive a camera's H.264 track over WebRTC and fan it out to sinks.

The camera advertises an ICE candidate of type `host` with its LAN IP, so the
media flows peer-to-peer over the local network: the cloud only brokers the
handshake. From the decoded frames we can:

  * write `now.png` snapshots (for Home Assistant's local_file camera)
  * record segmented mp4 files (continuous DVR)
  * re-publish to RTSP (for go2rtc / Frigate / Home Assistant)
"""
import asyncio
import json
import logging
import os
import queue
import subprocess
import threading
import time

import av
from aiortc import RTCConfiguration, RTCIceServer, RTCPeerConnection, RTCSessionDescription
from aiortc.sdp import candidate_from_sdp

log = logging.getLogger("aidot.stream")


def ice_servers_from_config(ice_cfg, device_id=None, use_turn=True):
    """Turn the /api/webrtc/iceConfig response into a list of RTCIceServer.

    `use_turn=False` drops the TURN entries and keeps only STUN. Every TURN
    server listed makes aiortc allocate a relay per session, and aioice 0.10.2
    leaks that allocation's UDP socket on close: TurnTransport.close() fires an
    unreferenced delete() task whose retransmit can hit the already-torn-down
    socket and die before it reaches transport.close(). With a reconnect every
    half minute that ran the process into its 1024-fd limit (EMFILE). The
    cameras are on the LAN and the media flows host-to-host, so the relay is
    not needed.
    """
    servers = []
    entries = list(ice_cfg.get("app") or [])
    for d in ice_cfg.get("dev") or []:
        if device_id is None or d.get("id") == device_id:
            entries.append(d)
    for e in entries:
        uris = e.get("dnsUris") or e.get("uris") or []
        # aiortc rejects stun: URIs that carry ?transport= (RFC 7064). turn: is fine.
        stun = [u.split("?", 1)[0] for u in uris if u.startswith("stun:")]
        turn = [u for u in uris if u.startswith("turn:")]
        if stun:
            servers.append(RTCIceServer(urls=stun))
        if turn and use_turn:
            servers.append(RTCIceServer(urls=turn,
                                        username=str(e.get("id", "")),
                                        credential=str(e.get("token", ""))))
    return servers


def ice_server_list_for_device(ice_cfg, device_id):
    """Build the `IceServerList` the camera expects inside the webrtcReq (arnoo shape).

    The webapp sends a single entry: the `dev` entry matching the deviceId
    (Username=deviceId, Password=token). Falls back to the first `app` entry.
    Without this field the camera never answers the offer.
    """
    for e in ice_cfg.get("dev") or []:
        if e.get("id") == device_id:
            src = e
            break
    else:
        app = ice_cfg.get("app") or []
        src = app[0] if app else None
    if not src:
        return []
    return [{
        "Uris": src.get("uris") or src.get("dnsUris") or [],
        "Password": str(src.get("token", "")),
        "Ttl": src.get("ttl"),
        "Username": str(src.get("id", "")),
    }]


class CameraStream:
    """Negotiates one WebRTC session and exposes the incoming video track."""

    def __init__(self, sig, device_id, ice_cfg, name=None, want_audio=False):
        self.sig = sig
        self.device_id = device_id
        self.name = name or device_id[:8]
        self.ice_cfg = ice_cfg
        self.want_audio = want_audio
        self.pc = None
        self._peerid = None
        self.track = None
        self.audio_track = None
        self._track_ready = asyncio.Event()

    async def connect(self, timeout=30):
        # TURN is off unless asked for: see ice_servers_from_config
        cfg = RTCConfiguration(iceServers=ice_servers_from_config(
            self.ice_cfg, self.device_id,
            use_turn=os.getenv("ICE_USE_TURN", "0") == "1"))
        self.pc = RTCPeerConnection(configuration=cfg)
        peerid = self._peerid = self.sig.new_session()
        self.sig.watch_device(self.device_id)

        @self.pc.on("track")
        def on_track(track):
            log.info("[%s] track received: %s", self.name, track.kind)
            if track.kind == "video":
                self.track = track
                self._track_ready.set()
            elif track.kind == "audio":
                self.audio_track = track

        @self.pc.on("connectionstatechange")
        async def on_state():
            log.info("[%s] connection state: %s", self.name, self.pc.connectionState)

        # Audio is asked for as sendrecv even though we never send: the camera
        # has a speaker for two-way talk, and its firmware treats a viewer that
        # cannot be spoken to as not really there -- offered `recvonly` it
        # hangs up a few seconds in. Offered sendrecv with no sender attached
        # it stays up (measured: 97s and counting, against a teardown at ~22s).
        #
        # Probed against this camera (LK.IPC.A000088) rather than assumed: a
        # two-section offer comes back as two clean sections, PCMA/8000
        # sendrecv plus H264 sendonly. The "Media sections in answer do not
        # match offer" this replaces came from a different offer shape.
        if self.want_audio:
            self.pc.addTransceiver("audio", direction="sendrecv")
        self.pc.addTransceiver("video", direction="recvonly")

        offer = await self.pc.createOffer()
        await self.pc.setLocalDescription(offer)
        # aiortc does not trickle: localDescription already carries the candidates
        self.sig.send_offer(self.device_id, peerid, self.pc.localDescription.sdp,
                            ice_server_list=ice_server_list_for_device(self.ice_cfg,
                                                                       self.device_id))

        answer_sdp = await self.sig.wait_answer(peerid, timeout=timeout)
        await self.pc.setRemoteDescription(
            RTCSessionDescription(sdp=answer_sdp, type="answer"))
        log.info("[%s] answer applied", self.name)

        # remote candidates that arrive afterwards
        async def pump():
            async for cand in self.sig.candidates(peerid):
                try:
                    c = candidate_from_sdp(cand.split(":", 1)[1]
                                           if cand.startswith("candidate:") else cand)
                    c.sdpMLineIndex = 0
                    await self.pc.addIceCandidate(c)
                except Exception as ex:
                    log.debug("[%s] candidate ignored: %s", self.name, ex)
        self._pump = asyncio.ensure_future(pump())

        await asyncio.wait_for(self._track_ready.wait(), timeout=timeout)
        return self.track

    async def close(self):
        if getattr(self, "_pump", None):
            self._pump.cancel()
        try:
            if self.pc:
                await self.pc.close()
        finally:
            self.pc = None
            # drop the signaling session too, or its Future and candidate
            # queue stay in Signaling.sessions for the life of the process
            if self._peerid:
                self.sig.end_session(self._peerid)
                self._peerid = None


class _FfmpegPipe:
    """Base: feed decoded yuv420p frames into an ffmpeg process over stdin."""

    def __init__(self, name, fps):
        self.name = name
        self.fps = fps
        self.proc = None

    def _args(self, w, h):
        raise NotImplementedError

    def _start(self, w, h):
        cmd = ["ffmpeg", "-hide_banner", "-loglevel", "warning", "-y",
               "-f", "rawvideo", "-pix_fmt", "yuv420p", "-s", f"{w}x{h}",
               "-r", str(self.fps), "-i", "-"] + self._args(w, h)
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE)

    def is_open(self):
        return self.proc is not None and self.proc.poll() is None

    def write(self, frame):
        if self.proc is None or self.proc.poll() is not None:
            self._start(frame.width, frame.height)
        try:
            self.proc.stdin.write(frame.to_ndarray(format="yuv420p").tobytes())
        except (BrokenPipeError, ValueError, AttributeError):
            rc = self.proc.poll() if self.proc else None
            log.warning("[%s] ffmpeg died (rc=%s), restarting on next frame",
                        self.name, rc)
            self.proc = None

    def close(self):
        if self.proc and self.proc.stdin:
            try:
                self.proc.stdin.close()
                self.proc.wait(timeout=10)
            except Exception:
                self.proc.kill()
                self.proc.wait()  # reap it, or it stays a zombie
        self.proc = None  # next write() starts a fresh process (and segment)


class FfmpegSink(_FfmpegPipe):
    """Re-encode the frames and push them to an RTSP endpoint.

    With `audio=True` the process takes a second input: the camera's G.711
    audio, which aiortc hands us already decoded to 8 kHz mono PCM. It goes in
    over its own pipe and back out as pcm_alaw, so mediamtx can serve it to a
    browser over WebRTC without transcoding -- G711 is one of the codecs
    WebRTC carries natively.

    Writes never block the caller. Each pipe has a short queue and a thread of
    its own, and a full queue drops the frame rather than waiting. That is not
    a nicety: a 720p frame is 1.4MB against a 64KB pipe, so whenever ffmpeg
    stalls -- and publishing to RTSP it does, whenever mediamtx is slow or has
    dropped the session -- a direct write blocks until it recovers. Doing that
    on the event loop froze every camera at once; doing it in a shared thread
    pool exhausted the pool and froze them anyway, recorder included. For a
    live view dropping frames is the right answer; the recording is fed from a
    separate path that never drops.

    The two pipes get separate threads on purpose, and the audio one writes on
    a clock rather than on demand. ffmpeg reads its inputs in turn and blocks
    on whichever pipe is empty -- so the moment the camera's audio stops (and
    on a flaky link it stops often) ffmpeg stops reading video too, sends
    nothing, and mediamtx drops the publisher for read timeout ten seconds
    later. Writing silence through the gaps keeps it fed. It also means the
    audio track carries exactly 8000 samples per second of wall clock, which
    is what keeps it lined up with the video, whose frames are stamped with
    their arrival time.
    """

    def __init__(self, name, rtsp_url, fps=15, audio=False, audio_rate=8000):
        super().__init__(name, fps)
        self.rtsp_url = rtsp_url
        self.audio = audio
        self.audio_rate = audio_rate
        self._apipe = None      # our end of the audio pipe
        self._resampler = None
        # a couple of frames of slack, no more: a live view wants the newest
        # picture, and a deep queue just adds latency before it drops anyway
        self._vq = queue.Queue(maxsize=3)
        self._aq = queue.Queue(maxsize=64)
        self._pumps = []

    def _args(self, w, h):
        log.info("[%s] rtsp -> %s (%dx%d%s)", self.name, self.rtsp_url, w, h,
                 ", con audio" if self.audio else "")
        # One keyframe a second, not one every two. A player joining a live
        # stream shows nothing until the first keyframe, and audio starts
        # immediately -- so a long GOP reads as the sound running ahead of the
        # picture, even though the tracks themselves are in sync (measured in
        # the browser: under 20ms of playout skew). At this bitrate the extra
        # keyframes cost little.
        args = ["-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
                "-g", str(self.fps), "-pix_fmt", "yuv420p"]
        if self.audio:
            args += [
                "-c:a", "pcm_alaw", "-ar", str(self.audio_rate), "-ac", "1",
                # and never hold video back waiting for audio to catch up: the
                # default interleaving window is a second, and stalling that
                # long on a live feed makes mediamtx drop the publisher for
                # read timeout.
                "-max_interleave_delta", "0",
            ]
        return args + ["-f", "rtsp", "-rtsp_transport", "tcp", self.rtsp_url]

    def _start(self, w, h):
        self._stop_pumps()
        # when ffmpeg died on its own, our end of the old audio pipe is still
        # open: close it before making a new one, or each restart leaks an fd
        self._close_audio()
        # fresh queues, not the old ones: _stop_pumps drops a sentinel in to
        # wake a blocked pump, and if that pump had already died with ffmpeg
        # the sentinel just sits there -- for the *next* pump to read and exit
        # on immediately. ffmpeg then waits forever for a first frame it will
        # never get, alive but never opening its output.
        self._vq = queue.Queue(maxsize=3)
        self._aq = queue.Queue(maxsize=64)
        if not self.audio:
            super()._start(w, h)
        else:
            rfd, wfd = os.pipe()
            try:
                # Neither input is stamped with arrival time. Both pumps write
                # on the clock -- `fps` frames and `audio_rate` samples per
                # second of wall clock, held frames and silence filling any
                # gap -- so each demuxer's own nominal rate already *is* wall
                # clock and both start at zero. Stamping one and not the other
                # put them on different bases for no reason.
                cmd = ["ffmpeg", "-hide_banner", "-loglevel", "warning", "-y",
                       "-f", "rawvideo", "-pix_fmt", "yuv420p", "-s", f"{w}x{h}",
                       "-r", str(self.fps), "-i", "pipe:0",
                       "-f", "s16le", "-ar", str(self.audio_rate), "-ac", "1",
                       # ffmpeg's pipe: protocol takes any descriptor number, so
                       # the inherited one can be named directly -- no dup2
                       # dance, and no FIFO left on the filesystem
                       "-i", f"pipe:{rfd}"] + self._args(w, h)
                self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE,
                                             pass_fds=(rfd,))
                self._apipe = os.fdopen(wfd, "wb", buffering=0)
                wfd = None
            finally:
                os.close(rfd)
                if wfd is not None:
                    os.close(wfd)
        self._spawn_video_pump()
        if self.audio:
            self._spawn_audio_pump()

    def _spawn_video_pump(self):
        """Write a frame every 1/fps, repeating the last one when the camera
        has gone quiet.

        Same reason the audio pipe is filled with silence: ffmpeg blocks on
        whichever input has nothing to read. A camera reconnect takes upwards
        of ten seconds, and through all of it a demand-driven pump would write
        nothing, ffmpeg would send nothing, and mediamtx would drop the
        publisher for read timeout -- which is exactly what it had been doing,
        111 times in 75 minutes, long before audio entered the picture. A held
        frame costs almost nothing to encode and keeps the session alive.
        """
        proc, stdin = self.proc, self.proc.stdin
        period = 1.0 / self.fps

        def pump():
            last = None
            nxt = time.time()
            while True:
                nxt += period
                time.sleep(max(0.0, nxt - time.time()))
                if time.time() - nxt > 1:      # fell behind; don't burst
                    nxt = time.time()
                while True:                    # take the newest, drop the rest
                    try:
                        chunk = self._vq.get_nowait()
                    except queue.Empty:
                        break
                    if chunk is None:
                        return
                    last = chunk
                if last is None:               # nothing has arrived yet
                    continue
                try:
                    if proc.poll() is not None:
                        return
                    stdin.write(last)
                except (BrokenPipeError, ValueError, AttributeError, OSError):
                    log.warning("[%s] video pipe closed (ffmpeg rc=%s)",
                                self.name, proc.poll())
                    return

        t = threading.Thread(target=pump, daemon=True, name=f"{self.name}-video")
        t.start()
        self._pumps.append((self._vq, t))

    def _spawn_audio_pump(self):
        """Write 8 kHz mono PCM to ffmpeg at exactly real-time rate, filling
        with silence whenever the camera has not given us anything."""
        proc, apipe = self.proc, self._apipe
        period = 0.02
        nbytes = int(self.audio_rate * 2 * period)   # s16 mono
        silence = b"\x00" * nbytes

        def pump():
            buf = bytearray()
            nxt = time.time()
            while True:
                nxt += period
                time.sleep(max(0.0, nxt - time.time()))
                if time.time() - nxt > 1:       # fell behind; don't burst
                    nxt = time.time()
                while True:
                    try:
                        chunk = self._aq.get_nowait()
                    except queue.Empty:
                        break
                    if chunk is None:
                        return
                    buf += chunk
                # keep at most a quarter second of backlog, so a burst does not
                # turn into permanent delay behind the picture
                if len(buf) > nbytes * 12:
                    del buf[:len(buf) - nbytes * 12]
                if len(buf) >= nbytes:
                    chunk, buf = bytes(buf[:nbytes]), buf[nbytes:]
                else:
                    chunk = silence
                try:
                    if proc.poll() is not None:
                        return
                    apipe.write(chunk)
                except (BrokenPipeError, ValueError, AttributeError, OSError):
                    log.warning("[%s] audio pipe closed (ffmpeg rc=%s)",
                                self.name, proc.poll())
                    return

        t = threading.Thread(target=pump, daemon=True, name=f"{self.name}-audio")
        t.start()
        self._pumps.append((self._aq, t))

    def _stop_pumps(self):
        for q, _thread in self._pumps:
            try:
                q.put_nowait(None)
            except queue.Full:
                pass
        self._pumps = []

    @staticmethod
    def _offer(q, chunk):
        """Enqueue, making room by discarding the oldest if we have to."""
        try:
            q.put_nowait(chunk)
        except queue.Full:
            try:
                q.get_nowait()
                q.put_nowait(chunk)
            except (queue.Empty, queue.Full):
                pass

    def write(self, frame):
        if self.proc is None or self.proc.poll() is not None:
            if self.proc is not None:
                log.warning("[%s] ffmpeg died (rc=%s), restarting",
                            self.name, self.proc.poll())
            self._start(frame.width, frame.height)
        self._offer(self._vq, frame.to_ndarray(format="yuv420p").tobytes())

    def write_audio(self, frame):
        """Feed one decoded audio frame. Dropped until the video side has
        started the process -- it is the video that determines the geometry
        ffmpeg needs, and a few lost milliseconds at startup cost nothing."""
        if not self.audio or not self.is_open() or self._apipe is None:
            return
        if self._resampler is None:
            self._resampler = av.AudioResampler(
                format="s16", layout="mono", rate=self.audio_rate)
        try:
            for out in self._resampler.resample(frame):
                self._offer(self._aq, bytes(out.planes[0]))
        except Exception as ex:
            # one bad frame is not a reason to tear anything down: closing the
            # audio pipe sends EOF, and ffmpeg then ends the whole publish --
            # cleanly, with no error message, which is a miserable thing to
            # have to diagnose twice
            log.warning("[%s] audio frame dropped: %s", self.name, ex)

    def _close_audio(self):
        if self._apipe is not None:
            try:
                self._apipe.close()
            except Exception:
                pass
            self._apipe = None
        self._resampler = None

    def close(self):
        self._stop_pumps()
        self._close_audio()
        super().close()


class SegmentRecorder(_FfmpegPipe):
    """Record the track to segmented mp4 files (one folder per camera).

    ffmpeg re-encodes the decoded rawvideo to H.264 and cuts a new file every
    `segment_seconds`. The caller paces writes to `fps` on the wall clock, so
    a segment's content duration equals the real time it covers.

    Segment *filenames* carry ffmpeg's `-strftime` stamp, but that is the
    moment the muxer opened the file -- which lags the first frame we fed it
    by however long the encoder buffered (measured at ~12s here). Anchoring a
    timeline to the filename therefore skews everything by that much, so each
    recording session also writes a `.session-<epoch>.json` index:

        {"start_epoch": <when we wrote the first frame>,
         "fps": 10, "tz_offset": -10800,
         "segments": ["20260911-002826.mp4", ...]}   # in order

    A segment's true start is then `start_epoch + sum(durations before it)`,
    both of which are measured rather than inferred. A new session (and a new
    anchor) begins whenever ffmpeg is restarted -- a long outage, a crash, a
    redeploy -- so the timeline re-anchors instead of drifting.
    """

    def __init__(self, name, out_dir, segment_seconds=600, fps=12, crf=26,
                 capture_latency=0.0):
        super().__init__(name, fps)
        self.out_dir = out_dir
        self.segment_seconds = segment_seconds
        self.crf = crf
        # Shifts the anchor back by the camera -> us pipeline delay, so
        # `start_epoch` would mean "when this was filmed" rather than "when we
        # saw it". Left at 0 by default: checked against the clock this camera
        # burns into the picture, the remaining error bounced between -2s and
        # +4s with no consistent sign, so there is no bias worth subtracting.
        # Most of that spread is honest anyway -- while the camera is quiet the
        # pacer holds the last frame, so a frame there really is a few seconds
        # older than its position. Bounded by the stall, and it doesn't
        # accumulate. The knob is here in case a setup shows a real, steady lag.
        self.capture_latency = capture_latency
        self.session_start = None
        self._proc_start = None
        self._index_path = None
        self._known = []
        self._starts = {}   # segment name -> epoch of its first frame
        os.makedirs(out_dir, exist_ok=True)

    def write(self, frame):
        if self.session_start is None:
            # two different clocks on purpose: `session_start` is shifted back
            # to when the frame was filmed (that is what the timeline means),
            # while `_proc_start` stays honest about when this process began,
            # so deciding which files it produced isn't skewed by the shift
            self._proc_start = time.time()
            self.session_start = self._proc_start - self.capture_latency
            self._index_path = os.path.join(
                self.out_dir, f".session-{int(self.session_start)}.json")
            self._known = []
            self._starts = {}
        super().write(frame)

    def close(self):
        super().close()
        self.session_start = None  # next write() opens a new session

    def sync_index(self):
        """Record where each segment this session produced starts, absolutely.

        Cheap enough to call every couple of seconds: one listdir plus a stat
        per file, and one ffprobe per *new* segment -- so once per segment
        length, on a file that has just been closed and can't change again.

        Each segment gets its own epoch rather than a position in a list, and
        once assigned it is never recomputed. That matters because this list
        is built from what is on disk, and things leave disk: the nightly
        consolidation deletes a day's segments once it has stitched them. When
        that happened under the old position-based scheme, whatever survived
        became "segment 0" and inherited the session's start epoch -- so a
        file recorded at 00:05 claimed to start at the session's 10:45, and
        every consumer's timeline broke. An absolute epoch per segment cannot
        be re-anchored by a deletion.
        """
        if self.session_start is None:
            return
        try:
            names = sorted(
                f for f in os.listdir(self.out_dir)
                if f.endswith(".mp4")
                and os.path.getctime(os.path.join(self.out_dir, f))
                >= self._proc_start - 5
            )
        except OSError:
            return
        fresh = [n for n in names if n not in self._starts]
        if not fresh and names == self._known:
            return
        for name in fresh:
            if not self._starts:
                self._starts[name] = self.session_start
            else:
                # the segment before this one is closed now, so its duration is
                # final: this one starts exactly where that one ended
                prev = max(self._starts, key=self._starts.get)
                self._starts[name] = self._starts[prev] + _probe_duration(
                    os.path.join(self.out_dir, prev))
        self._known = names
        tmp = self._index_path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump({
                "start_epoch": self.session_start,
                "fps": self.fps,
                "tz_offset": -time.timezone if not time.daylight else -time.altzone,
                "segments": names,
                "starts": self._starts,
            }, fh)
        os.replace(tmp, self._index_path)

    def _args(self, w, h):
        pattern = os.path.join(self.out_dir, "%Y%m%d-%H%M%S.mp4")
        log.info("[%s] recording -> %s/ (%ds segments, %dfps)",
                 self.name, self.out_dir, self.segment_seconds, self.fps)
        return ["-c:v", "libx264", "-preset", "veryfast", "-crf", str(self.crf),
                "-pix_fmt", "yuv420p", "-g", str(self.fps * 2),
                "-f", "segment", "-segment_time", str(self.segment_seconds),
                "-segment_format", "mp4", "-reset_timestamps", "1", "-strftime", "1",
                # fragmented mp4: each segment stays playable while it is still
                # being written and survives an abrupt process kill (no trailing
                # moov atom needed).
                "-segment_format_options", "movflags=+frag_keyframe+empty_moov+default_base_moof",
                pattern]


# housekeeping lives in dvr.py; re-exported for existing callers
from camrec.dvr import _probe_duration, concat_day, prune_old  # noqa: E402,F401
