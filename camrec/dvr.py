"""Recording housekeeping that does not depend on how frames arrive.

Retention, the nightly one-file-per-camera consolidation and the timeline
sidecar it writes. Split out of stream.py so a recorder fed some other way
(an RTSP copy rather than decoded WebRTC frames) can reuse it without
importing aiortc.
"""
import json
import logging
import os
import subprocess
import time

log = logging.getLogger("aidot.dvr")


def prune_old(root, retention_days):
    """Delete .mp4 / .png files older than `retention_days` under `root/`."""
    cutoff = time.time() - retention_days * 86400
    removed = 0
    for dirpath, _, files in os.walk(root):
        for f in files:
            if not f.endswith((".mp4", ".png")):
                continue
            p = os.path.join(dirpath, f)
            try:
                if os.path.getmtime(p) < cutoff:
                    os.remove(p)
                    removed += 1
            except OSError:
                pass
    return removed


def prune_orphans(root, retention_days):
    """Delete the sidecars prune_old leaves behind once their video is gone,
    if older than `retention_days`:

      .session-<epoch>.json  a recorder index none of whose segments exist
      <day>.json             a daily timeline whose <day>.mp4 is gone
      .concat-*.txt, *.tmp   leftovers of a consolidation or write cut short

    Never touches a sidecar whose video is still there: Vigilante reads them.
    """
    cutoff = time.time() - retention_days * 86400
    removed = 0
    for dirpath, _, files in os.walk(root):
        present = set(files)
        for f in files:
            p = os.path.join(dirpath, f)
            try:
                if os.path.getmtime(p) >= cutoff:
                    continue
                if f.startswith(".session-") and f.endswith(".json"):
                    with open(p) as fh:
                        segs = json.load(fh).get("segments") or []
                    orphan = not any(s in present for s in segs)
                elif len(f) == 13 and f.endswith(".json") and f[:8].isdigit():
                    orphan = f[:8] + ".mp4" not in present
                else:
                    orphan = f.startswith(".concat-") or f.endswith(".tmp")
                if orphan:
                    os.remove(p)
                    removed += 1
            except (OSError, ValueError, AttributeError):
                pass
    return removed


def pending_days(seg_dir, before):
    """YYYYMMDD days earlier than `before` that still have segments in some
    camera directory under `seg_dir` -- days the nightly pass never stitched
    (the process was down at that hour, or the stitch failed)."""
    days = set()
    try:
        cams = os.listdir(seg_dir)
    except OSError:
        return []
    for cam in cams:
        camdir = os.path.join(seg_dir, cam)
        if not os.path.isdir(camdir):
            continue
        for f in os.listdir(camdir):
            day = f[:8]
            if f.endswith(".mp4") and len(f) > 9 and f[8] == "-" and day.isdigit():
                if day < before:
                    days.add(day)
    return sorted(days)


def _probe_duration(path):
    """Seconds of media in `path`, or 0.0 if ffprobe can't tell."""
    try:
        r = subprocess.run(
            ["ffprobe", "-v", "error", "-show_entries", "format=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", path],
            capture_output=True, text=True, timeout=15,
        )
        return max(0.0, float(r.stdout.strip()))
    except Exception:
        return 0.0


def _concat_copy(paths, listfile, out_path):
    """Fast path: stream-copy concat via the concat demuxer.

    Known failure mode: if this process was restarted mid-day (a redeploy, a
    host reboot), segments recorded before and after can carry slightly
    different H.264 parameter sets. The concat demuxer's automatic bitstream
    filter then corrupts at that boundary and ffmpeg silently stops there --
    exit code 0, but the file only has the first stretch. Caller must verify
    the duration.
    """
    with open(listfile, "w") as fh:
        for p in paths:
            fh.write(f"file '{p}'\n")
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "warning", "-y",
           "-f", "concat", "-safe", "0", "-i", listfile,
           "-c", "copy", "-movflags", "+faststart", "-f", "mp4", out_path]
    rc = subprocess.run(cmd).returncode
    os.remove(listfile)
    return rc == 0 and os.path.isfile(out_path)


def _enough(out_path, expected):
    """Did a concat actually produce (most of) the footage it was given?"""
    return _probe_duration(out_path) >= expected * 0.98


def _session_fps(camdir, default=10):
    try:
        for f in sorted(os.listdir(camdir), reverse=True):
            if f.startswith(".session-"):
                with open(os.path.join(camdir, f)) as fh:
                    # the RTSP recorder may not know its rate (null): default
                    return int(json.load(fh).get("fps") or default)
    except (OSError, ValueError, TypeError):
        pass
    return default


def _concat_annexb(paths, out_path, fps):
    """Middle path: strip each segment to an Annex-B elementary stream, glue
    those together, and re-wrap once.

    The concat demuxer trips over segments whose parameter sets disagree
    because it tries to bridge containers; taking the container out of the
    picture first sidesteps that. Still no decoding, so it costs roughly what
    a file copy costs, against minutes for a re-encode of the same footage.
    """
    raw = out_path + ".h264"
    try:
        with open(raw, "wb") as out:
            for p in paths:
                r = subprocess.run(
                    ["ffmpeg", "-v", "error", "-i", p, "-map", "0:v:0",
                     "-c:v", "copy", "-bsf:v", "h264_mp4toannexb",
                     "-f", "h264", "pipe:1"],
                    stdout=subprocess.PIPE,
                )
                out.write(r.stdout)
        cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
               "-f", "h264", "-r", str(fps), "-i", raw,
               "-c:v", "copy", "-movflags", "+faststart", "-f", "mp4", out_path]
        rc = subprocess.run(cmd).returncode
        return rc == 0 and os.path.isfile(out_path)
    finally:
        if os.path.exists(raw):
            os.remove(raw)


def _concat_reencode(paths, out_path):
    """Slow path: decode every segment and re-encode through the concat
    *filter* instead of the concat demuxer -- immune to the parameter-set
    mismatch above, since each input is decoded independently. Used only
    when _concat_copy's output comes up short.
    """
    args = []
    for p in paths:
        args += ["-i", p]
    n = len(paths)
    filt = "".join(f"[{i}:v]" for i in range(n)) + f"concat=n={n}:v=1:a=0[v]"
    cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", *args,
           "-filter_complex", filt, "-map", "[v]",
           "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
           "-movflags", "+faststart", "-f", "mp4", out_path]
    rc = subprocess.run(cmd).returncode
    return rc == 0 and os.path.isfile(out_path)


def _seconds_of_day(epoch, tz_offset):
    return (epoch + tz_offset) % 86400


def _apart(a, b):
    """Seconds between two times of day, the short way around midnight."""
    d = abs(a - b) % 86400
    return min(d, 86400 - d)


def build_breaks(camdir, segnames, probe=None):
    """Map positions in a concatenation of `segnames` to wall-clock time.

    Returns [{cum, wall, dur}]: `cum` seconds into the concatenated video
    correspond to second-of-day `wall`, for `dur` seconds.

    Anchors come from the session indexes SegmentRecorder writes (the epoch at
    which we fed ffmpeg its first frame, plus the ordered segment list), so a
    segment's start is `session_start + the duration of everything recorded
    before it in that session` -- measured, not guessed. Segments with no
    session index (recorded before this existed) fall back to their filename
    stamp, which lags reality by however long the encoder buffered.
    """
    probe = probe or _probe_duration
    durs = {}

    def dur_of(name):
        if name not in durs:
            durs[name] = probe(os.path.join(camdir, name))
        return durs[name]

    # segment filename -> its true start, via the session that produced it
    starts = {}
    try:
        indexes = [f for f in os.listdir(camdir) if f.startswith(".session-")]
    except OSError:
        indexes = []
    for idx in sorted(indexes):
        try:
            with open(os.path.join(camdir, idx)) as fh:
                sess = json.load(fh)
        except (OSError, ValueError):
            continue
        tz = sess.get("tz_offset", 0)
        if sess.get("starts"):
            # newer recorders write each segment's own epoch, which a deletion
            # elsewhere in the session cannot shift -- see sync_index
            for name, epoch in sess["starts"].items():
                starts[name] = _seconds_of_day(epoch, tz)
            continue
        offset = 0.0
        for name in sess.get("segments", []):
            starts[name] = _seconds_of_day(sess["start_epoch"] + offset, tz)
            offset += dur_of(name)

    breaks, cum = [], 0.0
    for name in segnames:
        wall = starts.get(name)
        hhmmss = name[9:15]
        stamp = int(hhmmss[0:2]) * 3600 + int(hhmmss[2:4]) * 60 + int(hhmmss[4:6])
        # The stamp lags the first frame by however long the encoder buffered,
        # so an index anchor is better -- but only while it still describes
        # reality. The stamp is never wildly wrong, so it referees: an index
        # that disagrees by minutes has gone stale and is discarded.
        if wall is None or _apart(wall, stamp) > 300:
            wall = stamp
        d = dur_of(name)
        breaks.append({"cum": round(cum, 2), "wall": round(wall, 2), "dur": round(d, 2)})
        cum += d
    return breaks


def concat_day(seg_dir, daily_dir, day, overwrite=True):
    """Stitch one day's segments into daily_dir/<cam>/<day>.mp4 per camera.

    `day` is a YYYYMMDD string; segments are `<day>-*.mp4`. Tries ffmpeg's
    concat demuxer with stream copy first (fast, lossless); if that silently
    truncates (see _concat_copy), falls back to a decode+re-encode concat.
    Writes +faststart for quick seeking. Consolidated segments are deleted.
    Returns a dict {camera: bytes_written} for the files it produced.
    """
    out = {}
    for cam in sorted(os.listdir(seg_dir)):
        camdir = os.path.join(seg_dir, cam)
        if not os.path.isdir(camdir):
            continue
        segs = sorted(
            f for f in os.listdir(camdir)
            if f.startswith(f"{day}-") and f.endswith(".mp4")
            and os.path.getsize(os.path.join(camdir, f)) > 4096  # skip empty stubs
        )
        if not segs:
            continue

        if not overwrite and os.path.exists(
                os.path.join(daily_dir, cam, f"{day}.mp4")):
            # a straggler segment of a day already stitched: stitching it
            # alone would replace the whole day with those few minutes
            log.warning("[%s] %s is already consolidated; leaving %d stray "
                        "segment(s) for retention", cam, day, len(segs))
            continue

        os.makedirs(os.path.join(daily_dir, cam), exist_ok=True)
        paths = [os.path.join(camdir, s) for s in segs]
        listfile = os.path.join(camdir, f".concat-{day}.txt")
        dst = os.path.join(daily_dir, cam, f"{day}.mp4")
        tmp_dst = dst + ".tmp"

        expected = sum(_probe_duration(p) for p in paths)

        # cheapest first, each one only tried if the last came up short.
        # `_enough` tolerates scattered dropped frames around corrupt packets
        # but still catches the truncation _concat_copy warns about.
        ok = (_concat_copy(paths, listfile, tmp_dst)
              and _enough(tmp_dst, expected))
        if not ok:
            log.warning("[%s] stream-copy concat of %s came up short of %.0fs "
                        "-- repackaging via Annex-B", cam, day, expected)
            ok = (_concat_annexb(paths, tmp_dst, _session_fps(camdir))
                  and _enough(tmp_dst, expected))
        if not ok:
            log.warning("[%s] Annex-B repackage of %s came up short too "
                        "-- re-encoding", cam, day)
            ok = _concat_reencode(paths, tmp_dst)

        if ok:
            # Timeline sidecar: where each segment landed in the consolidated
            # file and the wall-clock second of the day it really started at.
            # Without this a consumer can only assume the day's video starts
            # at 00:00:00, which is wrong for any day that didn't record from
            # midnight. Written next to the mp4 so the file carries its own
            # timeline, and computed *before* the segments are deleted.
            with open(os.path.join(daily_dir, cam, f"{day}.json"), "w") as fh:
                json.dump(build_breaks(camdir, segs), fh)

            os.replace(tmp_dst, dst)
            for s in segs:
                os.remove(os.path.join(camdir, s))
            out[cam] = os.path.getsize(dst)
            log.info("[%s] consolidated %s (%d segments -> %.1f MB)",
                     cam, day, len(segs), out[cam] / 1e6)
        else:
            log.warning("[%s] concat of %s failed entirely, segments kept",
                        cam, day)
    return out
