"""Fast checks of the recording housekeeping: no camera, no network, no
ffmpeg (the probes are stubbed). python -m unittest discover -s tests"""
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main_lib  # noqa: E402
from camrec import dvr, health, rtsp_dvr  # noqa: E402


def touch(path, age_days=0, body=""):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        fh.write(body)
    if age_days:
        t = time.time() - age_days * 86400
        os.utime(path, (t, t))


class Settings(unittest.TestCase):
    def test_cameras(self):
        self.assertEqual(main_lib.parse_cameras("frente=abc:/snap/cam0, patio=def"), [
            {"name": "frente", "device_id": "abc", "path": "/snap/cam0"},
            {"name": "patio", "device_id": "def", "path": None}])

    def test_bad_cameras(self):
        for bad in ("frente", "=abc", "a=b,a=c", "a b=c", "x=:/p"):
            with self.assertRaises(SystemExit, msg=bad):
                main_lib.parse_cameras(bad)

    def test_env_num(self):
        with mock.patch.dict(os.environ, {"X": "12"}):
            self.assertEqual(main_lib.env_num("X", 3), 12)
        with mock.patch.dict(os.environ, {"X": "twelve"}), self.assertRaises(SystemExit):
            main_lib.env_num("X", 3)
        with mock.patch.dict(os.environ, {"X": "0"}), self.assertRaises(SystemExit):
            main_lib.env_num("X", 3, minimum=1)


class Housekeeping(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name

    def tearDown(self):
        self.tmp.cleanup()

    def p(self, *parts):
        return os.path.join(self.root, *parts)

    def test_pending_days(self):
        for f in ("frente/20261211-100000.mp4", "frente/20261213-000100.mp4",
                  "patio/20261212-235959.mp4", "patio/.session-1.json",
                  "patio/20261212.json"):
            touch(self.p(f))
        self.assertEqual(dvr.pending_days(self.root, "20261213"), ["20261211", "20261212"])
        self.assertEqual(dvr.pending_days(self.p("nope"), "20261213"), [])

    def test_prune_orphans(self):
        touch(self.p("r/cam/.session-1.json"), 20,
              json.dumps({"segments": ["20261101-000000.mp4"]}))
        touch(self.p("r/cam/.session-2.json"), 20,
              json.dumps({"segments": ["20261213-100000.mp4"]}))
        touch(self.p("r/cam/20261213-100000.mp4"))
        touch(self.p("r/cam/.concat-20261101.txt"), 20)
        touch(self.p("r/cam/.session-3.json"), 0, json.dumps({"segments": []}))
        touch(self.p("d/cam/20261101.json"), 20)
        touch(self.p("d/cam/20261102.json"), 20)
        touch(self.p("d/cam/20261102.mp4"), 20)
        self.assertEqual(dvr.prune_orphans(self.p("r"), 3), 2)
        self.assertEqual(dvr.prune_orphans(self.p("d"), 15), 1)
        left = sorted(os.path.relpath(os.path.join(d, f), self.root)
                      for d, _, fs in os.walk(self.root) for f in fs)
        self.assertEqual(left, ["d/cam/20261102.json", "d/cam/20261102.mp4",
                                "r/cam/.session-2.json", "r/cam/.session-3.json",
                                "r/cam/20261213-100000.mp4"])

    def test_session_fps_null(self):
        touch(self.p("cam/.session-1.json"), body=json.dumps({"fps": None}))
        self.assertEqual(dvr._session_fps(self.p("cam")), 10)

    def test_concat_day_keeps_existing_day(self):
        touch(self.p("rec/cam/20261212-235959.mp4"), body="x" * 5000)
        touch(self.p("daily/cam/20261212.mp4"), body="whole day")
        out = dvr.concat_day(self.p("rec"), self.p("daily"), "20261212", overwrite=False)
        self.assertEqual(out, {})
        with open(self.p("daily/cam/20261212.mp4")) as fh:
            self.assertEqual(fh.read(), "whole day")
        self.assertTrue(os.path.exists(self.p("rec/cam/20261212-235959.mp4")))


class SessionIndex(unittest.TestCase):
    def test_new_session_skips_the_previous_ones_segments(self):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(rtsp_dvr, "_probe_duration", return_value=60.0), \
                mock.patch.object(rtsp_dvr, "_probe_fps", return_value=15):
            r = rtsp_dvr.RtspSegmentRecorder("cam", "rtsp://x", d)
            r._on_start()
            touch(os.path.join(d, "20261213-100000.mp4"))
            touch(os.path.join(d, "20261213-100100.mp4"))
            r.sync_index()
            # the last segment of session 1 was written a moment ago
            os.utime(os.path.join(d, "20261213-100100.mp4"))
            r._on_start()
            touch(os.path.join(d, "20261213-100500.mp4"))
            r.sync_index()
            with open(r._index_path) as fh:
                idx = json.load(fh)
            self.assertEqual(idx["segments"], ["20261213-100500.mp4"])
            self.assertEqual(idx["fps"], 15)
            self.assertAlmostEqual(idx["starts"]["20261213-100500.mp4"],
                                   rtsp_dvr._stamp_epoch("20261213-100500.mp4"))


class Health(unittest.TestCase):
    def test_check(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "h.json")
            self.assertFalse(health.check(p)[0])
            health.write({"frente": "streaming"}, {"frente": 0, "patio": 700}, p)
            self.assertFalse(health.check(p, max_down=600)[0])
            self.assertTrue(health.check(p, max_down=900)[0])
            self.assertFalse(health.check(p, max_down=900, now=time.time() + 400)[0])


if __name__ == "__main__":
    unittest.main()
