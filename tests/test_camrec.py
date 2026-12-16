"""Fast checks of the recording housekeeping: no camera, no network, no
ffmpeg (the probes are stubbed). python -m unittest discover -s tests"""
import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main_lib  # noqa: E402
from camrec import dvr, health  # noqa: E402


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


class Resilience(unittest.TestCase):
    def test_empty_segments(self):
        with tempfile.TemporaryDirectory() as root:
            old_empty = os.path.join(root, "patio", "a.mp4")
            new_empty = os.path.join(root, "patio", "b.mp4")
            full = os.path.join(root, "frente", "c.mp4")
            other = os.path.join(root, "frente", "d.txt")
            touch(old_empty, age_days=1)
            touch(new_empty)
            touch(full, age_days=1, body="x")
            touch(other, age_days=1)
            self.assertEqual(main_lib.empty_segments(root), [old_empty])

    def test_revive_after_dormant(self):
        class Link:
            def __init__(self):
                self.state, self.revived = "dormant", []

            def states(self):
                return {"patio": self.state, "frente": "streaming"}

            async def revive(self, name):
                self.revived.append(name)
                self.state = "streaming"

        link, t = Link(), [0.0]

        async def fake_sleep(_):
            t[0] += 30
            if t[0] > 200:
                raise asyncio.CancelledError

        async def run():
            with mock.patch.object(main_lib.asyncio, "sleep", fake_sleep):
                try:
                    await main_lib.revive_loop(link, period=30, after=60,
                                               clock=lambda: t[0])
                except asyncio.CancelledError:
                    pass

        asyncio.run(run())
        self.assertEqual(link.revived, ["patio"])
