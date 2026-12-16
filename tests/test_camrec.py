"""Fast checks: no camera, no network, no ffmpeg.
python -m unittest discover -s tests"""
import asyncio
import os
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import main  # noqa: E402
from camrec import health  # noqa: E402


def touch(path, age_days=0, body=""):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        fh.write(body)
    if age_days:
        t = time.time() - age_days * 86400
        os.utime(path, (t, t))


class Settings(unittest.TestCase):
    def test_cameras(self):
        self.assertEqual(main.parse_cameras("frente=abc:/snap/cam0, patio=def"), [
            {"name": "frente", "device_id": "abc", "path": "/snap/cam0"},
            {"name": "patio", "device_id": "def", "path": None}])

    def test_bad_cameras(self):
        for bad in ("frente", "=abc", "a=b,a=c", "a b=c", "x=:/p"):
            with self.assertRaises(SystemExit, msg=bad):
                main.parse_cameras(bad)

    def test_env_num(self):
        with mock.patch.dict(os.environ, {"X": "12"}):
            self.assertEqual(main.env_num("X", 3), 12)
        with mock.patch.dict(os.environ, {"X": "twelve"}), self.assertRaises(SystemExit):
            main.env_num("X", 3)
        with mock.patch.dict(os.environ, {"X": "0"}), self.assertRaises(SystemExit):
            main.env_num("X", 3, minimum=1)


class Health(unittest.TestCase):
    def test_check(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "h.json")
            self.assertFalse(health.check(p)[0])
            health.write({"frente": "streaming"}, {"frente": 0, "patio": 700}, p)
            self.assertFalse(health.check(p, max_down=600)[0])
            self.assertTrue(health.check(p, max_down=900)[0])
            self.assertFalse(health.check(p, max_down=900, now=time.time() + 400)[0])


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
            self.assertEqual(main.empty_segments(root), [old_empty])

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
            with mock.patch.object(main.asyncio, "sleep", fake_sleep):
                try:
                    await main.revive_loop(link, period=30, after=60,
                                               clock=lambda: t[0])
                except asyncio.CancelledError:
                    pass

        asyncio.run(run())
        self.assertEqual(link.revived, ["patio"])


if __name__ == "__main__":
    unittest.main()
