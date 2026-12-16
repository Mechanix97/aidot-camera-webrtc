"""Camera connection through python-aidot-cameras.

Replaces api.py, signaling.py and CameraStream: the library logs in, runs the
signalling, holds each camera's WebRTC session and reconnects it with its own
pacing (it treats a camera that closes a session after serving video as a
normal end, debounces brief ICE disconnects, and so on), and publishes the
camera's own H.264 + G.711 straight into mediamtx without re-encoding.

Only its documented public surface is used (docs/API-STABILITY.md upstream):
AidotClient, get_device_client, start_keepalive / async_stop_streaming,
stream_health and add_stream_health_listener.
"""
import asyncio
import json
import logging
import os

log = logging.getLogger("aidot.link")


def _read_token(path):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def _write_token(path, info):
    """0600, atomic: a crash mid-write never loses the previous token."""
    tmp = f"{path}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(info, fh)
    os.replace(tmp, path)


class CameraLink:
    """One account, any number of cameras, each kept publishing to
    `<rtsp_base>/<name><suffix>`."""

    def __init__(self, http, username, password, country, token_file=None):
        self.http = http
        self.username, self.password, self.country = username, password, country
        self.token_file = token_file
        self.client = None
        self.cams = {}
        self.urls = {}
        self._saved = None

    async def login(self):
        # imported here so the dry-run mode (recorders only) needs no library
        from aidot_cameras.client import AidotClient

        loop = asyncio.get_running_loop()
        token = None
        if self.token_file:
            token = await loop.run_in_executor(None, _read_token, self.token_file)
        self.client = AidotClient(self.http, country_code=self.country,
                                  username=self.username, password=self.password,
                                  token=token)
        if token is None:
            await self.client.async_post_login()
            log.info("logged in to the AiDot cloud")
        else:
            log.info("reusing the stored login in %s", self.token_file)
        if self.token_file:
            # the library calls this after a full re-login; a refresh it
            # writes into the login info silently, which persist() catches
            self.client.set_token_fresh_cb(self.persist)
            self.persist()

    def persist(self):
        """Save the login to the token file if it changed since last time.
        Cheap (a few hundred bytes, compared in memory); the status loop calls
        it every minute so a refreshed token survives a restart."""
        if not (self.token_file and self.client):
            return
        try:
            info = self.client.serializable_login_info()
            blob = json.dumps(info, sort_keys=True)
            if blob == self._saved:
                return
            _write_token(self.token_file, info)
            self._saved = blob
        except (OSError, TypeError, ValueError) as ex:
            log.warning("could not save the login to %s: %s", self.token_file, ex)

    async def start(self, cams, rtsp_base, suffix=""):
        from aidot_cameras.const import CONF_DEVICE_LIST

        devices = (await self.client.async_get_all_device())[CONF_DEVICE_LIST]
        by_id = {d.get("id"): d for d in devices}
        for cam in cams:
            dev = by_id.get(cam["device_id"])
            if dev is None:
                log.error("[%s] device %s is not on this account", cam["name"],
                          cam["device_id"])
                continue
            dc = self.client.get_device_client(dev)
            url = f"{rtsp_base.rstrip('/')}/{cam['name']}{suffix}"
            dc.add_stream_health_listener(
                lambda name=cam["name"], dc=dc: self._report(name, dc))
            await self._keepalive(dc, url)
            self.cams[cam["name"]] = dc
            self.urls[cam["name"]] = url
            log.info("[%s] keepalive started -> %s", cam["name"], url)

    @staticmethod
    async def _keepalive(dc, url):
        # stream_idle_s=0: keep the session whether or not anyone watches --
        # mediamtx records this feed around the clock. fast_connect: LAN
        # direct, no TURN relay (the cameras are on our network).
        await dc.start_keepalive(rtsp_push_url=url, stream_idle_s=0,
                                 fast_connect=True)

    async def revive(self, name):
        """Start a camera's keepalive again after the library stopped it."""
        await self._keepalive(self.cams[name], self.urls[name])

    @staticmethod
    def _report(name, dc):
        h = dc.stream_health
        log.info("[%s] stream %s (last connect %ss, last end %s, retry in %ss, "
                 "failures %s)", name, h.state, h.last_connect_s, h.last_end_reason,
                 h.retry_delay_s, h.failures)

    def states(self):
        return {name: dc.stream_health.state for name, dc in self.cams.items()}

    async def close(self):
        for name, dc in self.cams.items():
            try:
                await dc.async_stop_streaming()
            except Exception as ex:
                log.warning("[%s] stop failed: %s", name, ex)
        if self.client:
            await self.client.async_close()
