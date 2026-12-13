"""Spike: one camera through python-aidot-cameras' keepalive loop into mediamtx.

Publishes the camera to a test path (default rtsp://127.0.0.1:8554/patio-test)
with the library's own reconnect logic and direct publish (no re-encode), and
logs, every 60s and on every change, what its stream_health says plus this
process's open fds -- the numbers to compare against the production container.

Env: AIDOT_USERNAME, AIDOT_PASSWORD, AIDOT_COUNTRY (e.g. US), SPIKE_DEVICE_ID,
SPIKE_RTSP_URL (optional). The library's own AIDOT_* knobs apply too, e.g.
AIDOT_TOKEN_FILE to cache the login across restarts.
"""
import asyncio
import logging
import os
import time

import aiohttp
from aidot_cameras.client import AidotClient
from aidot_cameras.const import CONF_DEVICE_LIST

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("spike")


def fds():
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        return -1


async def main():
    dev_id = os.environ["SPIKE_DEVICE_ID"]
    url = os.getenv("SPIKE_RTSP_URL", "rtsp://127.0.0.1:8554/patio-test")
    async with aiohttp.ClientSession() as http:
        client = AidotClient(http, country_code=os.getenv("AIDOT_COUNTRY", "US"),
                             username=os.environ["AIDOT_USERNAME"],
                             password=os.environ["AIDOT_PASSWORD"])
        await client.async_post_login()
        devices = (await client.async_get_all_device())[CONF_DEVICE_LIST]
        dev = next(d for d in devices if d.get("id") == dev_id)
        cam = client.get_device_client(dev)
        log.info("camera %s (%s), publishing to %s", dev_id[:8],
                 dev.get("modelId") or dev.get("model"), url)

        def report(why):
            h = cam.stream_health
            log.info("%s: state=%s last_connect_s=%s end_reason=%s retry_in=%s "
                     "failures=%s fds=%d", why, h.state, h.last_connect_s,
                     h.last_end_reason, h.retry_delay_s, h.failures, fds())

        cam.add_stream_health_listener(lambda: report("change"))
        # stream_idle_s=0: never release for lack of viewers (continuous
        # recording reads this feed); fast_connect: LAN direct, no TURN.
        await cam.start_keepalive(rtsp_push_url=url, stream_idle_s=0,
                                  fast_connect=True)
        started = time.time()
        while True:
            await asyncio.sleep(60)
            report(f"t+{(time.time() - started) / 60:.0f}m")


if __name__ == "__main__":
    asyncio.run(main())
