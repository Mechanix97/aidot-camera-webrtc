# aidot-webrtc

Keeps **aiDot / Winees (Leedarson)** cameras streaming into
[mediamtx](https://github.com/bluenviron/mediamtx), which records them and
serves them live (RTSP, WebRTC, HLS) and as recordings (playback server).

* `main.py` logs in to the AiDot cloud through
  [python-aidot-cameras](https://pypi.org/project/python-aidot-cameras/), which
  holds each camera's WebRTC session and publishes its H.264 + G.711 to
  mediamtx without re-encoding. The cloud only brokers the handshake; the media
  flows over the LAN.
* If the library gives up on a camera (`dormant` / `off`), it is started again
  after a minute: a recorder must never stay dark.
* `now.png` is kept fresh in each camera's snapshot path for Home Assistant's
  `local_file` camera (one ffmpeg per camera, keyframes only).
* Empty segments, which break mediamtx's playback `/list`, are removed.
* `python -m camrec.health` is the Docker healthcheck.

## Usage

```bash
cp .env.example .env      # fill in credentials and deviceIds
docker compose up -d --build
```

`network_mode: host` matters: without it the container's local ICE candidates
are useless and the media ends up going over TURN (or fails to connect). Both
containers run as uid 1000 so recordings and snapshots stay owned by the host
user. Recording settings (segment length, retention) are in
`mediamtx/mediamtx.yml`.

## Tests

```bash
python -m unittest discover -s tests -v
```
