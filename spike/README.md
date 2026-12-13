# Spike: python-aidot-cameras on one camera

Step 1 of moving the camera connection onto
[python-aidot-cameras](https://github.com/cbrightly/python-aidot-cameras)
(pinned at 1.5.9): does its keepalive loop publish straight into our mediamtx,
how fast does it recover from the weak-wifi drops, and what does it cost in CPU,
memory and fds next to the current container.

Nothing here is production. It publishes to its own mediamtx path
(`patio-test`), which needs no mediamtx change: the stock config lets any
client publish to any path.

## Before running it

- **The camera must be taken out of the production container first.** The
  camera serves a limited number of viewers and holds a slot for ~2 minutes
  after one leaves, so two clients on the same camera fight over it.
- **Login.** The library logs in to the AiDot cloud. Its author recommends a
  separate account with the house shared to it: a second login can invalidate
  the refresh token another client (the phone app, or the production container)
  holds.

## Run

```console
docker build -t aidot-spike:1.5.9 spike/
docker run -d --name aidot-spike --network host \
  -e AIDOT_USERNAME=... -e AIDOT_PASSWORD=... -e AIDOT_COUNTRY=US \
  -e SPIKE_DEVICE_ID=<patio device id> \
  aidot-spike:1.5.9
docker logs -f aidot-spike          # health lines, one a minute and on change
ffprobe rtsp://127.0.0.1:8554/patio-test
```

Host networking for the same reason as production: the ICE candidates must be
the real LAN addresses.
