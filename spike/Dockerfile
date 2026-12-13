# Spike: run python-aidot-cameras against one camera, side by side with the
# production container, to see whether its keepalive loop + direct RTSP
# publish works into our mediamtx and how it rides out the drops.
# Not production: see spike/README.md.
FROM python:3.12-slim

ENV TZ=America/Argentina/Buenos_Aires
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg tzdata \
    && rm -rf /var/lib/apt/lists/*

# Pinned on purpose: the library ships several releases a week.
RUN pip install --no-cache-dir "python-aidot-cameras[webrtc]==1.5.9"

WORKDIR /spike
COPY spike_patio.py .
CMD ["python", "-u", "spike_patio.py"]
