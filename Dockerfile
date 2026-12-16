# aidot-webrtc on python-aidot-cameras (see main.py). ffmpeg takes the
# snapshots from mediamtx.
FROM python:3.12-slim

# Log timestamps in local time.
ENV TZ=America/Argentina/Buenos_Aires
RUN apt-get update && apt-get install -y --no-install-recommends ffmpeg tzdata \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY camrec/ ./camrec/
COPY main.py .

# Unhealthy when the status loop stops writing (stuck process) or a camera
# feed has been down for HEALTH_MAX_DOWN seconds; see camrec/health.py.
HEALTHCHECK --interval=60s --timeout=10s --start-period=120s --retries=2 \
    CMD ["python", "-m", "camrec.health"]

CMD ["python", "-u", "main.py"]
