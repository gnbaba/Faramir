FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

RUN groupadd --system faramir && useradd --system --gid faramir --home-dir /app faramir

COPY pyproject.toml README.md ./
COPY src ./src

RUN pip install --no-cache-dir .

COPY migrations ./migrations
COPY config.example.yaml ./config.example.yaml
COPY tests/fixtures ./fixtures

RUN chown -R faramir:faramir /app

USER faramir

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import sys, urllib.request; resp = urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=3); sys.exit(0 if resp.status == 200 else 1)"

CMD ["faramir", "schedule", "--config", "/app/config.yaml", "--health-host", "0.0.0.0", "--health-port", "8080"]
