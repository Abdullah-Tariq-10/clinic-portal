# ==============================================================================
# Community Clinic Triage Portal — Dockerfile
# Builds the FastAPI app image. Base image is multi-arch (amd64 + arm64),
# so this builds unmodified on Oracle Cloud's Ampere A1 (arm64) free-tier
# VMs as well as local x86 dev machines.
# ==============================================================================

FROM python:3.12-slim

# Keep Python from writing .pyc files / buffering stdout — small footprint,
# clearer container logs.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# System deps: curl only for the container HEALTHCHECK below. No compiler
# toolchain needed — asyncpg ships prebuilt wheels for both amd64 and
# arm64, so we deliberately do NOT install build-essential here, which
# keeps the image small and the build fast on a modest VM.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .
COPY index.html .
COPY admin.html .
COPY static/ ./static/

# Run as a non-root user.
RUN useradd --create-home --shell /bin/false clinic \
    && chown -R clinic:clinic /app
USER clinic

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/healthz || exit 1

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
