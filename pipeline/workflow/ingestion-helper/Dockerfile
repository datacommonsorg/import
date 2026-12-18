# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Stage 1: Install locked production dependencies using upstream Python 3.13
# (avoids Debian's libexpat1/libtirpc/krb5 packages bundled in distroless/python3).
FROM python:3.13-slim-trixie AS builder

# Place uv in /bin so it is excluded when copying /usr/local to the runtime stage.
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /bin/

# Pick up Debian security patches for shared libraries copied into /usr/local/lib.
RUN apt-get update && apt-get upgrade -y \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Install production dependencies first for layer caching (runtime imports from /app).
COPY pyproject.toml uv.lock __init__.py ./
RUN uv sync --frozen --no-dev --no-install-project

# Strip pip and bundled ensurepip wheels, and stage stdlib shared libs absent
# from distroless/cc-debian13 (matches simple/Dockerfile).
RUN python3 -m pip uninstall -y pip \
    && rm -rf /usr/local/lib/python3.*/ensurepip/_bundled \
    && cp -a /usr/lib/*-linux-gnu/libffi.so.8* \
             /usr/lib/*-linux-gnu/liblzma.so.5* \
             /usr/lib/*-linux-gnu/libbz2.so.1* \
             /usr/local/lib/

# Copy runtime application files only (tests and docs are excluded via .dockerignore).
COPY app.py config.py dependencies.py spanner_embedding_settings_dev.yaml ./
COPY clients ./clients
COPY routes ./routes
COPY utils ./utils

RUN chmod -R go-w,a+rX /app

# Stage 2: Minimal distroless runtime (matches simple/Dockerfile; no shell, apt,
# perl, acl, attr, libexpat1, pip, or uv).
FROM gcr.io/distroless/cc-debian13:nonroot AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUTF8=1 \
    LD_LIBRARY_PATH="/usr/local/lib" \
    PATH="/app/.venv/bin:/usr/local/bin:$PATH"

# Switch to root briefly so WORKDIR creates /app owned by root:root instead of 65532.
USER 0:0
WORKDIR /app

COPY --from=builder --chown=root:root /usr/local /usr/local
COPY --from=builder --chown=root:root /app/.venv /app/.venv
COPY --from=builder --chown=root:root /app/__init__.py /app/app.py /app/config.py /app/dependencies.py /app/spanner_embedding_settings_dev.yaml ./
COPY --from=builder --chown=root:root /app/clients ./clients
COPY --from=builder --chown=root:root /app/routes ./routes
COPY --from=builder --chown=root:root /app/utils ./utils

# nonroot user built into gcr.io/distroless/cc-debian13:nonroot (numeric for K8s/DL3066).
USER 65532:65532

# Verify stdlib C extensions and app imports inside distroless at build time.
RUN ["/app/.venv/bin/python3", "-c", "import ssl, zlib, bz2, lzma, ctypes, xml.parsers.expat, uuid, pandas, numpy, google.cloud.spanner, google.cloud.storage, google.cloud.workflows_v1, gcsfs, redis, app"]

# Run Uvicorn directly as PID 1.
CMD ["/app/.venv/bin/python3", "-m", "uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080"]
