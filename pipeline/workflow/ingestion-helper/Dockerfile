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

# Stage 1: Install locked production dependencies against Debian 13's system
# Python 3.13 so /app/.venv links cleanly to /usr/bin/python3.13 in distroless.
FROM debian:trixie-slim AS builder

# Copy uv binary (pinned for reproducible builds)
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /bin/

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3.13 \
    && rm -rf /var/lib/apt/lists/*

# Precompile bytecode for read-only runtime, copy instead of hardlinking across
# layers, and target Debian's /usr/bin/python3.13 to match the distroless stage.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    UV_PYTHON=/usr/bin/python3.13

WORKDIR /app

# Copy dependency definition files first to leverage Docker layer caching
COPY pyproject.toml uv.lock __init__.py ./

# Install production dependencies only (runtime imports directly from /app)
RUN uv sync --frozen --no-dev --no-install-project

# Copy runtime application files only (tests/docs excluded via .dockerignore)
COPY app.py config.py dependencies.py spanner_embedding_settings_dev.yaml ./
COPY clients ./clients
COPY routes ./routes
COPY utils ./utils

# Precompile application bytecode and enforce read-only permissions for non-root runtime
RUN /app/.venv/bin/python3 -m compileall -q /app/__init__.py /app/app.py /app/config.py /app/dependencies.py /app/clients /app/routes /app/utils \
    && find /app ! -type l \( -perm /022 -o ! -perm -444 -o \( -type d ! -perm -111 \) -o \( -perm /111 ! -perm -111 \) \) \
       -exec chmod go-w,a+rX {} +

# Stage 2: Minimal distroless Python 3.13 runtime (no shell, apt, perl, acl, attr, or uv)
FROM gcr.io/distroless/python3-debian13:nonroot AS runtime

# Stream logs immediately, avoid runtime .pyc writes on read-only /app,
# force UTF-8, and place the virtual environment ahead of system Python.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUTF8=1 \
    PATH="/app/.venv/bin:$PATH"

# Switch to root briefly so WORKDIR /app is created owned by root:root (not 65532)
USER 0:0
WORKDIR /app

# Copy only the prebuilt virtual environment and runtime code (omit pyproject.toml / uv.lock)
COPY --from=builder --chown=root:root /app/.venv /app/.venv
COPY --from=builder --chown=root:root /app/__init__.py /app/app.py /app/config.py /app/dependencies.py /app/spanner_embedding_settings_dev.yaml ./
COPY --from=builder --chown=root:root /app/__pycache__ ./__pycache__
COPY --from=builder --chown=root:root /app/clients ./clients
COPY --from=builder --chown=root:root /app/routes ./routes
COPY --from=builder --chown=root:root /app/utils ./utils

USER nonroot:nonroot

# Clear distroless's default python3 ENTRYPOINT and start Uvicorn from the venv
ENTRYPOINT []
CMD ["/app/.venv/bin/python3", "-m", "uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080"]
