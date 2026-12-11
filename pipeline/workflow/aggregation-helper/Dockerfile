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

# Stage 1: Install production Python dependencies into an isolated virtual environment.
FROM python:3.12-slim-trixie AS builder

# Copy uv binary (pinned for reproducible builds)
COPY --from=ghcr.io/astral-sh/uv:0.13.7 /uv /uvx /bin/

# Precompile bytecode for read-only runtime, copy instead of hardlinking across
# layers, and use the base image's Python interpreter instead of downloading one.
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app

# Copy dependency definition files to leverage Docker layer caching
COPY pyproject.toml uv.lock __init__.py ./

# Install production dependencies only (runtime runs main.py directly from /app)
RUN uv sync --locked --no-dev --no-install-project

# Stage 2: Minimal runtime image on Debian 13 (trixie) without build tools.
FROM python:3.12-slim-trixie AS runtime

# Pick up Debian security fixes not yet in the base image
RUN apt-get update && apt-get upgrade -y \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Remove the base image's system pip and bundled ensurepip wheels.
# Dependencies are installed with uv in the builder stage, so pip is not needed at runtime.
RUN python3 -m pip uninstall -y pip \
    && ensurepip_dir="$(python3 -c 'import ensurepip, os; print(os.path.dirname(ensurepip.__file__))')" \
    && rm -rf "${ensurepip_dir}/_bundled"

# Create an unprivileged user (UID/GID 10001) with no login shell
RUN groupadd --gid 10001 appuser \
    && useradd --uid 10001 --gid 10001 --no-log-init --no-create-home --home-dir /tmp --shell /usr/sbin/nologin appuser

# Stream logs immediately, avoid runtime .pyc writes on read-only /app, force UTF-8,
# and place the virtual environment's bin directory ahead of system Python on PATH.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUTF8=1 \
    PATH="/app/.venv/bin:$PATH"

WORKDIR /app

# Copy the prebuilt virtual environment and runtime application code only
COPY --from=builder --chown=root:root /app/.venv /app/.venv
COPY --chown=root:root __init__.py main.py ./
COPY --chown=root:root aggregation ./aggregation

# Ensure /app is readable/traversable by non-root user 10001 and not group/world-writable
RUN find /app ! -type l \( -perm /022 -o ! -perm -444 -o \( -type d ! -perm -111 \) -o \( -perm /111 ! -perm -111 \) \) \
    -exec chmod go-w,a+rX {} +

USER 10001:10001

# In-build smoke test as the unprivileged runtime user: verify non-root UID/GID,
# key runtime imports and C extensions, YAML config validation, and excluded build/test files.
RUN python -c "import os, ssl, urllib.request, main, aggregation, grpc, cryptography, pydantic, yaml, jsonschema; \
    import google.cloud.bigquery, google.cloud.spanner, google.cloud.storage; \
    from aggregation.validator import validate_config; \
    assert os.getuid() == 10001 and os.getgid() == 10001; \
    assert validate_config('aggregation/configs/base_dc/common.yaml', 'aggregation/schema.json'); \
    assert validate_config('aggregation/configs/common.yaml', 'aggregation/schema.json'); \
    assert not os.path.exists('/bin/uv'); \
    assert not os.path.exists('/bin/uvx'); \
    assert not os.path.exists('/app/aggregation/e2e_tests'); \
    assert not os.path.exists('/app/aggregation/aggregation_test.py')"

# Run the Cloud Run Job script
ENTRYPOINT ["python", "main.py"]
