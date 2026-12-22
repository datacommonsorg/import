# Copyright 2024 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# #### Stage 1: Build Python 3.11 environment and stage runtime libs. ####
FROM python:3.11-slim-trixie AS builder

WORKDIR /workspace

# Apply security patches for OS packages we stage into the runtime image.
# Pass --build-arg OS_PATCH_DATE=YYYY-MM-DD in CI to avoid reusing stale apt layers.
ARG OS_PATCH_DATE=""
RUN apt-get update && apt-get upgrade -y \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Copy simple importer requirements.
COPY requirements.txt ./import/simple/

ARG PIP_DISABLE_PIP_VERSION_CHECK=1
ARG PIP_NO_CACHE_DIR=1
ARG PIP_ROOT_USER_ACTION=ignore

RUN pip3 install -r ./import/simple/requirements.txt \
    && pip3 uninstall -y pip setuptools wheel \
    && rm -rf /usr/local/lib/python3.*/ensurepip/_bundled \
    && cp -a /usr/lib/*-linux-gnu/libz.so.1* \
             /usr/lib/*-linux-gnu/libffi.so.8* \
             /usr/lib/*-linux-gnu/liblzma.so.5* \
             /usr/local/lib/

# Stage only the packages the preprocessor runs (stats.main imports stats, util
# and kg_util) plus entrypoint in the builder and normalize permissions here,
# since distroless has no shell.
COPY stats/ ./import/simple/stats/
COPY util/ ./import/simple/util/
COPY kg_util/ ./import/simple/kg_util/
COPY run.py .
RUN chmod -R go-w,a+rX /workspace/import/simple /workspace/run.py

# #### Stage 2: Minimal distroless runtime (no shell, dpkg, coreutils, ncurses). ####
FROM gcr.io/distroless/cc-debian13:nonroot AS runner

ARG ENV
ENV ENV=${ENV}
ENV LD_LIBRARY_PATH="/usr/local/lib"
ENV PYTHONPATH="/workspace/import/simple"
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Switch to root briefly so WORKDIR creates /workspace owned by root:root
# rather than writable by the runtime nonroot user.
USER 0:0
WORKDIR /workspace

COPY --from=builder --chown=root:root /usr/local /usr/local
COPY --from=builder --chown=root:root /workspace/import/simple/stats/ ./import/simple/stats/
COPY --from=builder --chown=root:root /workspace/import/simple/util/ ./import/simple/util/
COPY --from=builder --chown=root:root /workspace/import/simple/kg_util/ ./import/simple/kg_util/
COPY --from=builder --chown=root:root /workspace/run.py .

# Built-in nonroot user from gcr.io/distroless/cc-debian13:nonroot (numeric for K8s).
USER 65532:65532

# Verify Python stdlib C extensions and preprocessor imports work in distroless as nonroot.
RUN ["/usr/local/bin/python3", "-c", "import ssl, zlib, ctypes, xml.parsers.expat, lzma, numpy, pandas, pydantic, google.cloud.storage, stats.main, stats.runner"]

ENTRYPOINT ["/usr/local/bin/python3", "/workspace/run.py"]
