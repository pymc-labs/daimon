ARG TARGETARCH

# Pinned upstream release per architecture. No npm or Rust toolchain at runtime.
FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS codex-amd64
ADD --checksum=sha256:86f268d81b898f3e144c5ecff2ad2fda2c5802e042d6195b72538fe0fa125057 \
    https://github.com/openai/codex/releases/download/rust-v0.162.1/codex-x86_64-unknown-linux-musl.tar.gz /tmp/codex.tar.gz
RUN mkdir /opt/codex && tar -xOf /tmp/codex.tar.gz codex-x86_64-unknown-linux-musl > /opt/codex/codex \
    && chmod 755 /opt/codex/codex

FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS codex-arm64
ADD --checksum=sha256:bf3ca2719f1143b1440fbd85c149379e696c782c50ad7991f8bfcec60b2600c1 \
    https://github.com/openai/codex/releases/download/rust-v0.162.1/codex-aarch64-unknown-linux-musl.tar.gz /tmp/codex.tar.gz
RUN mkdir /opt/codex && tar -xOf /tmp/codex.tar.gz codex-aarch64-unknown-linux-musl > /opt/codex/codex \
    && chmod 755 /opt/codex/codex

FROM codex-${TARGETARCH} AS codex

# Pinned pi release per architecture; the archive unpacks to /opt/pi.
FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS pi-amd64
ADD --checksum=sha256:9d3ab63c88f9974b74526b206592f50b2ef6e5858a5016d174a0234b28a6bd82 \
    https://github.com/earendil-works/pi/releases/download/v1.10.0/pi-linux-x64.tar.gz /tmp/pi.tar.gz
RUN tar -xzf /tmp/pi.tar.gz --no-same-owner -C /opt

FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS pi-arm64
ADD --checksum=sha256:8a481b3a167f8442813e2263b1f6025a99480ac39b1d02f841b4627a8b2aaaba \
    https://github.com/earendil-works/pi/releases/download/v1.10.0/pi-linux-arm64.tar.gz /tmp/pi.tar.gz
RUN tar -xzf /tmp/pi.tar.gz --no-same-owner -C /opt

FROM pi-${TARGETARCH} AS pi

FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS lock
COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv
WORKDIR /workspace
# Reads the whole repository, so it runs again after every change. It has its own stage because
# COPY compares contents: what the builder installs from an equal list stays cached.
RUN --mount=type=bind,source=.,target=/workspace,readonly \
    uv export --locked --no-dev --package daimon-harness --extra data \
      --no-emit-workspace --no-header --no-annotate --output-file /requirements.txt >/dev/null

FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS builder
COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv
# Compiled here: a conversation's service user cannot write bytecode, so each start would.
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy
COPY --from=lock /requirements.txt /tmp/requirements.txt
# With the system's packages a tool's Python also reads what its `pip install` put in ~/.local.
RUN uv venv --system-site-packages /opt/venv && uv pip sync --python /opt/venv/bin/python \
    --require-hashes /tmp/requirements.txt && \
    /opt/venv/bin/python -c 'from azure.identity.aio import ManagedIdentityCredential; ManagedIdentityCredential()'
RUN --mount=type=bind,source=packages/mux,target=/src/mux,readonly \
    --mount=type=bind,source=apps/harness,target=/src/harness,readonly \
    uv build --wheel /src/mux --out-dir /tmp/wheels && \
    uv build --wheel /src/harness --out-dir /tmp/wheels && \
    uv pip install --python /opt/venv/bin/python --no-deps /tmp/wheels/*.whl

FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76
COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv
RUN apt-get update && apt-get install -y --no-install-recommends bash g++ git ripgrep tini \
        curl file jq poppler-utils procps unzip zip \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --no-create-home --uid 10000 harness \
    && useradd --no-create-home --uid 10001 agent \
    && install -d -o harness -g harness -m 711 /home/harness
# The base image ships the standard library without bytecode.
RUN python -m compileall -q -x 'site-packages|lib2to3' /usr/local/lib/python3.12
COPY --from=builder /opt/venv /opt/venv
COPY --from=codex /opt/codex/ /usr/local/bin/
COPY --chmod=644 apps/harness/licenses/codex-* /usr/local/share/licenses/codex/
COPY --from=pi /opt/pi /opt/pi
COPY --chmod=644 apps/harness/licenses/pi/LICENSE /usr/local/share/licenses/pi/LICENSE
RUN ln -s /opt/pi/pi /usr/local/bin/pi \
    && printf '#!/bin/sh\nexec /opt/venv/bin/python -m pip "$@"\n' > /opt/venv/bin/pip \
    && chmod 755 /opt/venv/bin/pip && ln -s pip /opt/venv/bin/pip3
# The harness itself reads no user packages; a command's environment leaves this out.
ENV PATH="/opt/venv/bin:$PATH" HOME="/home/harness" PYTHONUNBUFFERED=1 PYTHONNOUSERSITE=1
ARG HARNESS_VERSION=development
ENV HARNESS_VERSION=$HARNESS_VERSION
WORKDIR /home/harness
EXPOSE 8088
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["python", "-m", "daimon_harness"]
