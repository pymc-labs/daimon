# ---------------------------------------------------------------------------
# Stage 0: manifest — the root pyproject without its tool tables
# ---------------------------------------------------------------------------
# Ruff, pyright, import-linter and pytest settings change far more often than
# dependencies. COPY keys on content, so dropping them here keeps the builder
# below cached across those edits.
FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS manifest
COPY pyproject.toml /src/pyproject.toml
RUN awk '/^\[/ { keep = /^\[(project|dependency-groups|tool\.uv)[].]/ } keep' \
    /src/pyproject.toml > /pyproject.toml

# ---------------------------------------------------------------------------
# Stage: web — the web adapter's single-page app, built once to static files
# ---------------------------------------------------------------------------
FROM mirror.gcr.io/library/node:24-slim@sha256:57701ab7c5e907b8a28c043c4ae5dad66156fc2016bc05602f07d688cf2c0202 AS web
WORKDIR /web
COPY web/package.json web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY web/ ./
RUN DAIMON_WEB_OUT=/web/dist npm run build

# ---------------------------------------------------------------------------
# Stage 1: builder — install build deps + compile third-party wheels
# ---------------------------------------------------------------------------
FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS builder

# PYTHONDONTWRITEBYTECODE stops the runtime caching .pyc files, so the image
# must ship them: without them every process start recompiles every module,
# about doubling import time.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv

WORKDIR /app

COPY --from=manifest /pyproject.toml ./
# World-readable: the runtime stage mounts uv.lock for its non-root sync.
COPY --chmod=644 uv.lock* ./

# Third-party dependencies only: nothing here reads the source tree, so the
# venv this stage produces changes only with uv.lock or the project's
# dependency tables.
RUN uv sync --frozen --no-dev --extra billing --extra gemini --no-install-workspace

# ---------------------------------------------------------------------------
# Stage: generators — what the runtime stage's non-root page build reads, made
# readable whatever umask the checkout was made with
# ---------------------------------------------------------------------------
FROM scratch AS generators
COPY --chmod=755 scripts/ /scripts/
COPY --chmod=755 apps/ /apps/
COPY --chmod=755 mkdocs.yml /mkdocs.yml

# ---------------------------------------------------------------------------
# Stage 2: runtime — slim image, no build tools
# ---------------------------------------------------------------------------
FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH"

# Non-root runtime user
RUN useradd --uid 1000 --create-home daimon

# uv installs the workspace packages at the end of this stage
COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv

WORKDIR /app

# The dependency venv is its own layer (~360MB) and stays byte-identical
# across source-only changes, so a host pulling a new image fetches only the
# small layers below it.
COPY --from=builder --chown=daimon:daimon /app/.venv ./.venv
COPY --chown=daimon:daimon pyproject.toml ./pyproject.toml

# App config + data
COPY --chown=daimon:daimon alembic.ini ./

# Entrypoint script (runs `daimon defaults apply` then exec's command)
COPY --chown=daimon:daimon docker/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

COPY --chown=daimon:daimon defaults/ ./defaults/
COPY --chown=daimon:daimon packages/ ./packages/
COPY --from=web --chown=daimon:daimon /web/dist ./packages/adapters/web/daimon/adapters/web/static/
# Read by the `self_knowledge` tools, with packages/ (DAIMON_SELF_KNOWLEDGE__*). After the
# code layers: a docs edit rebuilds nothing before it.
COPY --chown=daimon:daimon docs/ ./docs/
COPY --chown=daimon:daimon assets/daimon-face.png ./assets/daimon-face.png

USER daimon

# Install the workspace packages (editable, pure Python) into the venv above.
# uv.lock is mounted, not copied, so the image carries the same files as
# before the dependency split.
RUN --mount=type=bind,from=builder,source=/app/uv.lock,target=/app/uv.lock \
    UV_LINK_MODE=copy uv sync --frozen --no-dev --extra billing --extra gemini --no-cache \
    && python -c "import openai; from daimon.core.turn.runtimes import hosted_backend; assert hosted_backend('openai.persistent_workspace')" \
    && python -c "import google.genai" \
    && python -m compileall -q -j 0 packages

# The self_knowledge tools serve the generated reference pages too, which are
# never committed: build them, and the llms.txt index that describes them.
RUN --mount=type=bind,from=generators,source=/scripts,target=/app/scripts \
    --mount=type=bind,from=generators,source=/apps,target=/app/apps \
    --mount=type=bind,from=generators,source=/mkdocs.yml,target=/app/mkdocs.yml \
    python scripts/generate_config_reference.py \
    && python scripts/generate_feature_reference.py \
    && python scripts/generate_mcp_tool_catalogue.py \
    && python scripts/generate_llms_txt.py

# The commit this image was built from; daimon logs it as `release`. Last, so a
# new commit does not invalidate the layers above.
ARG DAIMON_RELEASE=""
ENV DAIMON_RELEASE=${DAIMON_RELEASE}

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
# No CMD — docker-compose services or fly.toml [processes] supply the command.
