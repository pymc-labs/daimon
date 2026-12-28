# ---------------------------------------------------------------------------
# Stage 0: manifest — the files that decide what gets installed
# ---------------------------------------------------------------------------
# The root pyproject without its tool tables, and each package's pyproject. Ruff,
# pyright, import-linter and pytest settings and the code change far more often than
# dependencies. COPY keys on content, so the stages below stay cached across those edits.
FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS manifest
COPY pyproject.toml /src/pyproject.toml
RUN awk '/^\[/ { keep = /^\[(project|dependency-groups|tool\.uv)[].]/ } keep' \
    /src/pyproject.toml > /pyproject.toml
# hatchling writes an editable install's path file only when the package folder holds a
# file, so each package also gets its first __init__.py, empty; the code layer replaces it.
RUN --mount=type=bind,source=packages,target=/src/packages \
    cd /src && for p in $(find packages -maxdepth 3 -name pyproject.toml -exec dirname {} \;); do \
        install -D -m 644 "$p/pyproject.toml" "/out/$p/pyproject.toml"; \
        install -D -m 644 /dev/null "/out/$(find "$p" -name __init__.py | LC_ALL=C sort | head -1)"; \
    done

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
# Stage 2: base — everything that is not our code
# ---------------------------------------------------------------------------
# Changes only with the Python image, uv.lock, the dependency tables, web/ or a
# package's pyproject, so a release that only edits code leaves these layers as
# they are, in the cache and in the registry.
FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS base

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/app/.venv/bin:$PATH"

# Non-root runtime user
RUN useradd --uid 1000 --create-home daimon

# Where docker/services.py takes its locks; a volume mounted here starts with this owner.
RUN install -d -o daimon /var/lib/daimon/locks

# The runtime cannot write bytecode (PYTHONDONTWRITEBYTECODE, and /usr/local is root's),
# and the image ships none for the standard library: compiled here, not on every start.
RUN python -m compileall -q -j 0 -x site-packages /usr/local/lib/python3.12

COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv

WORKDIR /app

# The dependency venv is its own layer (~490MB).
COPY --from=builder --chown=daimon:daimon /app/.venv ./.venv

# Install the workspace packages (editable, pure Python) into the venv. The code
# arrives in a later stage; the editable install only points at its folders.
COPY --from=manifest --chown=daimon:daimon /pyproject.toml ./pyproject.toml
COPY --from=manifest --chown=daimon:daimon /out/packages ./packages
USER daimon
RUN --mount=type=bind,from=builder,source=/app/uv.lock,target=/app/uv.lock \
    UV_LINK_MODE=copy uv sync --frozen --no-dev --extra billing --extra gemini --no-cache

# The web adapter's single-page app, built once to static files.
COPY --from=web --chown=daimon:daimon /web/dist ./packages/adapters/web/daimon/adapters/web/static/

# ---------------------------------------------------------------------------
# Stage 3: runtime — base plus our code
# ---------------------------------------------------------------------------
# Reads nothing from builder or web: a COPY or mount from a stage makes the cache
# fetch that whole stage, even when it did not change.
FROM base

COPY --chown=daimon:daimon alembic.ini ./
# Entrypoint script (runs `daimon defaults apply` then exec's command)
COPY --chown=daimon:daimon --chmod=755 docker/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY --chown=daimon:daimon pyproject.toml ./pyproject.toml
COPY --chown=daimon:daimon defaults/ ./defaults/
COPY --chown=daimon:daimon packages/ ./packages/

# The bytecode (the runtime cannot write it). First, so the programs below start from it.
RUN python -m compileall -q -j 0 packages

# Read by the `self_knowledge` tools, with packages/ (DAIMON_SELF_KNOWLEDGE__*). After the
# code layers: a docs edit rebuilds nothing before it.
COPY --chown=daimon:daimon docs/ ./docs/
COPY --chown=daimon:daimon assets/daimon-face.png ./assets/daimon-face.png

# Two checks that the base and the code fit: a provider SDK missing from the venv fails
# here, not after deploy. Beside them the generated reference pages, which the
# self_knowledge tools serve too and which are never committed. These are independent;
# the llms.txt index reads the pages. A failure names its program.
RUN --mount=type=bind,from=generators,source=/scripts,target=/app/scripts \
    --mount=type=bind,from=generators,source=/apps,target=/app/apps \
    --mount=type=bind,from=generators,source=/mkdocs.yml,target=/app/mkdocs.yml \
    set -eu; \
    failed=0; pids=""; \
    start() { name="$1"; shift; python "$@" & pids="$pids $!:$name"; }; \
    start openai-sdk -c "import openai; from daimon.core.turn.runtimes import hosted_backend; assert hosted_backend('openai.persistent_workspace')"; \
    start gemini-sdk -c "import google.genai"; \
    for g in config_reference feature_reference mcp_tool_catalogue; do \
        start "generate_$g" "scripts/generate_$g.py"; \
    done; \
    for entry in $pids; do \
        wait "${entry%%:*}" || { echo "failed: ${entry#*:}" >&2; failed=1; }; \
    done; \
    [ "$failed" = 0 ]; \
    python scripts/generate_llms_txt.py

# The worker services run from one process (docker/services.py). The label names the compose
# file that does so; a deploy reads it.
COPY --chown=daimon:daimon docker/services.py ./docker/services.py
LABEL daimon.compose=compose.workers.yml

# The commit this image was built from; daimon logs it as `release`. Last, so a
# new commit does not invalidate the layers above.
ARG DAIMON_RELEASE=""
ENV DAIMON_RELEASE=${DAIMON_RELEASE}

ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
# No CMD — docker-compose services or fly.toml [processes] supply the command.
