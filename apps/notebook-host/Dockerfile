# Stripped-env notebook host. NO Anthropic key, NO DB creds, NO Discord token
# bake into this image. The only secret is DAIMON_NOTEBOOK__ADMIN_SECRET,
# supplied at runtime via `fly secrets set` or an equivalent mechanism.

FROM mirror.gcr.io/library/python:3.12-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.9.11 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy
WORKDIR /workspace

RUN --mount=type=bind,source=.,target=/workspace,readonly \
    uv export --locked --no-dev --package notebook-host --extra ds --extra pymc \
      --no-emit-workspace --no-header --no-annotate \
      --output-file /tmp/notebook-host-requirements.txt >/dev/null

RUN uv venv /opt/notebook-host && \
    uv pip sync --python /opt/notebook-host/bin/python --require-hashes \
      /tmp/notebook-host-requirements.txt

RUN --mount=type=bind,source=apps/notebook-host,target=/src,readonly \
    uv build --wheel /src --out-dir /tmp/wheels && \
    uv pip install --python /opt/notebook-host/bin/python --no-deps /tmp/wheels/*.whl

FROM mirror.gcr.io/library/python:3.12-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.9.11 /uv /uvx /usr/local/bin/
COPY --from=builder /opt/notebook-host /opt/notebook-host
ENV PATH="/opt/notebook-host/bin:$PATH"

RUN mkdir -p /data/notebooks
ENV DAIMON_NOTEBOOK__DATA_DIR=/data/notebooks

EXPOSE 8001

CMD ["/opt/notebook-host/bin/python", "-m", "notebook_host"]
