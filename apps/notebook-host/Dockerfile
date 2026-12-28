# Stripped-env notebook host. NO Anthropic key, NO DB creds, NO Discord token
# bake into this image. The only secret is DAIMON_NOTEBOOK__ADMIN_SECRET,
# supplied at runtime via `fly secrets set` or an equivalent mechanism.

FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS lock
COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv
WORKDIR /workspace
# Reads the whole repository, so it runs again after every change. It has its own stage because
# COPY compares contents: what the builder installs from an equal list stays cached.
RUN --mount=type=bind,source=.,target=/workspace,readonly \
    uv export --locked --no-dev --package notebook-host --extra ds --extra pymc \
      --no-emit-workspace --no-header --no-annotate \
      --output-file /requirements.txt >/dev/null

FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76 AS builder

COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /usr/local/bin/uv
ENV UV_LINK_MODE=copy
COPY --from=lock /requirements.txt /tmp/notebook-host-requirements.txt

RUN uv venv /opt/notebook-host && \
    uv pip sync --python /opt/notebook-host/bin/python --require-hashes \
      /tmp/notebook-host-requirements.txt

RUN --mount=type=bind,source=apps/notebook-host,target=/src,readonly \
    uv build --wheel /src --out-dir /tmp/wheels && \
    uv pip install --python /opt/notebook-host/bin/python --no-deps /tmp/wheels/*.whl

# Check the installed closure against the exact lock export.
COPY scripts/check_report_host_lock.py /tmp/check_report_host_lock.py
COPY apps/notebook-host/pyproject.toml /tmp/notebook-host-pyproject.toml
RUN uv venv /tmp/checker && \
    uv pip install --python /tmp/checker/bin/python packaging && \
    /tmp/checker/bin/python /tmp/check_report_host_lock.py \
      /tmp/notebook-host-requirements.txt /opt/notebook-host/bin/python \
      /tmp/notebook-host-pyproject.toml
COPY scripts/check_notebook_host_image.py /tmp/check_notebook_host_image.py

FROM mirror.gcr.io/library/python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
 && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.9.11@sha256:5aa820129de0a600924f166aec9cb51613b15b68f1dcd2a02f31a500d2ede568 /uv /uvx /usr/local/bin/
COPY --from=builder /opt/notebook-host /opt/notebook-host
ENV PATH="/opt/notebook-host/bin:$PATH"

RUN mkdir -p /data/notebooks
ENV DAIMON_NOTEBOOK__DATA_DIR=/data/notebooks

# Exercise the image that ships: imports, uv for declared packages, and an
# ordinary notebook's export and start. The script stays in the builder.
RUN --network=none \
    --mount=type=bind,from=builder,source=/tmp/check_notebook_host_image.py,target=/tmp/check_notebook_host_image.py,readonly \
    /opt/notebook-host/bin/python -c "import notebook_host.main" && \
    uv --version && \
    /opt/notebook-host/bin/python /tmp/check_notebook_host_image.py

EXPOSE 8001

CMD ["/opt/notebook-host/bin/python", "-m", "notebook_host"]
