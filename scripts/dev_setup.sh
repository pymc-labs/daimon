#!/usr/bin/env bash
# `make dev-setup`: from a fresh clone to a machine that can run the tests. Safe to run again.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

missing=0
for tool in uv docker; do
  command -v "$tool" >/dev/null || { echo "Install $tool first (CONTRIBUTING.md, Tools you need)." >&2; missing=1; }
done
[ "$missing" -eq 0 ] || exit 1

if [ -e .env ] || [ -L .env ]; then
  echo "Kept your .env as it is."
else
  # Values for this machine only. The password matches the one scripts/setup-test-db.sh
  # and .env.example connect with; Postgres listens on 127.0.0.1 alone.
  secret=$(uv run --no-project python -c 'import secrets; print(secrets.token_hex(32))')
  # mktemp makes the file readable by its owner alone; .env appears only when it is complete.
  new=$(mktemp .env.new.XXXXXX)
  trap 'rm -f "$new"' EXIT
  sed -e 's|^# POSTGRES_PASSWORD=.*|POSTGRES_PASSWORD=daimon|' \
    -e "s|^# DAIMON_MCP__JWT_SECRET=.*|DAIMON_MCP__JWT_SECRET=$secret|" \
    -e 's|^# DAIMON_MCP__PUBLIC_URL=.*|DAIMON_MCP__PUBLIC_URL=http://localhost:8765/mcp|' \
    .env.example >"$new"
  mv "$new" .env
  echo "Wrote .env with values for this machine only."
fi

uv sync --all-extras --all-packages
docker compose up -d --wait postgres
uv run pre-commit install
echo 'Ready. Try: make test PYTEST_ARGS="-q packages/door"'
