#!/usr/bin/env bash
# On the notebook VM, as root (on_vm.sh): fetch its secrets and compose assets, and recreate
# its services when their image or settings changed.
# Reads ASSETS (bucket), IMAGES_CHANGED, and what compose.notebook.yml interpolates.
set -euo pipefail
export NOTEBOOK_IMAGE NOTEBOOK_DOMAIN REPORT_IMAGE REPORT_DOMAIN REPORT_MCP_URL
export NOTEBOOK_PUBLIC_URL_BASE="https://$NOTEBOOK_DOMAIN" REPORT_PUBLIC_URL_BASE="https://$REPORT_DOMAIN"
export DOCKER_CONFIG=/root/.docker # has the Artifact Registry login
cd /etc/daimon
compose() { docker compose -f compose.notebook.yml "$@"; }
config() { cat daimon.env compose.notebook.yml Caddyfile 2> /dev/null | sha256sum || true; }
caddyfile() { sha256sum Caddyfile 2> /dev/null || true; }

before=$(config) caddyfile_before=$(caddyfile)
# A secret it may not read fails the deploy: settings we cannot assemble must not read green.
gcloud storage cp "$ASSETS/daimon-refresh-env" /usr/local/bin/daimon-refresh-env
chmod 755 /usr/local/bin/daimon-refresh-env
/usr/local/bin/daimon-refresh-env
gcloud storage cp "$ASSETS/compose.notebook.yml" compose.notebook.yml
gcloud storage cp "$ASSETS/Caddyfile" Caddyfile
if [ "$IMAGES_CHANGED" != true ] && [ "$(config)" = "$before" ]; then
  echo "notebook config unchanged: nothing to recreate"
  exit 0
fi
compose pull
# Recreating is what makes a container read a new env file; a restart does not.
compose up -d --remove-orphans
# Caddy reads its config only at start, and `up -d` does not recreate it for a changed
# bind-mounted file. A bad Caddyfile exits at start.
if [ "$(caddyfile)" != "$caddyfile_before" ]; then
  compose restart caddy
  sleep 5
  if [ "$(docker inspect --format '{{.State.Running}}' daimon-caddy-1)" != true ]; then
    echo "caddy not running after its config changed" >&2
    exit 1
  fi
fi
# `up -d` does not fail on a crash loop: the report host must come up and stay up.
for i in $(seq 1 20); do
  sleep 6
  state=$(docker inspect --format '{{.State.Running}} {{.RestartCount}}' daimon-report-host-1)
  if [ "$state" = "true 0" ] && docker exec daimon-report-host-1 python -c \
    'import urllib.request; urllib.request.urlopen("http://localhost:8002/health", timeout=3)' 2> /dev/null; then
    echo "report host healthy (attempt $i)"
    # Each deploy leaves an old image behind, and a full disk breaks SSH.
    docker image prune -af || true
    exit 0
  fi
done
echo "report host not healthy after 120s (running, restarts: $state)" >&2
exit 1
