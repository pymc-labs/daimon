#!/usr/bin/env bash
# On the harness VM, as root (on_vm.sh): fetch its secrets and compose file, and recreate the
# harness when its image or settings changed. Reads ASSETS (bucket) and HARNESS_IMAGE.
set -euo pipefail
export HARNESS_IMAGE
export DOCKER_CONFIG=/root/.docker # has the Artifact Registry login
# A first boot or a replaced VM may still be installing Docker and its registry login.
for i in $(seq 1 60); do
  [ "$(systemctl is-active google-startup-scripts || true)" = activating ] || break
  if [ "$i" = 60 ]; then
    echo "harness VM startup script still running after 10 minutes" >&2
    exit 1
  fi
  sleep 10
done
cd /etc/daimon
# The compose file reads its secrets from the env file, not from the container env.
compose() { docker compose --env-file daimon.env -f compose.harness.yml "$@"; }
config() { cat daimon.env compose.harness.yml 2> /dev/null | sha256sum || true; }

before=$(config)
gcloud storage cp "$ASSETS/daimon-refresh-env" /usr/local/bin/daimon-refresh-env
chmod 755 /usr/local/bin/daimon-refresh-env
/usr/local/bin/daimon-refresh-env
gcloud storage cp "$ASSETS/compose.harness.yml" compose.harness.yml
after=$(config)
# The first boot starts no harness, so compare with what runs, not with the plan.
running=$(for id in $(compose ps -q); do docker inspect --format '{{.Config.Image}}' "$id"; done)
allowed=0
if [ "$running" = "$HARNESS_IMAGE" ] && [ "$after" = "$before" ]; then
  # Still checked below: an earlier run may have failed after starting this one.
  echo "harness config unchanged: nothing to recreate"
  allowed=$(docker inspect --format '{{.RestartCount}}' "$(compose ps -q)")
elif [ "$after" = "$before" ]; then
  compose pull
  compose up -d --remove-orphans
else
  # Compose sees no change in an env file: recreate all the same.
  compose pull
  compose up -d --remove-orphans --force-recreate
fi
# Up, not restarted since, and ready to start conversations.
for i in $(seq 1 20); do
  sleep 6
  id=$(compose ps -a -q | head -n 1)
  state=$(docker inspect --format '{{.State.Running}} {{.RestartCount}}' "$id")
  if [ "$state" = "true $allowed" ] && docker exec "$id" python -c \
    'import urllib.request; urllib.request.urlopen("http://127.0.0.1:8088/readiness", timeout=3)' 2> /dev/null; then
    echo "harness healthy (attempt $i)"
    # Conversation containers keep the image they run on; the rest go.
    docker image prune -af || true
    exit 0
  fi
done
echo "harness not healthy after 120s (running, restarts: $state)" >&2
exit 1
