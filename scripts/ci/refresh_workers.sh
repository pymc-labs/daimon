#!/usr/bin/env bash
# Put a daimon image on the worker VM, with the settings and compose files of the assets bucket.
# deploy.yml sends this script over SSH and runs it as root:
#
#   DAIMON_IMAGE=<name@sha256:...> ASSETS=<gs://...> refresh_workers.sh
#
# The new release loads beside the old one, then waits for the line `go` on standard input.
# The old one stops only after that; without `go` it stays and the new one is removed.
set -euo pipefail
# Kept apart: a command below must not swallow the `go`.
exec 3<&0 </dev/null
# Root's own: the boot script signs in to the image registry there.
export DOCKER_CONFIG=/root/.docker
cd /etc/daimon

docker pull --quiet "$DAIMON_IMAGE" &
pull=$!
assets=$(mktemp -d)
gcloud storage cp "$ASSETS/daimon-refresh-env" "$ASSETS/compose.worker*.yml" "$assets/"
install -m 755 "$assets/daimon-refresh-env" /usr/local/bin/
daimon-refresh-env
wait "$pull"

# The label names the compose file an image is made for. Images from before it have none.
COMPOSE_FILE=$(docker image inspect -f '{{index .Config.Labels "daimon.compose"}}' "$DAIMON_IMAGE")
COMPOSE_FILE=${COMPOSE_FILE:-compose.worker.yml}
if [ ! -e "$assets/$COMPOSE_FILE" ]; then
  echo "::warning::$COMPOSE_FILE is not in the assets bucket: one container per service, as before"
  COMPOSE_FILE=compose.worker.yml
fi
export DAIMON_IMAGE COMPOSE_FILE
cp "$assets/$COMPOSE_FILE" .
rm -r "$assets"

workers() { docker ps --filter label=com.docker.compose.service=workers "$@"; }
# Compose keeps the container with the lowest number: the one that serves.
keep_old() { docker compose up -d --no-deps --no-recreate --scale workers=1 workers; }

# What a plain `docker compose` here uses from now on. The last line changes with every
# setting, those in the env files included.
release="COMPOSE_FILE=$COMPOSE_FILE
DAIMON_IMAGE=$DAIMON_IMAGE
# $(docker compose config | sha256sum)"
result="handed over"
# Side by side needs a running release that takes the same locks. A broken one is replaced
# instead, so that a release that keeps crashing cannot block its fix.
if [ "$COMPOSE_FILE" = compose.workers.yml ] && [ -n "$(workers -q --filter health=healthy)" ]; then
  if [ "$release" = "$(cat .env 2>/dev/null)" ]; then
    result=unchanged
  else
    keep_old # a deploy that was cut off can leave a second one waiting
    trap keep_old EXIT
    if ! docker compose up -d --wait --wait-timeout 90 --no-deps --no-recreate --scale workers=2 workers; then
      # Only what did not load: the old one's lines are about conversations.
      workers -q --filter health=starting --filter health=unhealthy | xargs -r -n1 docker logs --tail 50 >&2
      echo "the new release did not load; the old one keeps running" >&2
      exit 1
    fi
  fi
fi

word=
read -r -t 300 -u 3 word || true
if [ "$word" != go ]; then
  echo "no go: the old release keeps running" >&2
  exit 1
fi
trap - EXIT
printf '%s\n' "$release" >.env
# Longer than the 90 s a service gets to finish its replies.
move() { docker compose up -d --remove-orphans --timeout 95 "$@"; }

if [ "$COMPOSE_FILE" = compose.workers.yml ]; then
  # Alone, and the rest once they answer: starting everything at once doubles the gap.
  move --no-deps workers
  urls=$(workers --format '{{.Label "daimon.health-urls"}}')
  for url in ${urls:?the workers container names no health URLs}; do
    if ! curl -fs -o /dev/null --max-time 5 --retry 60 --retry-delay 1 --retry-all-errors --retry-max-time 60 "$url"; then
      echo "$url does not answer" >&2
      exit 1
    fi
  done
  move
else
  move
  # This file has no health checks, so `up` does not see a service that crashes. The slowest
  # one loads for four minutes. Web exits 0 where it is not configured.
  for probe in slack:8083/ web:8780/healthz; do
    service=${probe%%:*}
    get="import urllib.request; urllib.request.urlopen('http://localhost:${probe#*:}', timeout=5)"
    for try in $(seq 90); do
      docker compose exec -T "$service" python -c "$get" 2>/dev/null && break
      [ "$(docker compose ps -a --format '{{.State}} {{.ExitCode}}' "$service")" != "exited 0" ] || break
      [ "$try" != 90 ] || { echo "$service does not answer" >&2; exit 1; }
      sleep 5
    done
  done
fi
# Each release leaves about 1 GB behind, and a full disk breaks the next SSH sign-in.
docker image prune -af >/dev/null || true
echo "workers: $result"
