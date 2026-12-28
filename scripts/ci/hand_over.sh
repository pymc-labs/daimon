#!/usr/bin/env bash
# Update MCP and the worker VM side by side. The VM loads the new release beside the old one
# and takes over only when MCP answers: a failed MCP update closes the pipe without `go`,
# and refresh_workers.sh keeps the old release.
# Reads UPDATE_MCP and DAIMON_IMAGE; writes workers=handed over|unchanged|stopped and at=<epoch>.
set -euo pipefail
cd "$(dirname "$0")"

# Called in a condition, where `set -e` is off: every step says what a failure does.
mcp_answers() {
  [ "$UPDATE_MCP" = true ] || return 0
  gcloud run services update "$REPO-mcp" --region "$REGION" --image "$DAIMON_IMAGE" || return 1
  local url
  url=$(gcloud run services describe "$REPO-mcp" --region "$REGION" \
    --format='value(status.url)') || return 1
  # Google answers /healthz itself on run.app domains; /readyz also checks the database.
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if curl -sfI "$url/readyz" > /dev/null; then return 0; fi
    sleep 6
  done
  echo "mcp did not become healthy" >&2
  return 1
}

status=$(gcloud compute instances describe "$REPO-workers" --zone "$ZONE" --format='value(status)')
if [ "$status" != RUNNING ]; then
  echo "::notice::The workers VM is $status; its containers are not refreshed."
  mcp_answers
  echo "workers=stopped" >> "$GITHUB_OUTPUT"
  exit 0
fi

log=$(mktemp)
{ mcp_answers >&2 && echo go; } \
  | ./on_vm.sh "$REPO-workers" refresh_workers.sh \
    "DAIMON_IMAGE=$DAIMON_IMAGE" "ASSETS=gs://$REPO-assets" \
  | tee "$log"
result=$(tail -n 1 "$log")
case "$result" in
  "workers: handed over" | "workers: unchanged") ;;
  *) echo "refresh_workers.sh ended with '$result'" >&2; exit 1 ;;
esac
printf '%s\n' "workers=${result#workers: }" "at=$(date +%s)" >> "$GITHUB_OUTPUT"
