#!/usr/bin/env bash
# Create this runner's SSH key and wait until the notebook and worker VMs accept it.
# One VM first: two first connections at once would race on creating the key.
# Usage: iap-ssh-key.sh <repo-name> <zone>
set -euo pipefail
repo_name=$1 zone=$2

connect() { gcloud compute ssh "$1" --zone "$zone" --tunnel-through-iap --command true < /dev/null; }

connect "$repo_name-notebook"
# gcloud waits for a new key to reach only the VM it connected to above.
status=$(gcloud compute instances describe "$repo_name-workers" \
  --zone "$zone" --format='value(status)')
[ "$status" = RUNNING ] || exit 0
for attempt in 1 2 3 4 5 6; do
  if connect "$repo_name-workers"; then exit 0; fi
  [ "$attempt" = 6 ] || sleep 10
done
echo "workers VM did not accept the SSH key" >&2
exit 1
