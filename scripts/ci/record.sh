#!/usr/bin/env bash
# Record what a VM runs in its metadata, in one write, and read it back. The VM boots the
# recorded images, and the next deploy plans against the recorded commit.
# Usage: record.sh <vm> <key>=<value> ...
set -euo pipefail
vm=$1
shift

recorded() {
  local pair
  for pair in "$@"; do
    # extract() reads one key; no other key reaches the log.
    [ "$(gcloud compute instances describe "$vm" --zone "$ZONE" \
      --format="value(metadata.items.extract(${pair%%=*}).flatten())")" = "${pair#*=}" ] || return 1
  done
}

metadata=$(IFS=,; echo "$*")
for _ in 1 2 3; do
  # add-metadata keeps every other key. It fails on a write at the same time: try again.
  if gcloud compute instances add-metadata "$vm" --zone "$ZONE" --metadata "$metadata" \
    && recorded "$@"; then
    printf "$vm %s\n" "$@"
    exit 0
  fi
  sleep 5
done
echo "Could not record $metadata on $vm" >&2
exit 1
