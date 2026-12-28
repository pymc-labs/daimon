#!/usr/bin/env bash
# Choose the harness image, as select_image.sh does. The harness VM is optional: without it,
# or for a commit from before the harness, this writes nothing and the deploy skips it.
# Usage: select_harness.sh <changed: true|false> <commit the deploy was planned against>
set -euo pipefail
changed=$1 base=$2 vm="$REPO-harness"

skip() { echo "::notice::$1; the harness VM is left as it is."; exit 0; }

git cat-file -e "$SHA:apps/harness/src/daimon_harness/pool.py" 2> /dev/null \
  || skip "This commit has no harness pool"
error=$(mktemp)
if ! status=$(gcloud compute instances describe "$vm" --zone "$ZONE" \
  --format='value(status)' 2> "$error"); then
  grep -q 'was not found' "$error" || { cat "$error" >&2; exit 1; }
  status=missing
fi
[ "$status" = RUNNING ] || skip "Harness VM $vm is $status"
# Staging tags a harness only where its VM ran.
[ -z "${SOURCE_REGISTRY:-}" ] || [ -n "${DIGEST:-}" ] || skip "No soaked harness image for this commit"

# A VM that missed a deploy (stopped at the time) is behind the plan's base.
if [ "$changed" != true ]; then
  took=$(gcloud compute instances describe "$vm" --zone "$ZONE" \
    --format='value(metadata.items.extract(deployed-sha).flatten())') || took=""
  [ -n "$base" ] && [ "$took" = "$base" ] || changed=true
fi
exec "$(dirname "$0")/select_image.sh" daimon-harness "$changed" "$vm" harness-image
