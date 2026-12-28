#!/usr/bin/env bash
# Choose the image a deploy uses for one package, and whether it must be built first.
# Usage: select_image.sh <package> <changed: true|false> <vm> <metadata key of the VM's image>
# Writes ref=<registry>/<package>[@<digest>|:<tag to build>] and build=true|false.
set -euo pipefail
package=$1 changed=$2 vm=$3 key=$4

choose() {
  printf '%s\n' "ref=$1" "build=$2" | tee -a "$GITHUB_OUTPUT"
  exit 0
}
served() { gcloud artifacts docker images describe "$1" --format=json > /dev/null; }

# A promote ships the exact image that soaked on staging.
if [ -n "${SOURCE_REGISTRY:-}" ]; then
  [[ "${DIGEST:-}" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "Malformed $package digest" >&2; exit 1; }
  choose "$REGISTRY/$package@$DIGEST" false
fi

# Staging already has a tested image of this commit after a rerun or a manual deploy.
# Artifact Registry answers 404 when the package was never pushed: only a missing tag then,
# if the repository itself is there.
if [ "$ENVIRONMENT" = staging ]; then
  error=$(mktemp)
  tags="projects/$PROJECT_ID/locations/$REGION/repositories/$REPO/packages/$package/tags"
  if ! current=$(gcloud artifacts tags list --package="$package" --repository="$REPO" \
    --location="$REGION" --project="$PROJECT_ID" --filter="name=\"$tags/$SHA\"" \
    --limit=1 --format='value(version)' 2> "$error"); then
    if ! { grep -Fq "/$tags" "$error" && grep -Fq '"code": 404' "$error" \
      && grep -Fq '"message": "Requested entity was not found."' "$error" \
      && grep -Fq '"status": "NOT_FOUND"' "$error" \
      && gcloud artifacts repositories describe "$REPO" --location="$REGION" \
        --project="$PROJECT_ID" --format='value(name)' > /dev/null; }; then
      cat "$error" >&2
      echo "Could not inspect the tested tag of $package" >&2
      exit 1
    fi
    current=""
  fi
  if [ -n "$current" ]; then
    [[ "$current" =~ ^sha256:[0-9a-f]{64}$ ]] \
      || { echo "Invalid tested digest for $package" >&2; exit 1; }
    served "$REGISTRY/$package@$current" \
      || { echo "The tested image of $package is not served" >&2; exit 1; }
    choose "$REGISTRY/$package@$current" false
  fi
fi

# Unchanged since the last deploy: the image the VM boots, unless it is gone.
if [ "$changed" != true ]; then
  ref=$(gcloud compute instances describe "$vm" --zone "$ZONE" \
    --format="value(metadata.items.extract($key).flatten())") || ref=""
  if [[ "$ref" =~ ^"$REGISTRY/$package@"sha256:[0-9a-f]{64}$ ]] && served "$ref"; then
    choose "$ref" false
  fi
  echo "::notice::No deployed image of $package to reuse; building it."
fi

# A run tag: only mark_promotable.sh writes the full-SHA tag that promote.yml trusts.
choose "$REGISTRY/$package:deploy-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT" true
