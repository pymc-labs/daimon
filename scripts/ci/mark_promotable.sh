#!/usr/bin/env bash
# Give this commit's tested staging images the full-SHA tags. promote.yml trusts those tags
# and nothing else, and nothing else writes them. daimon goes last, so its tag means all.
# Usage: mark_promotable.sh <registry>/<package>@<digest> ...    Reads SHA and the registry's names.
set -euo pipefail

lookup() {
  gcloud artifacts tags list --package="$1" --repository="$REPO" \
    --location="$REGION" --project="$PROJECT_ID" \
    --filter="name=\"projects/$PROJECT_ID/locations/$REGION/repositories/$REPO/packages/$1/tags/$SHA\"" \
    --limit=1 --format='value(version)'
}

for image in "$@"; do
  package="${image%@*}" expected="${image##*@}"
  package="${package##*/}"
  [[ "$expected" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "No digest for $package" >&2; exit 1; }
  current=$(lookup "$package")
  if [ -z "$current" ]; then
    # Create refuses an existing tag, so a run at the same moment cannot be overwritten;
    # the lookup after it decides.
    gcloud artifacts tags create "$SHA" --package="$package" --version="$expected" \
      --repository="$REPO" --location="$REGION" --project="$PROJECT_ID" --quiet || true
    current=$(lookup "$package")
  fi
  [ "$current" = "$expected" ] || {
    echo "$package:$SHA points to ${current:-nothing}, expected $expected" >&2
    exit 1
  }
  echo "$package:$SHA is $expected"
done
