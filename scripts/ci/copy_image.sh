#!/usr/bin/env bash
# Copy one soaked image into this registry under the commit's tag, and check it is served.
# Usage: copy_image.sh <registry>/<package>@<digest>
set -euo pipefail
ref=$1
crane copy "$SOURCE_REGISTRY/${ref#"$REGISTRY/"}" "${ref%@*}:$SHA"
served=$(gcloud artifacts docker images describe "$ref" --format='value(image_summary.digest)')
[ "$served" = "${ref##*@}" ] || { echo "$ref is not served" >&2; exit 1; }
