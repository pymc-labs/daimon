#!/usr/bin/env bash
# Run one of these scripts as root on a VM; standard input is passed on.
# Usage: on_vm.sh <vm> <script> [NAME=value ...]    Reads ZONE.
set -euo pipefail
vm=$1 script=$2
shift 2
command=$(python3 -c 'import shlex, sys
print(shlex.join(["sudo", *sys.argv[2:], "bash", "-c", open(sys.argv[1]).read()]))' "$script" "$@")
# --quiet: a question of gcloud's would take its answer from the script's input.
exec gcloud compute ssh "$vm" --zone "$ZONE" --tunnel-through-iap --quiet --command "$command"
