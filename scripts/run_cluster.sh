#!/bin/bash
# Run a skill command against one Redshift server, from that server's directory, optionally on one wave's objects.
# usage: run_cluster.sh <cluster> [--wave N | --upto N] -- <command> [args...]
#   --wave N  MANIFEST = waves/N/<cluster>.json      (objects first migrated in wave N: unload, load, Lakebridge, cross-check)
#   --upto N  MANIFEST = waves/N/<cluster>.cum.json  (waves 1..N: convert, so earlier waves' objects stay resolvable)
# Example: run_cluster.sh finance --wave 2 -- python $SK/phase4_unload.py
set -euo pipefail
CL=$1; shift; MAN=
case "${1:-}" in --wave) MAN="$MIG_DIR/waves/$2/$CL.json"; shift 2;; --upto) MAN="$MIG_DIR/waves/$2/$CL.cum.json"; shift 2;; esac
[ "${1:-}" = "--" ] && shift
source "$(dirname "$0")/cluster_env.sh" "$CL"
[ -n "$MAN" ] && { [ -f "$MAN" ] || { echo "no $MAN (run wave_manifest.py)"; exit 2; }; export MANIFEST="$MAN"; }
cd "$CLUSTER_DIR" && exec "$@"
