#!/usr/bin/env bash
# demo-stop.sh stops the shop services and the cluster that demo.sh left
# running (KEEP=1), without deleting their logs or the saved positions.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
root=${TIMBER_ROOT:-/tmp/timber}

# By name, not just pid files: cluster.sh start wipes $root, which
# deletes the pid files of an orphaned run's services.
pkill -f "bin/shop -role" >/dev/null 2>&1 || true
for f in "$root"/shop-*.pid; do
	[ -e "$f" ] || continue
	kill "$(cat "$f")" >/dev/null 2>&1 || true
done
"$scripts/cluster.sh" stop
echo "shop and cluster stopped; logs and positions kept in $root"
