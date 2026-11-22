#!/usr/bin/env bash
# demo.sh runs the shop demo: a 3-broker Timber cluster, the shop backend
# (which streams orders at a steady rate), and the React dashboard at
# http://localhost:8080. It stops the cluster on exit.
#
#   demo.sh [rate]     orders per second (default 2)
#
# The crash beat: with the dashboard open, run
#   cluster.sh kill 0 && cluster.sh restart 0
# in another terminal. Until broker take-over lands, this pauses orders
# and resumes on the restarted leader; once PR 21 merges, it becomes the
# failover-to-a-new-leader moment.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
root=${TIMBER_ROOT:-/tmp/timber}
rate=${1:-2}
web=$scripts/../cmd/shop/web

stop_cluster() { "$scripts/cluster.sh" stop; }
trap stop_cluster EXIT
trap 'exit 130' INT

# Build the backend; build the dashboard if it has not been built yet.
(cd "$scripts/.." && go build -o "$root/bin" ./cmd/shop)
if [ ! -f "$web/dist/index.html" ]; then
	echo "dashboard not built; run: (cd $web && npm install && npm run build)" >&2
	exit 1
fi

"$scripts/cluster.sh" start 3 >/dev/null
echo "cluster up; dashboard at http://localhost:8080 (ctrl-c stops the cluster)"

"$root/bin/shop" \
	-brokers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 \
	-web "$web/dist" \
	-rate "$rate" \
	-state "$root/shop"
