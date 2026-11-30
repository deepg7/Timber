#!/usr/bin/env bash
# demo.sh builds and starts the whole demo — the cluster with its
# controller, the shop services, and a checkout streaming orders — then
# exits and leaves it running. Everything else is driven from the
# dashboard: crash/restart for the leader and every service, stop stream
# & drain, the analytics ledger, and the cluster tools.
# The dashboard is at http://localhost:8080 throughout, the final check
# passes only if every order was charged exactly once and shipped exactly
# once, and the stack stays up when the script ends - nothing times out
# and nothing is killed behind your back (demo-stop.sh stops it).
#
#   demo.sh [rate]     orders per second (default 2)
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
root=${TIMBER_ROOT:-/tmp/timber}
rate=${1:-1}
web=$scripts/../cmd/shop/web
state=$root/shop
# Process logs land in the repo's demo/logs, handy during the presentation.
export TIMBER_LOG_DIR="$(cd "$scripts/../.." && pwd)/demo/logs"
mkdir -p "$TIMBER_LOG_DIR"
rm -f "$TIMBER_LOG_DIR"/*.out
mkdir -p "$state"

# An orphaned run's services would interleave with this one's — two
# checkouts streaming, two payers charging — so kill any first.
pkill -f "bin/shop -role" >/dev/null 2>&1 || true
sleep 0.3

peers=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
# The stack is left running when this script ends — stop it with
# demo-stop.sh. Nothing here tears anything down.
trap 'exit 130' INT

(cd "$scripts/.." && go build -o "$root/bin" ./cmd/shop) || exit 1
# The dashboard is built from source on every start, so the page always
# matches this checkout; the first run installs its packages.
if [ ! -d "$web/node_modules" ]; then
	echo "== first run: installing the dashboard's packages"
	(cd "$web" && npm install) || exit 1
fi
(cd "$web" && npm run build) || exit 1

start() { # start <role> [flags...]
	local role=$1
	shift
	nohup "$root/bin/shop" -role "$role" -brokers "$peers" "$@" \
		>>"$TIMBER_LOG_DIR/$role.out" 2>&1 &
	echo $! >"$root/shop-$role.pid"
}

echo "== starting the cluster and the services (dashboard: http://localhost:8080)"
"$scripts/cluster.sh" start 3 >/dev/null
sleep 1
start payment -state "$state"
start shipping -state "$state"
start email -state "$state"
start dashboard -addr :8080 -web "$web/dist" -state "$state" -scripts "$scripts" -rate "$rate"
sleep 1
start checkout -rate "$rate"

echo "== streaming $rate orders/s - drive the rest from the dashboard:
==   crash/restart buttons, Stop stream & drain, Analytics, Cluster
==   stop everything with: scripts/demo-stop.sh"
echo
echo "== stack left running: dashboard http://localhost:8080"
echo "==   stop it with: scripts/demo-stop.sh"
