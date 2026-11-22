#!/usr/bin/env bash
# demo.sh runs the whole demo the proposal describes:
#   1. a steady stream of orders from the checkout role
#   2. the leader crashed mid-stream and restarted
#   3. the payment service crashed and restarted — it rebuilds its charged
#      set from payments, so nothing is charged twice
#   4. analytics replays payments from #0 and prints total revenue
# The dashboard is at http://localhost:8080 throughout, and the script's
# final check passes only if every order was charged exactly once and
# shipped exactly once.
#
#   demo.sh [rate]     orders per second (default 2)
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
root=${TIMBER_ROOT:-/tmp/timber}
rate=${1:-1}
web=$scripts/../cmd/shop/web
state=$root/shop
mkdir -p "$state"

# An orphaned run's services would interleave with this one's — two
# checkouts streaming, two payers charging — so kill any first.
pkill -f "bin/shop -role" >/dev/null 2>&1 || true
sleep 0.3

peers=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
keep=${KEEP:-0} # KEEP=1 leaves the cluster and services running after the demo
stop_all() {
	[ "$keep" = 1 ] && return
	for f in "$root"/shop-*.pid; do
		kill "$(cat "$f")" >/dev/null 2>&1 || true
	done
	# The pid files may be gone (cluster.sh start wipes $root); catch
	# survivors by name so nothing is left behind.
	pkill -f "bin/shop -role" >/dev/null 2>&1 || true
	"$scripts/cluster.sh" stop >/dev/null 2>&1 || true
}
trap stop_all EXIT
trap 'exit 130' INT

(cd "$scripts/.." && go build -o "$root/bin" ./cmd/shop) || exit 1
if [ ! -f "$web/dist/index.html" ]; then
	echo "dashboard not built; run: (cd $web && npm install && npm run build)" >&2
	exit 1
fi

start() { # start <role> [flags...]
	local role=$1
	shift
	nohup "$root/bin/shop" -role "$role" -brokers "$peers" "$@" \
		>>"$root/$role.out" 2>&1 &
	echo $! >"$root/shop-$role.pid"
}

echo "== starting the cluster and the services (dashboard: http://localhost:8080)"
"$scripts/cluster.sh" start 3 >/dev/null
sleep 1
start payment -state "$state"
start shipping -state "$state"
start email -state "$state"
start dashboard -addr :8080 -web "$web/dist" -state "$state" -scripts "$scripts"
sleep 1
start checkout -rate "$rate"

echo "== streaming $rate orders/s"
sleep 12

echo "== act 1: crash the leader mid-stream"
"$scripts/cluster.sh" kill 0
sleep 4
"$scripts/cluster.sh" restart 0
sleep 6

echo "== act 2: crash the payment service and restart it"
kill "$(cat "$root/shop-payment.pid")" 2>/dev/null || true
sleep 5 # orders pile up uncharged while payment is down
start payment -state "$state" # rebuilds its charged set from payments
sleep 8

echo "== act 3: stop the stream and let every stage drain"
kill "$(cat "$root/shop-checkout.pid")" >/dev/null 2>&1 || true
for i in $(seq 1 20); do
	stats=$(curl -s --max-time 1 localhost:8080/api/stats || true)
	case "$stats" in
		*'"orders":"'* ) ;; # not json, keep waiting
	esac
	if python3 -I -c "
import json,sys
s=json.loads('''$stats''')
sys.exit(0 if s['orders']==s['uniqueCharges']==s['shipments'] else 1)" 2>/dev/null; then
		break
	fi
	sleep 1
done

echo "== analytics replays payments from #0"
"$root/bin/shop" -role analytics -brokers "$peers"

echo "== final check"
python3 -I - "$stats" <<'PY'
import json, sys
s = json.loads(sys.argv[1])
ok = s["orders"] == s["uniqueCharges"] == s["shipments"]
print(f'dashboard: {s["orders"]} orders, {s["uniqueCharges"]} unique charges, '
      f'{s["shipments"]} shipments, revenue ${s["revenueCents"]/100:.2f}')
print("final check:", "PASS — every order charged and shipped exactly once" if ok
      else f'FAIL — orders {s["orders"]}, charges {s["uniqueCharges"]}, shipments {s["shipments"]}')
sys.exit(0 if ok else 1)
PY

if [ "$keep" = 1 ]; then
	echo
	echo "== stack left running: dashboard http://localhost:8080"
	echo "==   stop it with: scripts/demo-stop.sh"
fi
