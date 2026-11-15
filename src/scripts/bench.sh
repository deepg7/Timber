#!/usr/bin/env bash
# bench.sh runs benchmark B1: publish throughput and latency on 1, 3 and 5
# brokers, with 100 B, 1 KB and 10 KB records. Every broker-to-broker
# message gets 0.5 ms of extra delay, standing in for the network between
# machines. Publishers go as fast as they can. It prints CSV: a header,
# then one row per run.
#
#   bench.sh [duration]   measure each run for duration (default 30s)
#
# It uses cluster.sh, so it takes over $TIMBER_ROOT (default /tmp/timber)
# and ports 7000-7004, and stops the cluster when done.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
root=${TIMBER_ROOT:-/tmp/timber}
duration=${1:-30s}

for n in 1 3 5; do
	"$scripts/cluster.sh" start "$n" >/dev/null
	((n == 1)) && "$root/bin/bench" -header

	peers="" rules=""
	for ((i = 0; i < n; i++)); do
		peers+="${peers:+,}127.0.0.1:$((7000 + i))"
		for ((j = 0; j < n; j++)); do
			((i == j)) || rules+="${rules:+,}\"b$i->b$j\":{\"delay\":\"500us\"}"
		done
	done
	echo "{$rules}" >"$root/rules.json"
	sleep 0.3 # brokers reread the rules file every 100 ms

	for size in 100 1024 10240; do
		"$root/bin/bench" -b "$peers" -size "$size" -rate 0 -duration "$duration"
	done
done
"$scripts/cluster.sh" stop
