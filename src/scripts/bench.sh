#!/usr/bin/env bash
# bench.sh runs the benchmark sweeps: the replication benchmark over 1, 3
# and 5 brokers with 100 B, 1 KB and 10 KB records (every broker-to-broker
# message gets 0.5 ms of delay, standing in for the network), its slowed
# series on 3 brokers with one follower's links delayed 5 ms per message,
# and the publisher sweep of 1 to 16 publishers at the reference load with
# delivery latency. It prints CSV: a header, then one
# row per run.
#
#   bench.sh [duration]   measure each run for duration (default 30s)
#   RUNS=5 bench.sh       run every setting RUNS times (for across-run medians)
#
# It uses cluster.sh, so it takes over $TIMBER_ROOT (default /tmp/timber)
# and ports 7000-7004, and stops the cluster on exit — a failed run
# included, so it never leaves a cluster behind.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
root=${TIMBER_ROOT=/tmp/timber}
duration=${1:-30s}
runs=${RUNS:-1}

stop_cluster() { "$scripts/cluster.sh" stop; }
trap stop_cluster EXIT
trap 'exit 130' INT

# cluster.sh builds bench only when it starts a cluster, so the header
# comes from the source.
(cd "$scripts/.." && go run ./cmd/bench -header)

for n in 1 3 5; do
	"$scripts/cluster.sh" start "$n" >/dev/null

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
		for ((r = 1; r <= runs; r++)); do
			"$root/bin/bench" -b "$peers" -size "$size" -rate 0 -duration "$duration" -series base
		done
	done

	# The slowed series: follower 1's links get 5 ms per message, so
	# publish latency should follow the faster followers, not the slow one.
	if ((n == 3)); then
		echo "{$rules},\"b0->b1\":{\"delay\":\"5ms\"},\"b1->b0\":{\"delay\":\"5ms\"}" >"$root/rules.json"
		sleep 0.3
		for size in 100 1024 10240; do
			for ((r = 1; r <= runs; r++)); do
				"$root/bin/bench" -b "$peers" -size "$size" -rate 0 -duration "$duration" -series slowed
			done
		done
	fi

	"$scripts/cluster.sh" stop
done

# The publisher sweep: 1 to 16 publishers at the reference load (3
# brokers, 1 KB records, 100 records/s in total), with a waiting reader
# measuring delivery latency, the number the delivery-time limit bounds.
"$scripts/cluster.sh" start 3 >/dev/null
peers=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
echo '{"b0->b1":{"delay":"500us"},"b1->b0":{"delay":"500us"},"b0->b2":{"delay":"500us"},"b2->b0":{"delay":"500us"},"b1->b2":{"delay":"500us"},"b2->b1":{"delay":"500us"}}' >"$root/rules.json"
sleep 0.3
for pubs in 1 2 4 8 16; do
	for ((r = 1; r <= runs; r++)); do
		"$root/bin/bench" -b "$peers" -publishers "$pubs" -size 1024 -rate 100 -duration "$duration" -delivery -series publishers
	done
done
