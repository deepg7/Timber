#!/usr/bin/env bash
# replay.sh runs the replay benchmark on 3 brokers: 1, 2, 4, 8 and 16
# readers replay a topic of 100,000 1 KB records from the start, while 4
# publishers publish to another topic at the reference load (100 records/s
# in total). A run with no readers gives the publish latency without a
# replay. Every broker-to-broker message gets 0.5 ms of delay, as in
# bench.sh. It prints CSV and saves it to docs/data/replay-<time>.csv.
#
#   replay.sh                fill the topic unless it is filled, then measure
#   RUNS=3 replay.sh         run every setting RUNS times
#   RECORDS=10000 replay.sh  a smaller topic, for a quick try
#
# Filling the topic takes about 15 minutes, so the cluster lives in its own
# root, $TIMBER_ROOT (default /tmp/timber-replay), which bench.sh and the
# demo do not touch, and a later run reuses the filled logs. The cluster
# uses ports 7000-7002, so no other cluster may run at the same time.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
export TIMBER_ROOT=${TIMBER_ROOT:-/tmp/timber-replay}
root=$TIMBER_ROOT
records=${RECORDS:-100000}
runs=${RUNS:-1}
out=${OUT:-$(cd "$scripts/../.." && pwd)/docs/data/replay-$(date +%Y%m%d-%H%M%S).csv}
peers=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002

stop_cluster() { "$scripts/cluster.sh" stop; }
trap stop_cluster EXIT
trap 'exit 130' INT

# A topic filled with another record count is refilled from empty logs.
if [[ $(cat "$root/filled" 2>/dev/null) == "$records" ]]; then
	"$scripts/cluster.sh" resume >/dev/null
else
	"$scripts/cluster.sh" start 3 >/dev/null
fi
rules=""
for i in 0 1 2; do
	for j in 0 1 2; do
		((i == j)) || rules+="${rules:+,}\"b$i->b$j\":{\"delay\":\"500us\"}"
	done
done
echo "{$rules}" >"$root/rules.json"
sleep 0.3 # brokers reread the rules file every 100 ms

if [[ ! -f $root/filled ]]; then
	echo "filling the replay topic with $records records" >&2
	"$root/bin/bench" -b "$peers" -fill "$records" -publishers 16 -size 1024
	echo "$records" >"$root/filled"
fi

# Each row is appended to the file as soon as it is measured, so an
# interrupted sweep keeps what it measured.
mkdir -p "$(dirname "$out")"
"$root/bin/bench" -replay "$records" -header | tee "$out"
for readers in 0 1 2 4 8 16; do
	for ((r = 1; r <= runs; r++)); do
		"$root/bin/bench" -b "$peers" -replay "$records" -readers "$readers" \
			-publishers 4 -size 1024 -rate 100 -duration 30s | tee -a "$out"
	done
done
echo "saved $out" >&2
