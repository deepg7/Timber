#!/usr/bin/env bash
# recovery.sh runs the recovery benchmark on 3 brokers: for each log size
# N in the sweep, it fills the log with N records, crashes one broker,
# publishes N more while it is down, restarts it, and measures how long
# the restarted broker takes to hold an identical copy again, plus the
# missed records per second. No artificial delay is added, so the catch-up
# runs at this machine's full speed.
#
#   recovery.sh                          N over 1k, 10k and 100k records
#   RECORDS="1000 10000" recovery.sh     just the quick sizes
#
# Every size wipes the cluster root, so the log holds exactly that run's
# records. The cluster lives in $TIMBER_ROOT (default /tmp/timber-recovery)
# and uses ports 7000-7002, so no other cluster may run at the same time.
# Filling 100k records is the long part of the run.
set -euo pipefail

scripts=$(cd "$(dirname "$0")" && pwd)
export TIMBER_ROOT=${TIMBER_ROOT:-/tmp/timber-recovery}
root=$TIMBER_ROOT
out=${OUT:-$(cd "$scripts/../.." && pwd)/docs/data/recovery-$(date +%Y%m%d-%H%M%S).csv}
peers=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002

stop_cluster() { "$scripts/cluster.sh" stop; }
trap stop_cluster EXIT
trap 'exit 130' INT

mkdir -p "$(dirname "$out")"
echo "brokers,records,missed,size_bytes,seconds,records_per_s" | tee "$out"
for records in ${RECORDS:-1000 10000 100000}; do
	# A fresh root, so the log holds exactly this run's records.
	"$scripts/cluster.sh" stop >/dev/null 2>&1 || true
	rm -rf "$root"
	"$scripts/cluster.sh" start 3 >/dev/null
	"$root/bin/bench" -b "$peers" -recovery "$records" -cluster "$scripts/cluster.sh" \
		-publishers 16 -size 1024 | tee -a "$out"
done
echo "saved $out" >&2
