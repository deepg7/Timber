#!/bin/sh
# Sweeps seeds for one scenario test, printing pass or fail per seed, so the
# full seed counts run locally instead of in CI:
#   src/scripts/scenarios.sh TestPublisherCrashAndResend 100
# The seed rides in TIMBER_SEED, which the scenario tests read.
set -e
cd "$(dirname "$0")/.."
test=${1:?usage: scenarios.sh <test-name> [seed-count]}
count=${2:-20}
for seed in $(seq 1 "$count"); do
	if TIMBER_SEED=$seed go test ./harness -run "^${test}$" -count=1 >/dev/null 2>&1; then
		echo "seed $seed pass"
	else
		echo "seed $seed FAIL"
	fi
done
