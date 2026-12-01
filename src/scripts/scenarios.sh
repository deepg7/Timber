#!/usr/bin/env bash
# scenarios.sh runs harness tests over seeds 1 to N through TIMBER_SEED, so
# each run makes different random choices: when faults start and how long
# they last, which brokers they hit, and what the workload does. A run that
# fails is run once more with the same seed. A failure that repeats points
# at a real problem; one that does not may come from timing, such as this
# machine's wall clock stepping back.
#
#   scenarios.sh TestLeaderKill 20    one test, seeds 1 to 20 (default 20)
#   scenarios.sh all 10               every test but the failover benchmark
#   TIMBER_DURATION=3m scenarios.sh TestRandomFaults 20
#
# Every run is one CSV row: the test, seed, attempt, result, seconds, a
# failure's last message, and the run dirs it kept. Each row is printed and
# appended to docs/data/sweep-<time>-<commit>.csv as soon as its run ends,
# and a failed run's whole output is saved in the folder beside it, so an
# interrupted sweep keeps what it ran. The runs use the harness's ports
# (from TIMBER_PORT_BASE, 7000 by default), so no other cluster may run at
# the same time.
set -euo pipefail

src=$(cd "$(dirname "$0")/.." && pwd)
which=${1:?usage: scenarios.sh <test-name|all> [seed-count]}
count=${2:-20}
out=${OUT:-$(cd "$src/.." && pwd)/docs/data/sweep-$(date +%Y%m%d-%H%M%S)-$(git -C "$src" rev-parse --short HEAD).csv}
logs=${out%.csv}-logs

# One test binary for every run, so they all test the same build.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
(cd "$src" && go test -c -o "$tmp/harness.test" ./harness)
harness() { (cd "$src/harness" && "$tmp/harness.test" "$@"); }

known=()
while IFS= read -r line; do known+=("$line"); done < <(harness -test.list '^Test' | grep -vx TestFailoverWindow)
if [[ $which == all ]]; then
	tests=("${known[@]}")
elif printf '%s\n' "${known[@]}" | grep -qx "$which"; then
	tests=("$which")
else
	echo "scenarios.sh: no harness test named $which" >&2
	exit 2
fi

mkdir -p "$(dirname "$out")"
echo "test,seed,attempt,result,seconds,message,run_dirs" | tee "$out"
for test in "${tests[@]}"; do
	for ((seed = 1; seed <= count; seed++)); do
		for attempt in 1 2; do
			start=$SECONDS
			result=pass
			TIMBER_SEED=$seed harness -test.run "^$test\$" -test.count=1 -test.timeout=30m \
				>"$tmp/out" 2>&1 || result=fail
			msg="" dirs=""
			if [[ $result == fail ]]; then
				mkdir -p "$logs"
				cp "$tmp/out" "$logs/$test-seed$seed-attempt$attempt.txt"
				# Without -v, only failing tests print their logs, and the
				# failure itself is usually the last of them.
				msg=$(grep -E '^\s+[a-z_]+\.go:[0-9]+: ' "$tmp/out" |
					grep -v -e ': harness: n=' -e 'keeping run dir' | tail -1 | sed -E 's/^\s+//' || true)
				[[ -n $msg ]] || msg=$(grep -m1 -E 'panic:|timed out' "$tmp/out" || true)
				dirs=$(grep -oE 'keeping run dir \S+' "$tmp/out" | cut -d' ' -f4 | paste -sd';' - || true)
			fi
			printf '%s,%d,%d,%s,%d,"%s",%s\n' "$test" "$seed" "$attempt" "$result" \
				$((SECONDS - start)) "${msg//\"/\"\"}" "$dirs" | tee -a "$out"
			[[ $result == fail ]] || break
		done
	done
done

# Each test's first attempts, and how many of its failures repeated.
echo
awk -F, 'NR > 1 && $3 == 1 { runs[$1]++; if ($4 == "pass") passed[$1]++ }
	NR > 1 && $3 == 2 && $4 == "fail" { again[$1]++ }
	END { for (t in runs) printf "%s: %d of %d passed, %d failed again on rerun\n", t, passed[t], runs[t], again[t] }' "$out" | sort
echo "saved $out"
