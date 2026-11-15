#!/usr/bin/env bash
# cluster.sh runs a Timber cluster on this machine, for trying things by
# hand and for benchmarks.
#
#   cluster.sh start N    build, then start N brokers with empty logs
#   cluster.sh stop       stop every broker, keeping their logs
#   cluster.sh kill i     crash broker i (SIGKILL)
#   cluster.sh restart i  start broker i again on its existing log
#
# Broker i listens on 127.0.0.1:(7000+i) and keeps its log in
# $TIMBER_ROOT/b<i> (default /tmp/timber/b<i>). Broker 0 is the leader.
# The binaries end up in $TIMBER_ROOT/bin, so $TIMBER_ROOT/bin/timber is
# the CLI. Brokers apply the fault rules in $TIMBER_ROOT/rules.json once it
# exists (see faultnet/rules.example.json).
set -euo pipefail
shopt -s nullglob

root=${TIMBER_ROOT:-/tmp/timber}
src=$(cd "$(dirname "$0")/.." && pwd)

usage() {
	sed -n '5,8s/^# //p' "$0" >&2
	exit 2
}

# peers prints the address list every broker is given.
peers() {
	local n list=""
	n=$(cat "$root/n")
	for ((i = 0; i < n; i++)); do
		list+="${list:+,}127.0.0.1:$((7000 + i))"
	done
	echo "$list"
}

# launch starts broker $1 in the background. Its output is added to
# $root/b$1.out, and its PID goes to $root/b$1.pid.
launch() {
	mkdir -p "$root/b$1"
	"$root/bin/broker" -id "$1" -peers "$(peers)" -leader 0 -data "$root/b$1" \
		-faults "$root/rules.json" >>"$root/b$1.out" 2>&1 &
	echo $! >"$root/b$1.pid"
}

# signal sends signal $2 to broker $1, if it is running, and waits for it
# to exit so its port is free again.
signal() {
	local pidfile="$root/b$1.pid" pid
	[[ -f $pidfile ]] || return 0
	pid=$(cat "$pidfile")
	kill "-$2" "$pid" 2>/dev/null || true
	while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
	rm -f "$pidfile"
}

stop_all() {
	local f i
	for f in "$root"/b*.pid; do
		i=${f##*/b}
		signal "${i%.pid}" TERM
	done
}

case "${1:-}" in
start)
	n=${2:-}
	[[ $n =~ ^[1-9][0-9]*$ ]] || usage
	stop_all
	rm -rf "$root"
	mkdir -p "$root/bin"
	(cd "$src" && go build -o "$root/bin/" ./cmd/...)
	echo "$n" >"$root/n"
	for ((i = 0; i < n; i++)); do launch "$i"; done
	echo "started $n brokers: $(peers)"
	;;
stop)
	stop_all
	;;
kill | restart)
	i=${2:-}
	[[ $i =~ ^[0-9]+$ && -f $root/n && $i -lt $(cat "$root/n") ]] || usage
	if [[ $1 == kill ]]; then
		signal "$i" KILL
	else
		signal "$i" TERM
		launch "$i"
	fi
	;;
*)
	usage
	;;
esac
