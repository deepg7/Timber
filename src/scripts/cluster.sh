#!/usr/bin/env bash
# cluster.sh runs a Timber cluster on this machine, for trying things by
# hand and for benchmarks.
#
#   cluster.sh start N    build, then start N brokers with empty logs and
#                         the controller, and wait until it names a leader
#   cluster.sh stop       stop every broker and the controller, keeping
#                         their logs
#   cluster.sh resume     build, then start every broker and the controller
#                         again on their existing logs
#   cluster.sh kill i     crash broker i (SIGKILL)
#   cluster.sh restart i  start broker i again on its existing log
#   cluster.sh kill c     crash the controller (SIGKILL)
#   cluster.sh restart c  start the controller again on its saved epoch
#
# Broker i listens on 127.0.0.1:(7000+i) and keeps its log in
# $TIMBER_ROOT/b<i> (default /tmp/timber/b<i>). The controller keeps its
# epoch and leader in $TIMBER_ROOT/c and names the leader; on a new cluster
# that is broker 0. The binaries end up in $TIMBER_ROOT/bin, so
# $TIMBER_ROOT/bin/timber is the CLI. Every process applies the fault rules
# in $TIMBER_ROOT/rules.json once it exists (see
# faultnet/rules.example.json).
set -euo pipefail
shopt -s nullglob

root=${TIMBER_ROOT:-/tmp/timber}
# Process output (.out files) lands here instead of $root when set.
log=${TIMBER_LOG_DIR:-$root}
mkdir -p "$log"
src=$(cd "$(dirname "$0")/.." && pwd)

usage() {
	sed -n '5,15s/^# //p' "$0" >&2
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
	"$root/bin/broker" -id "$1" -peers "$(peers)" -data "$root/b$1" \
		-faults "$root/rules.json" >>"$log/b$1.out" 2>&1 &
	echo $! >"$root/b$1.pid"
}

# launch_controller starts the controller in the background, with its
# output in $root/c.out and its PID in $root/c.pid, and waits until it has
# named a leader.
launch_controller() {
	"$root/bin/controller" -peers "$(peers)" -data "$root/c" \
		-faults "$root/rules.json" >>"$log/c.out" 2>&1 &
	echo $! >"$root/c.pid"
	local i
	for ((i = 0; i < 100; i++)); do
		grep -qE '"Leader":[0-9]' "$root/c/controller-state" 2>/dev/null && return 0
		sleep 0.1
	done
	echo "no leader named within 10 s; see $root/c.out" >&2
	return 1
}

# signal sends signal $2 to process $1 (b<i> or c), if it is running, and
# waits for it to exit so a broker's port is free again.
signal() {
	local pidfile="$root/$1.pid" pid
	[[ -f $pidfile ]] || return 0
	pid=$(cat "$pidfile")
	kill "-$2" "$pid" 2>/dev/null || true
	while kill -0 "$pid" 2>/dev/null; do sleep 0.05; done
	rm -f "$pidfile"
}

stop_all() {
	local f p
	for f in "$root"/c.pid "$root"/b*.pid; do
		p=${f##*/}
		signal "${p%.pid}" TERM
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
	launch_controller
	echo "started $n brokers and the controller: $(peers)"
	;;
stop)
	stop_all
	;;
resume)
	[[ -f $root/n ]] || usage
	stop_all
	(cd "$src" && go build -o "$root/bin/" ./cmd/...)
	for ((i = 0; i < $(cat "$root/n"); i++)); do launch "$i"; done
	launch_controller
	echo "resumed $(cat "$root/n") brokers and the controller: $(peers)"
	;;
kill | restart)
	i=${2:-}
	if [[ $i == c ]]; then
		if [[ $1 == kill ]]; then
			signal "c" KILL
		else
			signal "c" TERM
			launch_controller
		fi
		exit 0
	fi
	[[ $i =~ ^[0-9]+$ && -f $root/n && $i -lt $(cat "$root/n") ]] || usage
	if [[ $1 == kill ]]; then
		signal "b$i" KILL
	else
		signal "b$i" TERM
		launch "$i"
	fi
	;;
*)
	usage
	;;
esac
