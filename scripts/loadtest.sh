#!/usr/bin/env bash
# usage: ./scripts/loadtest.sh [max|rate|batch]
# quick try: RUNS=1 DURATION=2s WARMUP=1s ./scripts/loadtest.sh
set -euo pipefail
export LC_ALL=C

RUNS=${RUNS:-5}
DURATION=${DURATION:-30s}
WARMUP=${WARMUP:-2s}
SIZE=1024

# loadgen flags for each setup
case "${1:-max}" in
max) CONFIGS=("-conns 1" "-conns 8" "-conns 64" "-conns 64 -records 100") ;;
rate) CONFIGS=("-conns 64 -rate 4500" "-conns 64 -rate 6300" "-conns 64 -rate 8100") ;; # 50%, 70% and 90% of 8968/s
batch)
	CONFIGS=(
		"-conns 64"
		"-conns 1 -workers 64 -batch 64"
		"-conns 1 -workers 64 -batch 64 -linger 1ms"
		"-conns 1 -workers 1 -batch 64 -linger 1ms"
	)
	;;
*)
	echo "usage: $0 [max|rate|batch]" >&2
	exit 1
	;;
esac

cd "$(dirname "$0")/.."
commit=$(git describe --always --dirty --exclude '*')
mkdir -p results
raw="$PWD/results/$(date +%Y-%m-%d-%H%M%S)-$commit.txt"
tmp=$(mktemp -d)
broker_pid=""

stop_broker() {
	if [ -n "$broker_pid" ]; then
		kill -INT "$broker_pid" 2>/dev/null || true
		wait "$broker_pid" || true
		broker_pid=""
	fi
}
trap 'stop_broker; rm -rf "$tmp"' EXIT
trap 'exit 130' INT TERM

port_open() { nc -z localhost 8080 >/dev/null 2>&1; }

# the broker creates lg in its working directory, so each run gets an empty log
start_broker() {
	rm -rf "$tmp/data"
	mkdir "$tmp/data"
	(cd "$tmp/data" && exec "$tmp/broker") 2>"$tmp/broker.log" &
	broker_pid=$!
	for _ in $(seq 50); do
		if port_open; then return; fi
		sleep 0.1
	done
	echo "the broker didn't start:" >&2
	cat "$tmp/broker.log" >&2
	exit 1
}

# prints: msgs/s MB/s p50 p99 p999, latencies in ms
parse() {
	awk '
		function ms(d) {
			if (d ~ /ms$/) return d + 0
			if (d ~ /µs$/) return d / 1000
			return d * 1000
		}
		/^msgs\/s:/ { msgs = $2 }
		/^MB\/s:/   { mb = $2 }
		/^p50 /     { p50 = ms($3) }
		/^p99 /     { p99 = ms($3) }
		/^p999 /    { p999 = ms($3) }
		END { print msgs, mb, p50, p99, p999 }
	' "$1"
}

# median of one column
median() {
	awk -v col="$2" '{ print $col }' "$1" | sort -n | awk '
		{ v[NR] = $1 }
		END { print NR % 2 ? v[(NR + 1) / 2] : (v[NR / 2] + v[NR / 2 + 1]) / 2 }
	'
}

if port_open; then
	echo "port 8080 is in use, stop your broker first" >&2
	exit 1
fi
if [[ $commit == *-dirty ]]; then
	echo "warning: uncommitted changes, so the commit hash won't match the code" >&2
fi
if command -v pmset >/dev/null && ! pmset -g batt | grep -q "AC Power"; then
	echo "warning: running on battery" >&2
fi
if command -v caffeinate >/dev/null; then
	caffeinate -i -w $$ &
fi

go build -o "$tmp/broker" ./cmd/broker
go build -o "$tmp/loadgen" ./cmd/loadgen

for run in $(seq "$RUNS"); do
	for i in "${!CONFIGS[@]}"; do
		read -ra flags <<<"${CONFIGS[$i]}"
		echo "run $run/$RUNS: ${CONFIGS[$i]}" >&2

		start_broker
		if ! "$tmp/loadgen" "${flags[@]}" -size "$SIZE" \
			-warmup "$WARMUP" -duration "$DURATION" >"$tmp/output" 2>&1; then
			echo "loadgen failed:" >&2
			cat "$tmp/output" "$tmp/broker.log" >&2
			exit 1
		fi
		stop_broker

		{ echo "== run $run"; cat "$tmp/output"; echo; } >>"$raw"
		parse "$tmp/output" >>"$tmp/results-$i"
	done
done

{
	echo "- commit $commit, $(date +%Y-%m-%d)"
	if [ "$(uname)" = Darwin ]; then
		echo "- $(sysctl -n machdep.cpu.brand_string), macOS $(sw_vers -productVersion), $(go env GOVERSION)"
	else
		echo "- $(uname -srm), $(go env GOVERSION)"
	fi
	echo "- \`go run ./cmd/loadgen FLAGS -size $SIZE -warmup $WARMUP -duration $DURATION\`"
	echo "- median of $RUNS runs, taken separately for each column. new broker and empty log for every run"
	echo
	echo "| flags | msgs/s | MB/s | p50 (ms) | p99 (ms) | p999 (ms) |"
	echo "| ----- | ------ | ---- | -------- | -------- | --------- |"
	for i in "${!CONFIGS[@]}"; do
		file="$tmp/results-$i"
		printf '| `%s` | %.0f | %.2f | %.2f | %.2f | %.2f |\n' "${CONFIGS[$i]}" \
			"$(median "$file" 1)" "$(median "$file" 2)" "$(median "$file" 3)" \
			"$(median "$file" 4)" "$(median "$file" 5)"
	done
} | tee -a "$raw"
echo "every run's output is in $raw" >&2
