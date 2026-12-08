#!/usr/bin/env bash
# The OUCH load: four processes, two connections each, one per core 9-12.
# Each process talks to the gateway that owns its two seats.
#
#   deploy/cloud-bench/bench.sh --out DIR --rate 40000 --samples 600000 \
#       --warmup 40000 --workload crossing
#
# The rate, samples and warmup are TOTALS across the four processes; each
# process gets a quarter (the script refuses a total that does not divide).
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

OUT=
RATE=
SAMPLES=
WARMUP=0
WORKLOAD=pipe
PRICE=10025
QTY=1
SYMBOL=1
TIMEOUT_MS=180000
GATEWAY=
WIPE_JOURNALS=0
while [ $# -gt 0 ]; do
    case "$1" in
        --out) OUT=$2; shift 2 ;;
        --rate) RATE=$2; shift 2 ;;
        --samples) SAMPLES=$2; shift 2 ;;
        --warmup) WARMUP=$2; shift 2 ;;
        --workload) WORKLOAD=$2; shift 2 ;;
        --price) PRICE=$2; shift 2 ;;
        --qty) QTY=$2; shift 2 ;;
        --symbol) SYMBOL=$2; shift 2 ;;
        --timeout-ms) TIMEOUT_MS=$2; shift 2 ;;
        --gateway) GATEWAY=$2; shift 2 ;;
        --wipe-journals) WIPE_JOURNALS=1; shift ;;
        *) cb_die "bench: unknown option $1" ;;
    esac
done
[ -n "$OUT" ] && [ -n "$RATE" ] && [ -n "$SAMPLES" ] || cb_die "bench: --out --rate --samples are required"
mkdir -p "$OUT"

CLIENT=$(cb_client_host)
CDIR=$(cb_client_dir)
BIN=$CLUSTER_DEEPBOOK_DIR/target/release/ouch-bench
CPUS=($CLUSTER_BENCH_CPUS)
PORTS=($CLUSTER_OUCH_PORTS)
if [ -n "$GATEWAY" ]; then
    # The single-gateway diagnostic: one worker, its two seats, the whole
    # offered rate on that gateway (each connection gets half).
    WORKERS=("$GATEWAY")
    PER_RATE=$RATE
    PER_SAMPLES=$SAMPLES
    PER_WARMUP=$WARMUP
else
    WORKERS=(0 1 2 3)
    PER_RATE=$((RATE / 4))
    PER_SAMPLES=$((SAMPLES / 4))
    PER_WARMUP=$((WARMUP / 4))
    [ $((PER_RATE * 4)) -eq "$RATE" ] || cb_die "bench: --rate $RATE is not divisible by 4"
    [ $((PER_SAMPLES * 4)) -eq "$SAMPLES" ] || cb_die "bench: --samples $SAMPLES is not divisible by 4"
    [ $((PER_WARMUP * 4)) -eq "$WARMUP" ] || cb_die "bench: --warmup $WARMUP is not divisible by 4"
fi

{
    echo "kind=ouch"
    echo "workload=$WORKLOAD"
    echo "offered_rate_total=$RATE"
    echo "samples_total=$SAMPLES"
    echo "warmup_total=$WARMUP"
    echo "per_process_rate=$PER_RATE"
    echo "per_process_samples=$PER_SAMPLES"
    echo "gateway=${GATEWAY:-all}"
    echo "price=$PRICE qty=$QTY symbol=$SYMBOL"
    echo "ports=${PORTS[*]}"
    echo "cpus=${CPUS[*]}"
} >>"$OUT/case.env"

install_worker() { # <worker>
    local w=$1 seat_a=$((2 * w + 1)) seat_b=$((2 * w + 2))
    local cpu=${CPUS[$w]} port=${PORTS[$w]}
    local json=$CDIR/bench-w$w.json log=$CDIR/bench-w$w.log
    local series=$CDIR/series-w$w.jsonl
    local script=$CDIR/bench-w$w.sh tmp
    tmp=$(mktemp)
    cat >"$tmp" <<EOF
#!/usr/bin/env bash
set -euo pipefail
exec taskset -c $cpu '$BIN' \\
    --connect '127.0.0.1:$port' \\
    --seats '$CLUSTER_SEATS_FILE' --seat $seat_a --seat $seat_b \\
    --rate $PER_RATE --samples $PER_SAMPLES --warmup $PER_WARMUP \\
    --workload $WORKLOAD --price $PRICE --qty $QTY --symbol $SYMBOL \\
    --timeout-ms $TIMEOUT_MS \\
    --series '$series' --json >'$json'
EOF
    cb_install_script "$CLIENT" "$tmp" "$script"
    rm -f "$tmp"
    cb_daemon "$CLIENT" "$script" "$log" "$CDIR/bench-w$w.pid"
}

if [ "$WIPE_JOURNALS" = 1 ]; then
    # The seat journals are the gateways' resync log on the client's tmpfs;
    # they grow with every order and are only rotated by a new generation.
    # A cell that starts from a clean seat starts from a clean journal.
    cb_ssh "$CLIENT" 'rm -rf /dev/shm/deepbook/seat_*'
fi
cb_note "ouch-bench total $RATE/s x $SAMPLES samples ($WORKLOAD) into $OUT"
for w in "${WORKERS[@]}"; do install_worker "$w"; done

# Wait for every worker, with the timeout plus a generous 60 s drain.
deadline=$((SECONDS + TIMEOUT_MS / 1000 + 60))
for w in "${WORKERS[@]}"; do
    json=$CDIR/bench-w$w.json
    while [ "$SECONDS" -lt "$deadline" ]; do
        if cb_ssh "$CLIENT" "test -s '$json'" 2>/dev/null; then break; fi
        if ! cb_ssh "$CLIENT" "test -s '$CDIR/bench-w$w.pid' && kill -0 \$(cat '$CDIR/bench-w$w.pid')" 2>/dev/null; then
            # The worker writes its JSON and then exits; the emptiness and the
            # liveness check are not atomic, so a worker that finished between
            # them must not be reported as a failure. Give the file two
            # seconds to appear before believing the process died first.
            for _ in $(seq 1 10); do
                if cb_ssh "$CLIENT" "test -s '$json'" 2>/dev/null; then break 2; fi
                sleep 0.2
            done
            cb_ssh "$CLIENT" "tail -20 '$CDIR/bench-w$w.log'" >&2 || true
            cb_die "bench worker $w exited without writing $json"
        fi
        sleep 0.5
    done
    cb_scp_from "$CLIENT" "$json" "$OUT/bench-w$w.json" || cb_die "cannot pull $json"
    cb_scp_from "$CLIENT" "$CDIR/bench-w$w.log" "$OUT/bench-w$w.log" || true
    cb_scp_from "$CLIENT" "$CDIR/series-w$w.jsonl" "$OUT/series-w$w.jsonl" || true
    cb_note "worker $w done"
done
cb_note "bench written to $OUT"
