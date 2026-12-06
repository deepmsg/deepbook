#!/usr/bin/env bash
# Suite 1: the pre-registered FIX/DeepOUCH ABBA, on the cloud topology.
#
# The measured gateway of both arms runs on the SAME core (5); the other
# gateways are stopped outside their arm. The bench runs on core 9. Two
# discarded warm-up arms precede the F->O->O->F sequence; the FIX/FIX arms
# give the in-session noise floor.
#
#   deploy/cloud-bench/abba.sh --out DIR [--rates "5000 10000 20000"] \
#       [--samples 100000] [--warmup 5000]
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

OUT=
RATES="5000 10000 20000"
SAMPLES=100000
WARMUP=5000
while [ $# -gt 0 ]; do
    case "$1" in
        --out) OUT=$2; shift 2 ;;
        --rates) RATES=$2; shift 2 ;;
        --samples) SAMPLES=$2; shift 2 ;;
        --warmup) WARMUP=$2; shift 2 ;;
        *) cb_die "abba: unknown option $1" ;;
    esac
done
[ -n "$OUT" ] || cb_die "abba: --out is required"
mkdir -p "$OUT"

CLIENT=$(cb_client_host)
CDIR=$(cb_client_dir)
BIN=$CLUSTER_DEEPBOOK_DIR/target/release
BENCH_CPU=${CLUSTER_BENCH_CPUS%% *}

run_arm() { # <kind> <name> <rate>
    local kind=$1 name=$2 rate=$3 json=$CDIR/$name.json log=$CDIR/$name.log script=$CDIR/$name.sh tmp
    tmp=$(mktemp)
    if [ "$kind" = fix ]; then
        cat >"$tmp" <<EOF
#!/usr/bin/env bash
set -euo pipefail
exec taskset -c $BENCH_CPU '$BIN/fix-bench' \\
    --connect '127.0.0.1:$CLUSTER_LEGACY_FIX_PORT' \\
    --sender CLIENT9 --target DEEPBOOK --account 201 --symbol AAPL \\
    --price 100.25 --qty 1 \\
    --rate $rate --samples $SAMPLES --warmup $WARMUP \\
    --timeout-ms 180000 --json
EOF
    else
        cat >"$tmp" <<EOF
#!/usr/bin/env bash
set -euo pipefail
exec taskset -c $BENCH_CPU '$BIN/ouch-bench' \\
    --connect '127.0.0.1:${CLUSTER_OUCH_PORTS%% *}' \\
    --seats '$CLUSTER_SEATS_FILE' --seat 1 \\
    --workload pipe --price 10025 --qty 1 --symbol 1 \\
    --rate $rate --samples $SAMPLES --warmup $WARMUP \\
    --timeout-ms 180000 --json
EOF
    fi
    cb_install_script "$CLIENT" "$tmp" "$script"
    rm -f "$tmp"
    cb_note "arm $name ($kind) at $rate/s"
    cb_ssh "$CLIENT" "taskset -c $BENCH_CPU bash '$script' >'$json' 2>'$log'" \
        || cb_die "arm $name failed; see $log"
    cp_json "$json" "$OUT/$name.json"
}

cp_json() { # <remote-json> <local>
    cb_scp_from "$CLIENT" "$1" "$2" || cb_die "cannot pull $1"
}

start_fix() {
    "$HERE/gateways.sh" stop >/dev/null 2>&1 || true
    "$HERE/gateways.sh" fix-start 5
}
start_ouch() {
    "$HERE/gateways.sh" fix-stop >/dev/null 2>&1 || true
    "$HERE/gateways.sh" stop >/dev/null 2>&1 || true
    "$HERE/gateways.sh" start
}

for rate in $RATES; do
    {
        echo "suite=1-abba"
        echo "rate=$rate"
        echo "samples=$SAMPLES"
        echo "warmup=$WARMUP"
        echo "note=FIX and OUCH measured gateways on core 5; bench on $BENCH_CPU"
    } >"$OUT/case-$rate.env"

    # The two discarded arms are what make the first measured arm's cache and
    # replay ramp show up as warm-up, not as a protocol difference.
    start_fix; run_arm fix "pre-fix-$rate" "$rate"; "$HERE/gateways.sh" fix-stop
    start_ouch; run_arm ouch "pre-ouch-$rate" "$rate"; "$HERE/gateways.sh" stop

    start_fix; run_arm fix "fix-1-$rate" "$rate"; "$HERE/gateways.sh" fix-stop
    start_ouch; run_arm ouch "ouch-1-$rate" "$rate"
    run_arm ouch "ouch-2-$rate" "$rate"; "$HERE/gateways.sh" stop
    start_fix; run_arm fix "fix-2-$rate" "$rate"; "$HERE/gateways.sh" fix-stop
done

cb_note "abba written to $OUT"
