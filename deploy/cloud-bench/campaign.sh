#!/usr/bin/env bash
# The campaign driver. Each subcommand is a self-contained slice; `all` runs
# them in the order the plan requires.
#
#   deploy/cloud-bench/campaign.sh preflight
#   deploy/cloud-bench/campaign.sh p1
#   deploy/cloud-bench/campaign.sh suite1|suite2|suite3|suite4|suite5
#   deploy/cloud-bench/campaign.sh all
#
# Environment overrides:
#   RUN_ID                 reuse a run id (default: date +%H%M%S)
#   SUITE1_RATES           "5000 10000 20000"
#   SUITE3_RATES           "10000 20000 40000"
#   SUITE4_RATE            30000
#   SUITE2_RATES           "10000 20000 40000"
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

SUITE1_RATES=${SUITE1_RATES:-"5000 10000 20000"}
SUITE2_RATES=${SUITE2_RATES:-"10000 20000 40000"}
SUITE3_RATES=${SUITE3_RATES:-"10000 20000 40000"}
SUITE4_RATE=${SUITE4_RATE:-30000}

dpdk_bind() {
    [ "${CLUSTER_MEDIA:-udp}" = "dpdk" ] && "$HERE/dpdk.sh" bind "$@"
    return 0
}
dpdk_unbind() {
    [ "${CLUSTER_MEDIA:-udp}" = "dpdk" ] && "$HERE/dpdk.sh" unbind "$@"
    return 0
}

ensure_run() {
    if [ -z "${RUN_DIR:-}" ]; then cb_new_run; fi
    mkdir -p "$RUN_DIR"
}

case_samplers() { # <case-dir> <start|stop>
    "$HERE/collect.sh" "samplers-$2" --out "$1"
}

run_bench_case() { # <suite-dir> <rate> <workload>
    local out=$1/rate-$2
    mkdir -p "$out"
    cb_save_cmd "$out"
    case_samplers "$out" start
    "$HERE/bench.sh" --out "$out" --rate "$2" \
        --samples "$(( $2 * 60 ))" --warmup "$(( $2 * 5 ))" --workload "$3" \
        --wipe-journals
    case_samplers "$out" stop
    "$HERE/collect.sh" case --out "$out"
}

p1() {
    ensure_run
    dpdk_bind
    cb_run_cluster up
    "$HERE/gateways.sh" start
    local rate
    for rate in 5000 10000 20000 40000; do
        run_bench_case "$RUN_DIR/p1-discovery" "$rate" pipe
    done
    "$HERE/gateways.sh" stop
    cb_run_cluster down
    dpdk_unbind
}

suite1() {
    ensure_run
    dpdk_bind
    cb_run_cluster up
    "$HERE/abba.sh" --out "$RUN_DIR/suite1-abba" --rates "$SUITE1_RATES"
    "$HERE/collect.sh" case --out "$RUN_DIR/suite1-abba"
    cb_run_cluster down
    dpdk_unbind
}

suite2() {
    ensure_run
    "$HERE/single-member.sh" up
    local rate
    for rate in $SUITE2_RATES; do
        run_bench_case "$RUN_DIR/suite2-single" "$rate" crossing
    done
    "$HERE/single-member.sh" down
}

suite3() {
    ensure_run
    dpdk_bind
    cb_run_cluster up
    "$HERE/gateways.sh" start
    local rate
    for rate in $SUITE3_RATES; do
        run_bench_case "$RUN_DIR/suite3-three" "$rate" crossing
    done
    "$HERE/gateways.sh" stop
    cb_run_cluster down
    dpdk_unbind
}

suite4() {
    ensure_run
    local out=$RUN_DIR/suite4-questdb
    mkdir -p "$out"
    "$HERE/questdb.sh" start
    "$HERE/questdb.sh" reset
    # A fresh cluster starts its log at the beginning; a checkpoint left by an
    # earlier run would make the sink resume past it and write nothing.
    cb_ssh "$(cb_member_host "$CLUSTER_SINK_NODE")" "rm -rf '$CLUSTER_SINK_CHECKPOINT_DIR'"
    dpdk_bind
    cb_run_cluster up
    "$HERE/gateways.sh" start

    # A1: no sink. B/B2: the sink following the live recording. A2: no sink.
    for arm in A1 B B2 A2; do
        local dir=$out/$arm
        mkdir -p "$dir"
        cb_save_cmd "$dir"
        if [ "$arm" = B ] || [ "$arm" = B2 ]; then
            "$HERE/sink.sh" start
        elif [ "$arm" = A2 ]; then
            "$HERE/sink.sh" stop
        fi
        case_samplers "$dir" start
        "$HERE/bench.sh" --out "$dir" --rate "$SUITE4_RATE" \
            --samples "$((SUITE4_RATE * 60))" --warmup "$((SUITE4_RATE * 5))" \
            --workload crossing --wipe-journals
        case_samplers "$dir" stop
        "$HERE/collect.sh" case --out "$dir"
        "$HERE/questdb.sh" counts >"$dir/questdb-counts.json" 2>&1 || true
    done
    "$HERE/sink.sh" stop || true
    "$HERE/gateways.sh" stop
    cb_run_cluster down
    dpdk_unbind
}

suite5() {
    ensure_run
    # The election is the thing being measured: no appointed leader, and the
    # short image-liveness window the four-host rig measured at <6 s.
    export CLUSTER_APPOINTED_LEADER=
    export CLUSTER_IMAGE_LIVENESS=2s
    # 2026-12-08 cloud cells: Rust failover measured 1.8-2.5 s with these
    # timers (heartbeat 1 s / interval 100 ms / election 500 ms / status 50 ms).
    export CLUSTER_HEARTBEAT=1s
    export CLUSTER_LEADER_HEARTBEAT_INTERVAL=100ms
    export CLUSTER_ELECTION_TIMEOUT=500ms
    export CLUSTER_ELECTION_STATUS_INTERVAL=50ms
    export CLUSTER_GATEWAY_NEW_LEADER_MS=5000
    dpdk_bind
    local up_out leader sink_node
    up_out=$(cb_run_cluster up 2>&1)
    printf '%s\n' "$up_out"
    leader=$(printf '%s\n' "$up_out" | sed -n 's/.*leader is member \([0-9][0-9]*\).*/\1/p' | tail -1)
    [ -n "$leader" ] || { echo "suite5: no leader in run-cluster up output" >&2; return 1; }
    # The sink reads its own member's local recording. The kill takes the
    # initial leader's processes away, so the sink must sit on a follower,
    # whichever member the election picked.
    sink_node=$(( (leader + 1) % 3 ))
    export CLUSTER_SINK_NODE=$sink_node
    cb_note "suite5: initial leader member $leader, sink member $sink_node"
    "$HERE/gateways.sh" start
    "$HERE/sink.sh" start
    local dir=$RUN_DIR/suite5-failover
    mkdir -p "$dir"
    cb_save_cmd "$dir"
    "$HERE/bench.sh" --out "$dir" --rate 20000 --samples 600000 --warmup 40000 \
        --workload crossing --timeout-ms 300000 --wipe-journals &
    local bench_pid=$!
    sleep 10
    cb_run_cluster kill-leader >"$dir/kill-leader.txt" 2>&1 || true
    wait "$bench_pid" || true
    "$HERE/collect.sh" case --out "$dir"
    "$HERE/sink.sh" stop || true
    "$HERE/questdb.sh" counts >"$dir/questdb-counts.json" 2>&1 || true
    "$HERE/gateways.sh" stop
    cb_run_cluster down
    dpdk_unbind
}

all() {
    ensure_run
    "$HERE/preflight.sh" --run-id "$RUN_ID"
    p1
    suite1
    suite2
    suite3
    suite4
    suite5
    "$HERE/artifacts.sh" check --run-dir "$RUN_DIR"
}

case "${1:-}" in
    preflight)
        shift
        exec "$HERE/preflight.sh" "$@"
        ;;
    p1) p1 ;;
    suite1) suite1 ;;
    suite2) suite2 ;;
    suite3) suite3 ;;
    suite4) suite4 ;;
    suite5) suite5 ;;
    all) all ;;
    *) echo "usage: $0 preflight|p1|suite1|suite2|suite3|suite4|suite5|all" >&2; exit 2 ;;
esac
