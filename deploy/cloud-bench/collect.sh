#!/usr/bin/env bash
# Collect the numbers a case must carry home: engine and gateway /metrics,
# the cluster counters (including the election count), and optional pidstat
# samples. The raw archive recordings and QuestDB's data directory are not
# pulled; their sizes and hashes are recorded in RUN-INFO.md.
#
#   deploy/cloud-bench/collect.sh case --out DIR
#   deploy/cloud-bench/collect.sh samplers-start --out DIR
#   deploy/cloud-bench/collect.sh samplers-stop --out DIR
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

CLIENT=$(cb_client_host)
COMMAND=${1:-}
shift || true
OUT=
while [ $# -gt 0 ]; do
    case "$1" in
        --out) OUT=$2; shift 2 ;;
        *) cb_die "collect: unknown option $1" ;;
    esac
done

case "$COMMAND" in
    case)
        [ -n "$OUT" ] || cb_die "collect case needs --out DIR"
        mkdir -p "$OUT"/{metrics,counters,logs}
        for i in 0 1 2; do
            host=$(cb_member_host "$i")
            cb_ssh "$host" "curl -sS 'http://127.0.0.1:26100/metrics'" \
                >"$OUT/metrics/engine-node$i.prom" 2>&1 || true
        done
        for port in $CLUSTER_OUCH_METRICS_PORTS; do
            cb_ssh "$CLIENT" "curl -sS 'http://127.0.0.1:$port/metrics'" \
                >"$OUT/metrics/ouch-gateway-$port.prom" 2>&1 || true
        done
        cb_ssh "$CLIENT" "curl -sS 'http://127.0.0.1:$CLUSTER_FIX_METRICS_PORT/metrics'" \
            >"$OUT/metrics/fix-gateway.prom" 2>&1 || true
        cb_run_cluster counters >"$OUT/counters/cnc.txt" 2>&1 || true
        for i in 0 1 2; do
            cb_ssh "$(cb_member_host "$i")" \
                "df -BG '$CLUSTER_RUN_ROOT'; du -sh '$CLUSTER_RUN_ROOT'/member$i/archive '$CLUSTER_RUN_ROOT'/member$i/cluster 2>/dev/null" \
                >>"$OUT/counters/disk-node$i.txt" 2>&1 || true
        done
        sha256sum "$OUT"/metrics/* "$OUT"/counters/* >"$OUT/checksums.sha256" 2>/dev/null || true
        cb_note "collected $OUT"
        ;;
    samplers-start)
        [ -n "$OUT" ] || cb_die "collect samplers-start needs --out DIR"
        mkdir -p "$OUT/samplers"
        for i in 0 1 2; do
            host=$(cb_member_host "$i")
            cb_ssh "$host" "nohup pidstat -t -u -p ALL 1 900 >'/tmp/cloud-bench-pidstat-node$i.log' 2>&1 & echo \$! >'/tmp/cloud-bench-pidstat-node$i.pid'" || true
        done
        cb_ssh "$CLIENT" "nohup pidstat -t -u -p ALL 1 900 >'/tmp/cloud-bench-pidstat-node3.log' 2>&1 & echo \$! >'/tmp/cloud-bench-pidstat-node3.pid'" || true
        cb_note "pidstat samplers started"
        ;;
    samplers-stop)
        [ -n "$OUT" ] || cb_die "collect samplers-stop needs --out DIR"
        mkdir -p "$OUT/samplers"
        for i in 0 1 2; do
            host=$(cb_member_host "$i")
            cb_ssh "$host" "kill \$(cat '/tmp/cloud-bench-pidstat-node$i.pid' 2>/dev/null) 2>/dev/null || true" || true
            cb_scp_from "$host" "/tmp/cloud-bench-pidstat-node$i.log" "$OUT/samplers/pidstat-node$i.log" 2>/dev/null || true
        done
        cb_ssh "$CLIENT" "kill \$(cat '/tmp/cloud-bench-pidstat-node3.pid' 2>/dev/null) 2>/dev/null || true" || true
        cb_scp_from "$CLIENT" "/tmp/cloud-bench-pidstat-node3.log" "$OUT/samplers/pidstat-node3.log" 2>/dev/null || true
        cb_note "pidstat samplers stopped"
        ;;
    *) cb_die "collect: expected case|samplers-start|samplers-stop" ;;
esac
