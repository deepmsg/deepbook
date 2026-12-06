#!/usr/bin/env bash
# The campaign's gateways live on node3, on top of the client driver that
# cluster-4host/run-cluster.sh already starts. The legacy fix-gateway that
# run-cluster.sh up starts is stopped here; the FIX arm starts its own
# multi-seat fix-gateway so both protocols go through the seat path.
#
#   deploy/cloud-bench/gateways.sh start|stop|status
#   deploy/cloud-bench/gateways.sh fix-start [cpu] | fix-stop
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

CLIENT=$(cb_client_host)
CDIR=$(cb_client_dir)
SEATS_REMOTE=$CLUSTER_SEATS_FILE
BIN=$CLUSTER_DEEPBOOK_DIR/target/release
ENDPOINTS=$(cb_ingress_endpoints)
EGRESS="aeron:udp?endpoint=$(cb_client_data_ip):0"
READ_CPUS=($CLUSTER_GATEWAY_CPUS)
OUCH_PORTS=($CLUSTER_OUCH_PORTS)
METRICS_PORTS=($CLUSTER_OUCH_METRICS_PORTS)

ouch_pid() { printf '%s/gateway-ouch-%s.pid' "$CDIR" "$1"; }
ouch_log() { printf '%s/gateway-ouch-%s.log' "$CDIR" "$1"; }
ouch_script() { printf '%s/gateway-ouch-%s.sh' "$CDIR" "$1"; }
fix_pid() { printf '%s/gateway-fix.pid' "$CDIR"; }
fix_log() { printf '%s/gateway-fix.log' "$CDIR"; }
fix_script() { printf '%s/gateway-fix.sh' "$CDIR"; }

install_ouch() { # <index>
    local i=$1 cpu=${READ_CPUS[$1]} port=${OUCH_PORTS[$1]} metrics=${METRICS_PORTS[$1]}
    local egress_stream=$((102 + 100 * i))
    local tmp diag_env=""
    [ "${CLUSTER_DIAG:-}" = "1" ] && diag_env="export DEEPBOOK_DIAG=1"
    tmp=$(mktemp)
    cat >"$tmp" <<EOF
#!/usr/bin/env bash
set -euo pipefail
$diag_env
exec taskset -c $cpu '$BIN/ouch-gateway' \\
    --bind '0.0.0.0:$port' \\
    --driver-dir '$CLUSTER_DRIVER_ROOT/client/aeron' \\
    --seats '$SEATS_REMOTE' \\
    --ingress-channel 'aeron:udp?term-length=16m' \\
    --ingress-endpoints '$ENDPOINTS' \\
    --egress-channel '$EGRESS' \\
    --ingress-stream-id 101 --egress-stream-id $egress_stream \\
    --tick-us 200 --backend epoll \\
    --new-leader-timeout-ms 15000 --connect-attempts 3 \\
    --metrics-bind '127.0.0.1:$metrics'
EOF
    cb_install_script "$CLIENT" "$tmp" "$(ouch_script "$i")"
    rm -f "$tmp"
}

start_one() { # <index>
    local i=$1
    install_ouch "$i"
    cb_daemon "$CLIENT" "$(ouch_script "$i")" "$(ouch_log "$i")" "$(ouch_pid "$i")"
    cb_wait_line "$CLIENT" "$(ouch_log "$i")" 'bind=' 20
    cb_note "ouch gateway $i on :${OUCH_PORTS[$i]} (core ${READ_CPUS[$i]}, metrics ${METRICS_PORTS[$i]})"
}

stop_one() { # <index>
    cb_kill_pidfile "$CLIENT" "$(ouch_pid "$1")"
}

install_fix() { # <cpu>
    local cpu=$1 tmp diag_env=""
    [ "${CLUSTER_DIAG:-}" = "1" ] && diag_env="export DEEPBOOK_DIAG=1"
    tmp=$(mktemp)
    cat >"$tmp" <<EOF
#!/usr/bin/env bash
set -euo pipefail
$diag_env
exec taskset -c $cpu '$BIN/fix-gateway' \\
    --bind '0.0.0.0:$CLUSTER_LEGACY_FIX_PORT' \\
    --session-dir '$CDIR/sessions-fix' \\
    --cluster \\
    --seats '$SEATS_REMOTE' \\
    --driver-dir '$CLUSTER_DRIVER_ROOT/client/aeron' \\
    --ingress-channel 'aeron:udp?term-length=16m' \\
    --ingress-endpoints '$ENDPOINTS' \\
    --egress-channel '$EGRESS' \\
    --ingress-stream-id 101 --egress-stream-id 502 \\
    --tick-us 200 --backend epoll \\
    --journal-sync batch --journal-batch 64 \\
    --symbol AAPL --symbol-id 1 \\
    --new-leader-timeout-ms 15000 \\
    --metrics-bind '127.0.0.1:$CLUSTER_FIX_METRICS_PORT'
EOF
    cb_install_script "$CLIENT" "$tmp" "$(fix_script)"
    rm -f "$tmp"
}

fix_start() { # [cpu]
    local cpu=${1:-${CLUSTER_GATEWAY_CPUS%% *}}
    install_fix "$cpu"
    cb_daemon "$CLIENT" "$(fix_script)" "$(fix_log)" "$(fix_pid)"
    cb_wait_line "$CLIENT" "$(fix_log)" 'listening on' 20
    cb_note "fix gateway on :$CLUSTER_LEGACY_FIX_PORT (core $cpu, metrics $CLUSTER_FIX_METRICS_PORT)"
}

fix_stop() { cb_kill_pidfile "$CLIENT" "$(fix_pid)"; }

legacy_stop() {
    # run-cluster.sh up starts one legacy single-session gateway; it is not the
    # seat path this campaign measures.
    cb_kill_pidfile "$CLIENT" "$CDIR/gateway.pid"
}

status() {
    local i
    for i in 0 1 2 3; do
        if cb_ssh "$CLIENT" "test -s '$(ouch_pid "$i")' && kill -0 \$(cat '$(ouch_pid "$i")')" 2>/dev/null; then
            echo "ouch $i: running (port ${OUCH_PORTS[$i]})"
        else
            echo "ouch $i: not running"
        fi
    done
    if cb_ssh "$CLIENT" "test -s '$(fix_pid)' && kill -0 \$(cat '$(fix_pid)')" 2>/dev/null; then
        echo "fix: running (port $CLUSTER_LEGACY_FIX_PORT)"
    else
        echo "fix: not running"
    fi
}

case "${1:-}" in
    start)
        legacy_stop
        for i in 0 1 2 3; do start_one "$i"; done
        ;;
    start-one)
        # The single-gateway diagnostic: one gateway, its two seats.
        shift
        i=${1:?start-one needs a gateway index}
        legacy_stop
        start_one "$i"
        ;;
    stop)
        for i in 0 1 2 3; do stop_one "$i"; done
        fix_stop
        legacy_stop
        ;;
    status) status ;;
    fix-start) shift; fix_start "${1:-}" ;;
    fix-stop) fix_stop ;;
    legacy-stop) legacy_stop ;;
    *)
        echo "usage: $0 start|start-one N|stop|status|fix-start [cpu]|fix-stop|legacy-stop" >&2
        exit 2
        ;;
esac
