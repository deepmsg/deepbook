#!/usr/bin/env bash
# The M8 sink on node1, tailing that member's own archive recording.
#
# Node1 is a follower at the start of Suite 4 and becomes the leader in
# Suite 5; its local recording covers term 0 as received and term 1 as leader,
# so the sink does not move hosts across the failover.
#
#   deploy/cloud-bench/sink.sh start [--to POS]
#   deploy/cloud-bench/sink.sh stop|status
#   deploy/cloud-bench/sink.sh bounded --to POS     # one-shot reconciliation
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

NODE=$CLUSTER_SINK_NODE
HOST=$(cb_member_host "$NODE")
CLUSTER_DIR=$(cb_member_cluster_dir "$NODE")
DRIVER_DIR=$(cb_member_driver_dir "$NODE")
BIN=$CLUSTER_DEEPBOOK_DIR/target/release/questdb-sink
DIR=$(cb_sink_dir)
SCRIPT=$DIR/sink.sh
LOG=$DIR/sink.out
PROGRESS=$DIR/sink.progress.jsonl
PID=$DIR/sink.pid

common_args() {
    printf '%s\n' \
        "--cluster-dir '$CLUSTER_DIR'" \
        "--aeron-dir '$DRIVER_DIR'" \
        "--checkpoint '$DIR/checkpoint.bin'" \
        "--batch-rows 8192" \
        "--flush-ms 5" \
        "-Ddeepbook.engine.symbol=1" \
        "-Ddeepbook.engine.max-orders=1048576" \
        "-Ddeepbook.engine.recent-window=1000000" \
        "-Ddeepbook.risk.max-open-orders=4096" \
        "-Ddeepbook.risk.self-trade=none" \
        "-Ddeepbook.seats='$CLUSTER_SEATS_FILE'"
}

install() { # <mode> [to]
    local mode=$1 to=${2:-} tmp redirect
    tmp=$(mktemp)
    if [ "$mode" = follow ]; then
        redirect=$PROGRESS
    else
        redirect=$DIR/bounded.progress
    fi
    {
        echo '#!/usr/bin/env bash'
        echo 'set -euo pipefail'
        printf 'exec taskset -c %s %q ' "$CLUSTER_SINK_CPU" "$BIN"
        # shellcheck disable=SC2046
        common_args | tr '\n' ' '
        if [ "$mode" = follow ]; then
            printf -- '--follow --progress-ms 1000 '
        fi
        if [ -n "$to" ]; then
            printf -- '--to %q ' "$to"
        fi
        printf -- '--questdb %q 2>%q\n' "$CLUSTER_QUESTDB_DSN" "$redirect"
    } >"$tmp"
    cb_ssh "$HOST" "mkdir -p '$DIR'"
    cb_install_script "$HOST" "$tmp" "$SCRIPT"
    rm -f "$tmp"
}

start() { # [to]
    local to=${1:-}
    if cb_ssh "$HOST" "test -s '$PID' && kill -0 \$(cat '$PID')" 2>/dev/null; then
        cb_note "questdb-sink already running on node$NODE"
        return 0
    fi
    install follow "$to"
    cb_daemon "$HOST" "$SCRIPT" "$LOG" "$PID"
    # The progress line is the liveness signal the gates use; the follower's
    # commit counter may take a moment to appear after the process starts.
    cb_wait_line "$HOST" "$PROGRESS" '"event":"progress"' 30
    cb_note "questdb-sink following on node$NODE (core $CLUSTER_SINK_CPU)"
    cb_ssh "$HOST" "tail -1 '$PROGRESS'" >&2 || true
}

stop() {
    cb_kill_pidfile "$HOST" "$PID"
    cb_scp_from "$HOST" "$LOG" "$RUN_DIR/logs/sink.out" 2>/dev/null || true
    cb_scp_from "$HOST" "$PROGRESS" "$RUN_DIR/logs/sink.progress.jsonl" 2>/dev/null || true
}

status() {
    if cb_ssh "$HOST" "test -s '$PID' && kill -0 \$(cat '$PID')" 2>/dev/null; then
        echo "questdb-sink: running on node$NODE"
        cb_ssh "$HOST" "tail -1 '$PROGRESS'" || true
    else
        echo "questdb-sink: not running"
    fi
}

bounded() { # <to>
    local to=$1
    install bounded "$to"
    cb_ssh "$HOST" "taskset -c '$CLUSTER_SINK_CPU' bash '$SCRIPT' >'$DIR/bounded.out' 2>'$DIR/bounded.progress'" \
        || cb_die "bounded replay failed; see $DIR/bounded.out"
    cb_scp_from "$HOST" "$DIR/bounded.out" "$RUN_DIR/logs/bounded.out" || true
}

case "${1:-}" in
    start)
        shift
        to=
        while [ $# -gt 0 ]; do
            case "$1" in
                --to) to=$2; shift 2 ;;
                *) cb_die "sink: unknown option $1" ;;
            esac
        done
        start "$to"
        ;;
    stop) stop ;;
    status) status ;;
    bounded)
        shift
        [ "${1:-}" = --to ] && [ -n "${2:-}" ] || cb_die "sink: bounded needs --to POS"
        bounded "$2"
        ;;
    *)
        echo "usage: $0 start [--to POS] | stop | status | bounded --to POS" >&2
        exit 2
        ;;
esac
