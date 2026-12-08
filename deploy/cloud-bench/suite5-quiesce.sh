#!/usr/bin/env bash
# Suite 5 with the quiesce + crossing sentinel close-out (2026-12-08).
#
# Same timers and dynamic follower sink as campaign.sh suite5. After the bench
# stops it waits for the sink to catch up, records engine and sink before, sends
# one resting BUY sentinel through gateway 0, waits for the sink to reach it,
# records after, and compares the engine book hashes with the sink's.
#
#   suite5-quiesce.sh --out DIR
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

OUT=
while [ $# -gt 0 ]
do
    case "$1" in
        --out) OUT=$2; shift 2 ;;
        *) cb_die "suite5-quiesce: unknown option $1" ;;
    esac
done
[ -n "$OUT" ] || cb_die "suite5-quiesce: --out DIR is required"
mkdir -p "$OUT"/{before,after}

export CLUSTER_APPOINTED_LEADER=
export CLUSTER_IMAGE_LIVENESS=2s
export CLUSTER_HEARTBEAT=1s
export CLUSTER_LEADER_HEARTBEAT_INTERVAL=100ms
export CLUSTER_ELECTION_TIMEOUT=500ms
export CLUSTER_ELECTION_STATUS_INTERVAL=50ms
export CLUSTER_GATEWAY_NEW_LEADER_MS=5000

SINK_DIR=/root/deepbook/cluster-4host/sink
SINK_PROGRESS=$SINK_DIR/sink.progress.jsonl

cleanup()
{
    "$HERE/sink.sh" stop >/dev/null 2>&1 || true
    "$HERE/gateways.sh" stop >/dev/null 2>&1 || true
    cb_run_cluster down >/dev/null 2>&1 || true
    "$HERE/dpdk.sh" unbind >/dev/null 2>&1 || true
}
trap cleanup EXIT

last_sink() { cb_ssh "$(cb_member_host "$CLUSTER_SINK_NODE")" "tail -1 '$SINK_PROGRESS'" 2>/dev/null | sed 's/^questdb-sink progress //' || true; }
sink_md() { printf '%s' "$1" | sed -n 's/.*"md_seq":\([0-9][0-9]*\).*/\1/p'; }
sink_lag() { printf '%s' "$1" | sed -n 's/.*"lag":\([0-9][0-9]*\).*/\1/p'; }

wait_sink_caught_up()
{
    local min_md=${1:-0} deadline=$((SECONDS + 90)) line md lag
    while [ "$SECONDS" -lt "$deadline" ]
    do
        line=$(last_sink)
        md=$(sink_md "$line")
        lag=$(sink_lag "$line")
        if [ -n "$md" ] && [ "$md" -ge "$min_md" ] && [ "$lag" = 0 ] \
            && printf '%s' "$line" | grep -q caught_up
        then
            printf '%s\n' "$line"
            return 0
        fi
        sleep 0.2
    done
    echo "sink did not catch up to md>=${min_md}: $(last_sink)" >&2
    return 1
}

"$HERE/dpdk.sh" bind
up_out=$(cb_run_cluster up 2>&1)
printf '%s\n' "$up_out"
leader=$(printf '%s\n' "$up_out" | sed -n 's/.*leader is member \([0-9][0-9]*\).*/\1/p' | tail -1)
[ -n "$leader" ] || { echo "no leader in run-cluster up output" >&2; exit 1; }
sink_node=$(( (leader + 1) % 3 ))
export CLUSTER_SINK_NODE=$sink_node
cb_note "suite5-quiesce: initial leader $leader, sink $sink_node"

"$HERE/gateways.sh" start
"$HERE/sink.sh" start

DIR=$OUT/suite5-failover
mkdir -p "$DIR"
RUN_ID=$(basename "$OUT")
RUN_DIR=$OUT
export RUN_ID RUN_DIR
cb_save_cmd "$DIR"

"$HERE/bench.sh" --out "$DIR/activity" --rate 20000 --samples 600000 --warmup 40000 \
    --workload crossing --timeout-ms 300000 &
bench_pid=$!
sleep 10
cb_run_cluster kill-leader >"$DIR/kill-leader.txt" 2>&1 || true
wait "$bench_pid" || true

# ---- quiesce: the sink reaches the last committed position -----------------
wait_sink_caught_up
sleep 2
"$HERE/collect.sh" case --out "$DIR/before" >/dev/null
last_sink >"$DIR/sink-before.jsonl"
before_md=$(sink_md "$(cat "$DIR/sink-before.jsonl")")
cb_note "sink before: $(cat "$DIR/sink-before.jsonl")"

# ---- the crossing sentinel: one resting BUY through gateway 0 --------------
SEATS=$CLUSTER_SEATS_FILE
BIN=$CLUSTER_DEEPBOOK_DIR/target/release/ouch-bench
PORT=${CLUSTER_OUCH_PORTS%% *}
CPU=${CLUSTER_BENCH_CPUS%% *}
cb_note "sentinel: one crossing order on 127.0.0.1:$PORT (core $CPU)"
SENT_JSON=/root/deepbook/cluster-4host/client/sentinel.json
SENT_LOG=/root/deepbook/cluster-4host/client/sentinel.log
cb_ssh "$(cb_client_host)" "taskset -c $CPU '$BIN' \
    --connect 127.0.0.1:$PORT --seats '$SEATS' --seat 1 \
    --rate 1 --samples 1 --warmup 0 --workload crossing \
    --price 10025 --qty 1 --symbol 1 --timeout-ms 120000 --json \
    > '$SENT_JSON' 2> '$SENT_LOG'"
cb_scp_from "$(cb_client_host)" "$SENT_JSON" "$OUT/sentinel.json"
cb_scp_from "$(cb_client_host)" "$SENT_LOG" "$OUT/sentinel.log" || true
cb_note "sentinel: $(cat "$OUT/sentinel.json")"

wait_sink_caught_up $((before_md + 1))
sleep 2
"$HERE/collect.sh" case --out "$DIR/after" >/dev/null
last_sink >"$DIR/sink-after.jsonl"
"$HERE/questdb.sh" counts >"$DIR/questdb-counts.json" 2>&1 || true
cb_note "sink after: $(cat "$DIR/sink-after.jsonl")"

# ---- the judgement: every engine's book hash equals the sink's -------------
python3 - "$DIR" <<'PY'
import glob, json, sys
d = sys.argv[1]
sink = json.loads(open(d + "/sink-after.jsonl").read().strip().splitlines()[-1])
def hexv(v): return "0x%016x" % int(v)
eng = {}
for p in glob.glob(d + "/after/metrics/engine-node*.prom"):
    n = p.rsplit("engine-node", 1)[1].split(".")[0]
    for line in open(p):
        if line.startswith("deepbook_engine_book_hash "):
            eng[n] = line.split()[1]
print("sink   book_hash", sink["book_hash"], "md_seq", sink["md_seq"])
for n, v in sorted(eng.items()):
    print("engine node%s book_hash %s (%s)" % (n, hexv(v), v))
match = bool(eng) and all(hexv(v) == sink["book_hash"] for v in eng.values())
print("MATCH" if match else "MISMATCH")
raise SystemExit(0 if match else 1)
PY
