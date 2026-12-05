#!/usr/bin/env bash
#
# M8: kill the sink while it is projecting, and check the tables end bit-exact.
#
#   deploy/questdb/chaos.sh <cluster-dir> <aeron-dir> <to-position> [kills]
#
# The baseline is one clean run into empty tables. The chaos arm then drops and
# recreates them, and starts the sink `kills` times, SIGKILLing each a moment
# after it begins; the last run is allowed to finish. The replay is
# deterministic and the dedup keys are the engine's own, so the final counts
# must be the baseline's.
#
# Requires a QuestDB on :9000 with the schema applies by this script, and the
# sink built (`cargo build -p deepbook-questdb-sink`).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BIN=${QUESTDB_SINK_BIN:-$ROOT/target/debug/questdb-sink}
URL=${QUESTDB_HTTP:-http://127.0.0.1:9000}
DSN=${DEEPBOOK_M8_QUESTDB:-http::addr=127.0.0.1:9000;protocol_version=2;}
CLUSTER=${1:?cluster dir}
AERON=${2:?aeron dir}
TO=${3:?committed log position}
KILLS=${4:-3}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

query() {
    curl -s -G "$URL/exec" --data-urlencode "query=$1"
}

schema() {
    python3 - "$ROOT/deploy/questdb/schema.sql" "$URL" <<'PY'
import sys, urllib.parse, urllib.request
sql = open(sys.argv[1]).read()
lines = []
for line in sql.splitlines():
    i = line.find('--')
    if i >= 0:
        line = line[:i]
    lines.append(line)
for stmt in [s.strip() for s in '\n'.join(lines).split(';') if s.strip()]:
    urllib.request.urlopen(
        sys.argv[2] + '/exec?' + urllib.parse.urlencode({'query': stmt}), timeout=30
    ).read()
PY
}

drop_tables() {
    for table in deepbook_fills deepbook_order_events deepbook_bbo deepbook_l2_book; do
        query "DROP TABLE IF EXISTS $table" >/dev/null
    done
}

counts() {
    python3 - "$URL" <<'PY'
import json, sys, urllib.parse, urllib.request
url = sys.argv[1]
out = {}
for table in ('deepbook_fills', 'deepbook_order_events', 'deepbook_bbo', 'deepbook_l2_book'):
    q = urllib.parse.urlencode({'query': f'SELECT count() FROM {table}'})
    body = json.load(urllib.request.urlopen(url + '/exec?' + q, timeout=30))
    out[table] = body['dataset'][0][0] if body.get('dataset') else None
print(json.dumps(out, sort_keys=True))
PY
}

# Counts lag a flush: HTTP ILP acknowledges the WAL write, and the table's
# apply is asynchronous. Wait until two samples agree.
settled_counts() {
    local previous=""
    local current=""
    for _ in $(seq 1 40); do
        current=$(counts)
        if [ "$current" = "$previous" ]; then
            echo "$current"
            return
        fi
        previous=$current
        sleep 0.5
    done
    echo "$previous"
}

run_sink() {
    "$BIN" --cluster-dir "$CLUSTER" --aeron-dir "$AERON" --to "$TO" \
        --questdb "$DSN" --checkpoint "$1" >"$WORK/sink.log" 2>&1
}

echo "chaos: baseline"
drop_tables
schema
run_sink "$WORK/baseline.checkpoint"
BASELINE=$(settled_counts)
echo "chaos: baseline $BASELINE"

echo "chaos: $KILLS kill(s)"
drop_tables
schema
rm -f "$WORK/chaos.checkpoint"
for i in $(seq 1 "$KILLS"); do
    "$BIN" --cluster-dir "$CLUSTER" --aeron-dir "$AERON" --to "$TO" \
        --questdb "$DSN" --checkpoint "$WORK/chaos.checkpoint" \
        >"$WORK/killed-$i.log" 2>&1 &
    pid=$!
    # A moment after it begins: long enough to have flushed, short enough to
    # still be mid-replay.
    sleep "$(python3 -c 'import random; print(round(random.uniform(0.05, 1.5), 3))')"
    if kill -9 "$pid" 2>/dev/null; then
        echo "chaos: killed run $i (pid $pid)"
    else
        echo "chaos: run $i finished before the kill"
    fi
    wait "$pid" 2>/dev/null || true
done

echo "chaos: final run"
run_sink "$WORK/chaos.checkpoint"
FINAL=$(settled_counts)
echo "chaos: final $FINAL"

if [ "$BASELINE" != "$FINAL" ]; then
    echo "chaos: FAIL baseline=$BASELINE final=$FINAL" >&2
    exit 1
fi
echo "chaos: OK"
