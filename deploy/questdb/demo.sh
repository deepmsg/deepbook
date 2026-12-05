#!/usr/bin/env bash
#
# M8 one-command demo: create the tables, replay an archive, print the TCA
# answers. The browser view is QuestDB's own web console at :9000.
#
#   deploy/questdb/demo.sh <cluster-dir> <aeron-dir> [--to POS] [--checkpoint PATH]
#
# Requires a QuestDB on :9000 (see README.md for the no-Docker start) and a
# built sink (`cargo build -p deepbook-questdb-sink`).
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
BIN=${QUESTDB_SINK_BIN:-$ROOT/target/debug/questdb-sink}
URL=${QUESTDB_HTTP:-http://127.0.0.1:9000}
DSN=${DEEPBOOK_M8_QUESTDB:-http::addr=127.0.0.1:9000;protocol_version=2;}
CLUSTER=${1:?cluster dir}
AERON=${2:?aeron dir}
shift 2
TO=""
CHECKPOINT=""
while [ $# -gt 0 ]; do
    case "$1" in
        --to) TO=$2; shift 2 ;;
        --checkpoint) CHECKPOINT=$2; shift 2 ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
done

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
print('demo: schema ready')
PY

args=(--cluster-dir "$CLUSTER" --aeron-dir "$AERON" --questdb "$DSN")
if [ -n "$TO" ]; then args+=(--to "$TO"); fi
if [ -n "$CHECKPOINT" ]; then args+=(--checkpoint "$CHECKPOINT"); fi
"$BIN" "${args[@]}"

python3 - "$URL" "$ROOT/deploy/questdb/queries_tca.sql" <<'PY'
import json, sys, urllib.parse, urllib.request
url, path = sys.argv[1], sys.argv[2]
sql = open(path).read()
lines = []
for line in sql.splitlines():
    i = line.find('--')
    if i >= 0:
        line = line[:i]
    lines.append(line)
for n, stmt in enumerate([s.strip() for s in '\n'.join(lines).split(';') if s.strip()], 1):
    q = urllib.parse.urlencode({'query': stmt})
    try:
        body = json.load(urllib.request.urlopen(url + '/exec?' + q, timeout=60))
        print(f"demo: query {n}: {json.dumps(body.get('dataset'))[:400]}")
    except urllib.error.HTTPError as error:
        print(f"demo: query {n}: {error.code} {error.read().decode()[:300]}")
PY
echo "demo: queries 1 and 2 are windowed to the last hour; a synthetic archive's
cluster clock is fixed, so those two can be empty there while query 3 reports
its counts"
echo "demo: open $URL for the console"
