#!/usr/bin/env bash
# QuestDB 10.2.0 on the Jumpbox. The cloud hosts have no external network, so
# the distribution and a Java 25 runtime are uploaded with the package.
#
#   deploy/cloud-bench/questdb.sh start|stop|status|version
#   deploy/cloud-bench/questdb.sh schema|reset|counts
#   deploy/cloud-bench/questdb.sh kill          # SIGKILL for the recovery cell
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

JUMP=$(cb_jump_host)
HOME_DIR=$CLUSTER_QUESTDB_HOME
DATA=$CLUSTER_QUESTDB_DATA
JAVA=$CLUSTER_QUESTDB_JAVA
JAVA_HOME_DIR=$(dirname "$(dirname "$JAVA")")
SCHEMA=$CLUSTER_DEEPBOOK_DIR/deploy/questdb/schema.sql
QUERIES=$CLUSTER_DEEPBOOK_DIR/deploy/questdb/queries_tca.sql

qdb() { # <command...>
    cb_ssh "$JUMP" "JAVA_HOME='$JAVA_HOME_DIR' PATH='$JAVA_HOME_DIR/bin:/usr/local/bin:/usr/bin:/bin' \
        '$HOME_DIR/questdb.sh' $*"
}

wait_up() {
    local deadline=$((SECONDS + 60))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if cb_ssh "$JUMP" "curl -fsS -o /dev/null 'http://127.0.0.1:9000/'" 2>/dev/null; then
            return 0
        fi
        sleep 0.5
    done
    cb_die "QuestDB did not answer on :9000 within 60 s"
}

start() {
    cb_ssh "$JUMP" "mkdir -p '$DATA'"
    qdb "start -d '$DATA'"
    wait_up
    cb_note "QuestDB up on $JUMP ($DATA)"
}

stop() { qdb "stop -d '$DATA'"; }

kill9() {
    cb_ssh "$JUMP" "pids=\$(pgrep -f 'io.questdb.ServerMain' || true); \
        [ -n \"\$pids\" ] || { echo 'no QuestDB process' >&2; exit 1; }; \
        kill -9 \$pids"
    cb_note "QuestDB SIGKILLed"
}

status() {
    cb_ssh "$JUMP" "JAVA_HOME='$JAVA_HOME_DIR' PATH='$JAVA_HOME_DIR/bin:/usr/local/bin:/usr/bin:/bin' \
        '$HOME_DIR/questdb.sh' status -d '$DATA'" || true
    cb_ssh "$JUMP" "curl -sS -o /dev/null -w '%{http_code}\n' 'http://127.0.0.1:9000/'" || true
}

# `/exec` takes one statement. Split a .sql file on statement-ending
# semicolons, skip comment and blank lines, and send each statement from a
# temporary file so no SQL ever has to survive shell quoting.
exec_sql_file() { # <sql-file>
    local file=$1 statement="" line response tmp remote
    remote=/tmp/questdb-statement.sql
    while IFS= read -r line || [ -n "$line" ]; do
        case "$line" in
            ''|'--'*) continue ;;
        esac
        statement+="$line"$'\n'
        case "$line" in
            *';'*)
                tmp=$(mktemp)
                printf '%s' "$statement" >"$tmp"
                cb_scp_to "$tmp" "$JUMP" "$remote" </dev/null
                rm -f "$tmp"
                response=$(cb_ssh "$JUMP" "curl -sS -G 'http://127.0.0.1:9000/exec' \
                    --data-urlencode 'query@$remote' </dev/null")
                printf '%s\n' "$response"
                case "$response" in
                    *'"error"'*) return 1 ;;
                esac
                statement=""
                ;;
        esac
    done <"$file"
    cb_ssh "$JUMP" "rm -f '$remote'" || true
}

reset() {
    cb_ssh "$JUMP" "for t in deepbook_fills deepbook_order_events deepbook_bbo deepbook_l2_book; do \
        curl -sS -G 'http://127.0.0.1:9000/exec' --data-urlencode \"query=DROP TABLE IF EXISTS \$t\"; echo; done"
    exec_sql_file "$SCHEMA" >/dev/null
    cb_note "QuestDB tables recreated"
}

counts() {
    cb_ssh "$JUMP" "curl -sS -G 'http://127.0.0.1:9000/exec' --data-urlencode \
        \"query=SELECT 'fills' tbl, count() n, sum(qty_raw) qty, max(log_pos) last_pos FROM deepbook_fills \
          UNION ALL SELECT 'order_events', count(), null, max(log_pos) FROM deepbook_order_events \
          UNION ALL SELECT 'bbo', count(), null, max(md_seq) FROM deepbook_bbo \
          UNION ALL SELECT 'l2', count(), null, max(md_seq) FROM deepbook_l2_book\""
}

case "${1:-}" in
    start) start ;;
    stop) stop ;;
    status) status ;;
    version)
        cb_ssh "$JUMP" "'$JAVA' -version" 2>&1
        cb_ssh "$JUMP" "curl -sS -G 'http://127.0.0.1:9000/exec' --data-urlencode 'query=select 1'"
        ;;
    schema) exec_sql_file "$SCHEMA" ;;
    reset) reset ;;
    counts) counts ;;
    queries) exec_sql_file "$QUERIES" ;;
    kill) kill9 ;;
    *)
        echo "usage: $0 start|stop|status|version|schema|reset|counts|queries|kill" >&2
        exit 2
        ;;
esac
