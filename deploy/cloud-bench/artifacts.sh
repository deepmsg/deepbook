#!/usr/bin/env bash
# Turn a run directory into something a reviewer can check without the cloud:
# required files, a size cap, no private keys, and a checksum manifest.
#
#   deploy/cloud-bench/artifacts.sh check --run-dir DIR
#   deploy/cloud-bench/artifacts.sh checksums --run-dir DIR
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "$HERE/../.." && pwd)

COMMAND=${1:-}
shift || true
DIR=
while [ $# -gt 0 ]; do
    case "$1" in
        --run-dir) DIR=$2; shift 2 ;;
        *) echo "artifacts: unknown option $1" >&2; exit 2 ;;
    esac
done
[ -n "$DIR" ] || { echo "artifacts: --run-dir is required" >&2; exit 2; }
[ -d "$DIR" ] || { echo "artifacts: no such directory $DIR" >&2; exit 1; }

write_run_info() {
    local file=$DIR/RUN-INFO.md
    [ -f "$file" ] && return 0
    cat >"$file" <<EOF
# RUN-INFO

- run id: $(basename "$DIR")
- date: $(date -Is)
- deepbook commit: $(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)
- deepmsg pin: $(sed -nE 's/^deepmsg-.*rev = "([0-9a-f]+)".*/\1/p' "$REPO_ROOT/Cargo.toml" 2>/dev/null | sort -u || true)

## Topology

| host | role | image | kernel | cores | disk |
|---|---|---|---|---|---|
| node0 | leader/archive/engine | | | 16/16, SMT off | 200 GiB |
| node1 | follower + questdb-sink | | | 16/16, SMT off | 200 GiB |
| node2 | follower | | | 16/16, SMT off | 200 GiB |
| node3 | 4 gateways + 4 benches | | | 16/16, SMT off | 100 GiB |
| jumpbox | controller + QuestDB 10.2.0 | | | 16/16, SMT off | 300 GiB |

## Deviations

- (what changed before or during the run, and why)

## Artifact sizes

- archive recordings are not committed; sizes/hashes only:
  - (fill from counters/disk-*.txt)
- QuestDB data directory is not committed; sizes/hashes only:
EOF
}

check() {
    local problems=0
    [ -f "$DIR/preflight/run-cluster-list.txt" ] || { echo "missing preflight/run-cluster-list.txt" >&2; problems=1; }
    [ -d "$DIR/p1-discovery" ] || { echo "missing p1-discovery (run preflight first?)" >&2; problems=1; }
    for suite in suite1-abba suite2-single suite3-three suite4-questdb suite5-failover; do
        [ -d "$DIR/$suite" ] || { echo "missing $suite" >&2; problems=1; }
    done
    local size
    size=$(du -sm "$DIR" | awk '{print $1}')
    if [ "${size:-0}" -gt 50 ]; then
        echo "artifact directory is ${size} MiB; the PR cap is 50 MiB (exclude archive/packages)" >&2
        problems=1
    fi
    if grep -RIl --exclude='*.md' -E 'BEGIN (RSA |OPENSSH |EC |)PRIVATE KEY' "$DIR" >/tmp/cloud-bench-secrets 2>/dev/null; then
        echo "possible private key material:" >&2
        cat /tmp/cloud-bench-secrets >&2
        problems=1
    fi
    rm -f /tmp/cloud-bench-secrets
    write_run_info
    [ -f "$DIR/summary.csv" ] || { echo "missing summary.csv (fill the headline table)" >&2; problems=1; }
    [ "$problems" -eq 0 ] || exit 1
    "$HERE/artifacts.sh" checksums --run-dir "$DIR"
    echo "artifacts: $DIR is ready (size ${size} MiB)"
}

checksums() {
    ( cd "$DIR" && find . -type f ! -name checksums.sha256 -print0 \
        | sort -z | xargs -0 sha256sum > checksums.sha256 )
    echo "artifacts: wrote $DIR/checksums.sha256"
}

case "$COMMAND" in
    check) check ;;
    checksums) checksums ;;
    *) echo "usage: $0 check|checksums --run-dir DIR" >&2; exit 2 ;;
esac
