#!/usr/bin/env bash
# Preflight: prove the five hosts are the machines this campaign assumes
# before a single order is sent. Everything it learns is written under
# benchmarks/2026-12-m8-cloud/records/<run-id>/preflight/.
#
#   deploy/cloud-bench/preflight.sh [--run-id ID]
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

while [ $# -gt 0 ]; do
    case "$1" in
        --run-id) RUN_ID=$2; shift 2 ;;
        --help|-h) sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) cb_die "preflight: unknown option $1" ;;
    esac
done

cb_require_tools
cb_new_run
PRE=$RUN_DIR/preflight
mkdir -p "$PRE"

cb_note "fingerprints"
for i in 0 1 2; do
    cb_ssh "$(cb_member_host "$i")" \
        "mkdir -p '$CLUSTER_RUN_ROOT'; hostname; uname -a; lscpu; free -g; df -h /dev/shm '$CLUSTER_RUN_ROOT'" \
        >"$PRE/node$i.txt" 2>&1 || cb_die "cannot fingerprint node$i"
done
cb_ssh "$(cb_client_host)" "hostname; uname -a; lscpu; free -g; df -h /dev/shm" \
    >"$PRE/node3.txt" 2>&1 || cb_die "cannot fingerprint node3"
cb_ssh "$(cb_jump_host)" "hostname; uname -a; lscpu; free -g; df -h /dev/shm" \
    >"$PRE/jumpbox.txt" 2>&1 || cb_die "cannot fingerprint the Jumpbox"

cb_note "16 cores, SMT off"
for i in 0 1 2; do cb_assert_16_cores "$(cb_member_host "$i")"; done
cb_assert_16_cores "$(cb_client_host)"
cb_assert_16_cores "$(cb_jump_host)"

cb_note "disk headroom"
for i in 0 1 2; do
    cb_ssh "$(cb_member_host "$i")" "mkdir -p '$CLUSTER_RUN_ROOT'"
    cb_assert_free_gb "$(cb_member_host "$i")" "$CLUSTER_RUN_ROOT" 150
done
cb_ssh "$(cb_client_host)" "mkdir -p '$CLUSTER_RUN_ROOT'"
cb_assert_free_gb "$(cb_client_host)" "$CLUSTER_RUN_ROOT" 80
cb_ssh "$(cb_jump_host)" "mkdir -p '$CLUSTER_QUESTDB_DATA'"
cb_assert_free_gb "$(cb_jump_host)" "$CLUSTER_QUESTDB_DATA" "${CLUSTER_JUMP_DISK_MIN_GB:-250}"

cb_note "/dev/shm and driver room"
for target in "$(cb_member_host 0)" "$(cb_member_host 1)" "$(cb_member_host 2)" "$(cb_client_host)"; do
    avail=$(cb_ssh "$target" "df -BG /dev/shm | tail -1 | awk '{gsub(/G/,\"\",\$4); print \$4}'")
    [ "${avail:-0}" -ge 16 ] || cb_die "$target /dev/shm has ${avail:-?} GiB; need at least 16"
done

cb_note "perf and huge pages"
for i in 0 1 2; do
    {
        echo "perf_event_paranoid=$(cb_ssh "$(cb_member_host "$i")" "cat /proc/sys/kernel/perf_event_paranoid")"
        cb_ssh "$(cb_member_host "$i")" "grep -E 'HugePages_Total|Hugepagesize' /proc/meminfo"
    } >"$PRE/perf-node$i.txt" 2>&1
done

cb_note "RTT"
for i in 0 1 2; do
    cb_ssh "$(cb_member_host "$i")" "ping -c 3 -W 1 $(cb_member_ip 0)" \
        >"$PRE/rtt-node$i-to-node0.txt" 2>&1 || true
done
cb_ssh "$(cb_client_host)" "ping -c 3 -W 1 $(cb_member_ip 0)" \
    >"$PRE/rtt-node3-to-node0.txt" 2>&1 || true

cb_note "disk throughput (256 MiB, oflag=direct)"
for i in 0 1 2; do
    cb_ssh "$(cb_member_host "$i")" \
        "dd if=/dev/zero of='$CLUSTER_RUN_ROOT/.preflight-dd' bs=1M count=256 oflag=direct 2>&1; rm -f '$CLUSTER_RUN_ROOT/.preflight-dd'" \
        >"$PRE/dd-node$i.txt" 2>&1 || true
done
cb_ssh "$(cb_jump_host)" \
    "dd if=/dev/zero of='$CLUSTER_QUESTDB_DATA/.preflight-dd' bs=1M count=256 oflag=direct 2>&1; rm -f '$CLUSTER_QUESTDB_DATA/.preflight-dd'" \
    >"$PRE/dd-jumpbox.txt" 2>&1 || true

if [ "${CLUSTER_MEDIA:-udp}" = "dpdk" ]; then
    cb_note "DPDK media and the data NICs"
    "$HERE/dpdk.sh" deploy
    for i in 0 1 2 3; do
        if [ "$i" = 3 ]; then host=$(cb_client_host); else host=$(cb_member_host "$i"); fi
        cb_ssh "$host" "test -d '/sys/class/net/$CLUSTER_DPDK_IFACE'" \
            || cb_die "$host has no data interface $CLUSTER_DPDK_IFACE (still bound?)"
        cb_ssh "$host" "test \$(awk '/HugePages_Free/ {print \$2}' /proc/meminfo) -ge 512" \
            || cb_die "$host has fewer than 512 free huge pages"
    done
    if [ "${CLUSTER_CLIENT_MEDIA:-}" = "dpdk" ]; then
        cb_ssh "$(cb_client_host)" "test -x '$CLUSTER_CLIENT_DEEPMSG_DIR/target/release/deepmsg-driver'" \
            || cb_die "the client is missing the DPDK media driver"
    else
        cb_ssh "$(cb_client_host)" "test -x '$CLUSTER_CLIENT_DEEPMSG_DIR/target/release/deepmsg-archiving-media-driver'" \
            || cb_die "the client is missing its kernel deepmsg driver"
    fi
fi

cb_note "binaries and the P0.5 surfaces"
for i in 0 1 2; do
    host=$(cb_member_host "$i")
    for bin in deepmsg-archiving-media-driver deepmsg-cluster-node deepmsg-cluster-tool cnc-dump; do
        cb_ssh "$host" "test -x '$CLUSTER_DEEPMSG_DIR/target/release/$bin'" \
            || cb_die "$host is missing $CLUSTER_DEEPMSG_DIR/target/release/$bin"
    done
    cb_ssh "$host" "test -x '$CLUSTER_DEEPBOOK_DIR/target/release/engine-container'" \
        || cb_die "$host is missing engine-container"
    cb_sha256 "$host" "$CLUSTER_DEEPBOOK_DIR/target/release/engine-container" >>"$PRE/sha256.txt"
done
client=$(cb_client_host)
for bin in ouch-gateway fix-gateway ouch-bench fix-bench; do
    cb_ssh "$client" "test -x '$CLUSTER_DEEPBOOK_DIR/target/release/$bin'" \
        || cb_die "$client is missing $CLUSTER_DEEPBOOK_DIR/target/release/$bin"
done
cb_ssh "$(cb_member_host 1)" "test -x '$CLUSTER_DEEPBOOK_DIR/target/release/questdb-sink'" \
    || cb_die "node1 is missing questdb-sink"

# These are the P0.5 surfaces the scripts rely on. A clear failure here is
# better than a mystery at the first arm.
cb_ssh "$client" "'$CLUSTER_DEEPBOOK_DIR/target/release/ouch-bench' --help" >"$PRE/ouch-bench.help"
grep -q -- '--seats' "$PRE/ouch-bench.help" || cb_die "ouch-bench has no --seats (P0.5 not built)"
grep -q -- '--workload' "$PRE/ouch-bench.help" || cb_die "ouch-bench has no --workload (P0.5 not built)"
cb_ssh "$client" "'$CLUSTER_DEEPBOOK_DIR/target/release/ouch-gateway' --help" >"$PRE/ouch-gateway.help"
grep -q -- '--metrics-bind' "$PRE/ouch-gateway.help" || cb_die "ouch-gateway has no --metrics-bind (P0.5 not built)"
cb_ssh "$(cb_member_host 1)" "'$CLUSTER_DEEPBOOK_DIR/target/release/questdb-sink' --help" >"$PRE/questdb-sink.help" || true
grep -q -- '--follow' "$PRE/questdb-sink.help" || cb_die "questdb-sink has no --follow (P0.5 not built)"

cb_note "seats and ports"
cb_ssh "$client" "mkdir -p '$(dirname "$CLUSTER_SEATS_FILE")'"
cb_ssh "$(cb_member_host 1)" "mkdir -p '$(dirname "$CLUSTER_SEATS_FILE")'"
cb_scp_to "$(cb_seats_file)" "$client" "$CLUSTER_SEATS_FILE"
cb_scp_to "$(cb_seats_file)" "$(cb_member_host 1)" "$CLUSTER_SEATS_FILE"
cb_ssh "$client" "sha256sum '$CLUSTER_SEATS_FILE'" >>"$PRE/seats.txt"
cb_ssh "$(cb_member_host 1)" "sha256sum '$CLUSTER_SEATS_FILE'" >>"$PRE/seats.txt"
for port in 9881 9882 9883 9884 26880 26881 26882 26883 26884 "$CLUSTER_LEGACY_FIX_PORT"; do
    cb_assert_port_free "$client" "$port"
done

cb_note "QuestDB"
cb_ssh "$(cb_jump_host)" "'$CLUSTER_QUESTDB_JAVA' -version" >"$PRE/java.txt" 2>&1 \
    || cb_die "the Jumpbox has no Java at $CLUSTER_QUESTDB_JAVA"
cb_ssh "$(cb_jump_host)" "test -x '$CLUSTER_QUESTDB_HOME/questdb.sh'" \
    || cb_die "the Jumpbox has no QuestDB at $CLUSTER_QUESTDB_HOME"
cb_ssh "$(cb_jump_host)" "curl -sS -o /dev/null -w '%{http_code}\\n' 'http://127.0.0.1:9000/'" \
    >"$PRE/questdb-status.txt" 2>&1 || true

cb_note "cluster-4host view"
cb_run_cluster list >"$PRE/run-cluster-list.txt"
grep -q "ingress :$BASE" "$PRE/run-cluster-list.txt" \
    || cb_die "m8.env and run-cluster.sh disagree about the base port; see $PRE/run-cluster-list.txt"
grep -q "gateway       fix-gateway on :$CLUSTER_LEGACY_FIX_PORT" "$PRE/run-cluster-list.txt" \
    || cb_die "run-cluster.sh's FIX port is not $CLUSTER_LEGACY_FIX_PORT; update m8.env"

cb_note "preflight passed; artifacts in $PRE"
