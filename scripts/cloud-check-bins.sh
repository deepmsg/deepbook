#!/usr/bin/env bash
# Verify the package on the five hosts: every expected binary is present and
# executable, and the P0.5 surfaces the campaign scripts call are in --help.
#
#   scripts/cloud-check-bins.sh --hosts "root@a root@b ..." [--client root@c] \
#       [--jump root@j]
set -euo pipefail

HOSTS=
CLIENT=
JUMP=
while [ $# -gt 0 ]; do
    case "$1" in
        --hosts) HOSTS=$2; shift 2 ;;
        --client) CLIENT=$2; shift 2 ;;
        --jump) JUMP=$2; shift 2 ;;
        *) echo "cloud-check-bins: unknown option $1" >&2; exit 2 ;;
    esac
done
[ -n "$HOSTS" ] || { echo "cloud-check-bins: --hosts is required" >&2; exit 2; }

fail=0
need() { # <host> <path>
    if ! ssh -o BatchMode=yes "$1" "test -x '$2'"; then
        echo "missing on $1: $2" >&2
        fail=1
    fi
}

for host in $HOSTS; do
    for bin in deepmsg-archiving-media-driver deepmsg-cluster-node deepmsg-cluster-tool cnc-dump; do
        need "$host" "/root/deepbook/deepmsg/target/release/$bin"
    done
    for bin in deepmsg-archiving-media-driver deepmsg-driver deepmsg-archive deepmsg-cluster-node deepmsg-cluster-tool cnc-dump; do
        need "$host" "/opt/deepmsg-dpdk/target/release/$bin"
    done
    for bin in deepmsg-cluster-node deepmsg-media-driver; do
        need "$host" "/opt/deepmsg-cpp-dpdk/bin/$bin"
    done
    need "$host" /root/deepbook/deepbook/target/release/engine-container
done

if [ -n "$CLIENT" ]; then
    for bin in ouch-gateway fix-gateway ouch-bench fix-bench; do
        need "$CLIENT" "/root/deepbook/deepbook/target/release/$bin"
    done
    ssh -o BatchMode=yes "$CLIENT" \
        "'/root/deepbook/deepbook/target/release/ouch-bench' --help" \
        | grep -q -- '--seats' || { echo "ouch-bench has no --seats" >&2; fail=1; }
    ssh -o BatchMode=yes "$CLIENT" \
        "'/root/deepbook/deepbook/target/release/ouch-bench' --help" \
        | grep -q -- '--workload' || { echo "ouch-bench has no --workload" >&2; fail=1; }
    ssh -o BatchMode=yes "$CLIENT" \
        "'/root/deepbook/deepbook/target/release/ouch-gateway' --help" \
        | grep -q -- '--metrics-bind' || { echo "ouch-gateway has no --metrics-bind" >&2; fail=1; }
fi

# The sink is on node1; the caller passes it as one of --hosts or via --client
# if node1 is also the client. Check every host that has it.
for host in $HOSTS $CLIENT; do
    [ -n "$host" ] || continue
    if ssh -o BatchMode=yes "$host" "test -x /root/deepbook/deepbook/target/release/questdb-sink" 2>/dev/null; then
        ssh -o BatchMode=yes "$host" \
            "'/root/deepbook/deepbook/target/release/questdb-sink' --help" \
            | grep -q -- '--follow' || { echo "questdb-sink on $host has no --follow" >&2; fail=1; }
    fi
done

if [ -n "$JUMP" ]; then
    ssh -o BatchMode=yes "$JUMP" "test -x /opt/jdk-25/bin/java" \
        || { echo "missing Java 25 on $JUMP" >&2; fail=1; }
    ssh -o BatchMode=yes "$JUMP" "test -x /opt/questdb-10.2.0/questdb.sh" \
        || { echo "missing QuestDB 10.2.0 on $JUMP" >&2; fail=1; }
fi

# The DPDK trees must actually link DPDK. A normal build copied into the DPDK
# directory would pass the file check and then fall back to the kernel.
for host in $HOSTS; do
    for bin in /opt/deepmsg-dpdk/target/release/deepmsg-archiving-media-driver \
               /opt/deepmsg-dpdk/target/release/deepmsg-driver \
               /opt/deepmsg-cpp-dpdk/bin/deepmsg-cluster-node; do
        if ssh -o BatchMode=yes "$host" "test -x '$bin'" 2>/dev/null; then
            ssh -o BatchMode=yes "$host" "nm -a '$bin' | grep -q rte_eal_init" \
                || { echo "$bin on $host does not link DPDK" >&2; fail=1; }
        fi
    done
done

[ "$fail" -eq 0 ] || exit 1
echo "cloud-check-bins: ok"
