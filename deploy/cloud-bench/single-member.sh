#!/usr/bin/env bash
# Suite 2's one-member cluster. cluster-4host/run-cluster.sh is deliberately
# fixed at three members, so this script writes the same member.properties
# shape with one member and starts it through member-node.sh. The client
# driver and the gateways are the campaign's usual ones.
#
#   deploy/cloud-bench/single-member.sh up|down|status
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

NODE=0
HOST=$(cb_member_host "$NODE")
IP=$(cb_member_data_ip "$NODE")
DIR=$(cb_member_dir "$NODE")
DRIVER=$(cb_member_driver_dir "$NODE")
CLIENT=$(cb_client_host)
CDIR=$(cb_client_dir)

members_string="$NODE,$IP:$BASE,$IP:$((BASE + 10)),$IP:$((BASE + 20)),$IP:0,$IP:$((BASE + 40))"

write_properties() {
    local tmp
    tmp=$(mktemp)
    cat >"$tmp" <<EOF
member_id=$NODE
node_id=node$NODE
host=$IP
cluster_id=$CLUSTER_ID
members=$members_string
driver_dir=$DRIVER
archive_dir=$DIR/archive
cluster_dir=$DIR/cluster
driver=$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-archiving-media-driver
cluster_node=$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-cluster-node
container=$CLUSTER_DEEPBOOK_DIR/target/release/engine-container
cnc_dump=$CLUSTER_DEEPMSG_DIR/target/release/cnc-dump
archive_control=aeron:udp?endpoint=$IP:$((BASE + 40))
ingress_channel=aeron:udp?term-length=128k|endpoint=$IP:$BASE
consensus_channel=aeron:udp?term-length=128k|endpoint=$IP:$((BASE + 10))
threading_mode=$CLUSTER_THREADING_MODE
driver_conductor_cpu=$CLUSTER_DRIVER_CONDUCTOR_CPU
driver_sender_cpu=$CLUSTER_DRIVER_SENDER_CPU
driver_receiver_cpu=$CLUSTER_DRIVER_RECEIVER_CPU
cm_cpu=$CLUSTER_CM_CPU
container_cpu=$CLUSTER_CONTAINER_CPU
heartbeat_timeout=$CLUSTER_HEARTBEAT
image_liveness=${CLUSTER_IMAGE_LIVENESS:-}
election_timeout=$CLUSTER_ELECTION_TIMEOUT
appointed_leader=$NODE
engine_symbol=$CLUSTER_ENGINE_SYMBOL
engine_max_orders=$CLUSTER_ENGINE_MAX_ORDERS
engine_recent_window=$CLUSTER_ENGINE_RECENT_WINDOW
media=${CLUSTER_MEDIA:-udp}
dpdk_pci=${CLUSTER_DPDK_PCI:-}
dpdk_prefix=${CLUSTER_DPDK_PREFIX:-24}
dpdk_eal_args=${CLUSTER_DPDK_EAL_ARGS:-}
dpdk_ephemeral_ports=${CLUSTER_DPDK_EPHEMERAL_PORTS:-24600-24700}
dpdk_mempool_size=${CLUSTER_DPDK_MEMPOOL_SIZE:-65535}
dpdk_static_neighbours=${CLUSTER_DPDK_STATIC_NEIGHBOURS:-}
log_dir=$CLUSTER_LOG_DIR
log_level=$CLUSTER_LOG_LEVEL
log_roll=$CLUSTER_LOG_ROLL
EOF
    cb_ssh "$HOST" "mkdir -p '$DIR'"
    cb_scp_to "$tmp" "$HOST" "$DIR/member.properties"
    cb_scp_to "$REPO_ROOT/deploy/cluster-4host/member-node.sh" "$HOST" "$DIR/member-node.sh"
    rm -f "$tmp"
}

client_driver_start() {
    local tmp
    tmp=$(mktemp)
    cat >"$tmp" <<EOF
#!/usr/bin/env bash
set -euo pipefail
exec taskset -c $CLUSTER_CLIENT_CPU '$CLUSTER_CLIENT_DEEPMSG_DIR/target/release/deepmsg-archiving-media-driver' \\
    -Ddeepmsg.dir='$CLUSTER_DRIVER_ROOT/client/aeron' \\
    -Daeron.dir='$CLUSTER_DRIVER_ROOT/client/aeron' \\
    -Ddeepmsg.dir.delete.on.start=false -Daeron.dir.delete.on.start=false \\
    -Daeron.archive.dir='$CDIR/archive' \\
    -Daeron.archive.control.channel='aeron:udp?endpoint=$(cb_client_data_ip):$((BASE + 43))' \\
    -Daeron.archive.control.response.stream.id=20 \\
    -Daeron.archive.local.control.channel='aeron:ipc?term-length=64k' \\
    -Daeron.archive.local.control.stream.id=10 \\
    -Daeron.threading.mode='$CLUSTER_THREADING_MODE'
EOF
    cb_install_script "$CLIENT" "$tmp" "$CDIR/driver.sh"
    rm -f "$tmp"
    cb_ssh "$CLIENT" "mkdir -p '$CLUSTER_DRIVER_ROOT/client/aeron' '$CDIR/archive'"
    cb_daemon "$CLIENT" "$CDIR/driver.sh" "$CDIR/driver.log" "$CDIR/driver.pid"
    cb_wait_line "$CLIENT" "$CDIR/driver.log" 'archive running' 20 || true
    cb_ssh "$CLIENT" "for _ in \$(seq 1 100); do test -f '$CLUSTER_DRIVER_ROOT/client/aeron/cnc.dat' && exit 0; sleep 0.1; done; exit 1"
}

up() {
    write_properties
    if [ "${CLUSTER_MEDIA:-udp}" = "dpdk" ]; then "$HERE/dpdk.sh" bind "$NODE"; fi
    cb_note "single-member cluster on node$NODE"
    cb_ssh "$HOST" "cd '$DIR' && bash member-node.sh start '$DIR'" || cb_die "member-node.sh failed"
    cb_ssh "$HOST" "for _ in \$(seq 1 600); do test -s '$DIR/up' && exit 0; sleep 0.2; done; exit 1" \
        || cb_die "member0 never wrote its up file"
    cb_ssh "$HOST" "'$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-cluster-tool' \
        -Daeron.dir='$DRIVER' '$DIR/cluster' is-leader" >/dev/null \
        || cb_die "member0 did not become leader"
    client_driver_start
    export CLUSTER_MEMBERS=1
    "$HERE/gateways.sh" start
    cb_note "single-member suite ready"
}

down() {
    "$HERE/gateways.sh" stop || true
    cb_kill_pidfile "$CLIENT" "$CDIR/driver.pid"
    cb_ssh "$HOST" "cd '$DIR' && bash member-node.sh stop '$DIR'" || true
    if [ "${CLUSTER_MEDIA:-udp}" = "dpdk" ]; then "$HERE/dpdk.sh" unbind "$NODE" || true; fi
}

status() {
    cb_ssh "$HOST" "test -s '$DIR/up' && echo 'member0 up' || echo 'member0 down'"
    cb_ssh "$CLIENT" "test -s '$CDIR/driver.pid' && kill -0 \$(cat '$CDIR/driver.pid') && echo 'client driver up' || echo 'client driver down'"
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    status) status ;;
    *) echo "usage: $0 up|down|status" >&2; exit 2 ;;
esac
