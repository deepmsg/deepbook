#!/usr/bin/env bash
# Suite 2's one-member cluster. cluster-4host/run-cluster.sh is deliberately
# fixed at three members, so this script writes the same member.properties
# shape with one member and starts it through member-node.sh. The client
# driver and the gateways are the campaign's usual ones.
#
# On DPDK the member runs the split media driver + archive (the combined
# archiving driver never hands the DPDK stack to its conductor), the archive's
# control channel lives on the management NIC (the data NIC is gone from the
# kernel once it is bound to vfio), and the client host's own driver is the
# split media driver with the same DPDK arguments as run-cluster.sh's.
#
#   deploy/cloud-bench/single-member.sh up|down|status
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

NODE=0
HOST=$(cb_member_host "$NODE")
IP=$(cb_member_data_ip "$NODE")
MGMT_IP=${CLUSTER_NODE0_SSH#*@}
DIR=$(cb_member_dir "$NODE")
DRIVER=$(cb_member_driver_dir "$NODE")
CLIENT=$(cb_client_host)
CDIR=$(cb_client_dir)
MEDIA=${CLUSTER_MEDIA:-udp}

members_string="$NODE,$IP:$BASE,$IP:$((BASE + 10)),$IP:$((BASE + 20)),$IP:0,$IP:$((BASE + 40))"

write_properties() {
    local tmp driver_block threading
    if [ "$MEDIA" = "dpdk" ]; then
        # The combined archiving driver never hands the DPDK stack to its
        # conductor. The separate media driver opens the port; the archive
        # attaches to it.
        driver_block="driver=$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-driver
archive=$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-archive
archive_cpu=${CLUSTER_ARCHIVE_CPU:-4,5,6}
archive_threading=DEDICATED"
        threading=DEDICATED
    else
        driver_block="driver=$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-archiving-media-driver
archive_threading=DEDICATED"
        threading=$CLUSTER_THREADING_MODE
    fi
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
$driver_block
cluster_node=$CLUSTER_DEEPMSG_DIR/target/release/deepmsg-cluster-node
container=$CLUSTER_DEEPBOOK_DIR/target/release/engine-container
cnc_dump=$CLUSTER_DEEPMSG_DIR/target/release/cnc-dump
archive_control=aeron:udp?endpoint=$MGMT_IP:$((BASE + 40))
ingress_channel=aeron:udp?term-length=128k|endpoint=$IP:$BASE
consensus_channel=aeron:udp?term-length=128k|endpoint=$IP:$((BASE + 10))
threading_mode=$threading
driver_cpus=${CLUSTER_DRIVER_CPUS:-}
driver_conductor_cpu=$CLUSTER_DRIVER_CONDUCTOR_CPU
driver_sender_cpu=$CLUSTER_DRIVER_SENDER_CPU
driver_receiver_cpu=$CLUSTER_DRIVER_RECEIVER_CPU
driver_timer_interval=${CLUSTER_DRIVER_TIMER_INTERVAL:-}
cm_cpu=$CLUSTER_CM_CPU
container_cpu=$CLUSTER_CONTAINER_CPU
heartbeat_timeout=$CLUSTER_HEARTBEAT
image_liveness=${CLUSTER_IMAGE_LIVENESS:-}
election_timeout=$CLUSTER_ELECTION_TIMEOUT
leader_heartbeat_interval=${CLUSTER_LEADER_HEARTBEAT_INTERVAL:-}
election_status_interval=${CLUSTER_ELECTION_STATUS_INTERVAL:-}
session_timeout=${CLUSTER_SESSION_TIMEOUT:-}
termination_timeout=${CLUSTER_TERMINATION_TIMEOUT:-}
startup_canvass_timeout=${CLUSTER_STARTUP_CANVASS_TIMEOUT:-}
archive_message_timeout=${CLUSTER_ARCHIVE_MESSAGE_TIMEOUT:-}
archive_retry_attempts=${CLUSTER_ARCHIVE_RETRY_ATTEMPTS:-}
archive_connect_timeout=${CLUSTER_ARCHIVE_CONNECT_TIMEOUT:-}
client_liveness_timeout=${CLUSTER_CLIENT_LIVENESS_TIMEOUT:-}
appointed_leader=$NODE
engine_symbol=$CLUSTER_ENGINE_SYMBOL
engine_max_orders=$CLUSTER_ENGINE_MAX_ORDERS
engine_recent_window=$CLUSTER_ENGINE_RECENT_WINDOW
diag=${CLUSTER_DIAG:-}
media=$MEDIA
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
    local tmp media threading bin cdir neighbours
    media=${CLUSTER_CLIENT_MEDIA:-$MEDIA}
    threading=${CLUSTER_CLIENT_THREADING_MODE:-$CLUSTER_THREADING_MODE}
    bin=$CLUSTER_CLIENT_DEEPMSG_DIR/target/release
    cdir=$CLUSTER_DRIVER_ROOT/client/aeron
    tmp=$(mktemp)
    {
        echo '#!/usr/bin/env bash'
        echo 'set -euo pipefail'
        if [ "$media" = "dpdk" ]; then
            echo 'export AERON_UDP_CHANNEL_TRANSPORT_BINDINGS_MEDIA=dpdk'
        fi
        # The combined archiving driver refuses DEDICATED (it runs the driver
        # and the archive on one thread); the campaign's client is the split
        # media driver, and the client never carries an archive.
        echo "exec taskset -c ${CLUSTER_CLIENT_DRIVER_CPUS:--} '$bin/deepmsg-driver' \\"
        echo "    -Ddeepmsg.dir='$cdir' -Daeron.dir='$cdir' \\"
        echo "    -Ddeepmsg.dir.delete.on.start=false -Daeron.dir.delete.on.start=false \\"
        echo "    -Daeron.threading.mode='$threading' \\"
        echo "    -Daeron.conductor.idle.strategy=spin \\"
        echo "    -Daeron.sender.idle.strategy=spin \\"
        echo "    -Daeron.receiver.idle.strategy=spin \\"
        echo "    -Daeron.rcv.initial.window.length=2m \\"
        echo "    -Daeron.socket.so_sndbuf=2m \\"
        echo "    -Daeron.socket.so_rcvbuf=2m \\"
        if [ "$media" = "dpdk" ]; then
            local pci eal
            pci=${CLUSTER_CLIENT_DPDK_PCI:-${CLUSTER_DPDK_PCI:-0000:00:06.0}}
            eal=${CLUSTER_CLIENT_DPDK_EAL_ARGS:--a $pci --iova-mode=pa}
            echo "    -Ddeepmsg.dpdk.enabled=true \\"
            echo "    -Ddeepmsg.dpdk.port='$pci' \\"
            echo "    -Ddeepmsg.dpdk.eal.args='$eal' \\"
            echo "    -Ddeepmsg.dpdk.ipv4.address='$(cb_client_data_ip)/${CLUSTER_DPDK_PREFIX:-24}' \\"
            echo "    -Ddeepmsg.dpdk.ephemeral.ports='${CLUSTER_CLIENT_DPDK_EPHEMERAL_PORTS:-24700-24800}' \\"
            echo "    -Ddeepmsg.dpdk.mempool.size='${CLUSTER_CLIENT_DPDK_MEMPOOL_SIZE:-65535}' \\"
            neighbours=$(printf '%s' "${CLUSTER_CLIENT_DPDK_STATIC_NEIGHBOURS:-${CLUSTER_DPDK_STATIC_NEIGHBOURS:-}}" \
                | tr ',' '\n' | grep -v "^$(cb_client_data_ip)=" | paste -sd, -)
            if [ -n "$neighbours" ]; then
                echo "    -Ddeepmsg.dpdk.static.neighbours='$neighbours' \\"
            fi
        fi
        echo "    -Daeron.conductor.cpu.affinity='${CLUSTER_CLIENT_DRIVER_CONDUCTOR_CPU:-$CLUSTER_DRIVER_CONDUCTOR_CPU}' \\"
        echo "    -Daeron.sender.cpu.affinity='${CLUSTER_CLIENT_DRIVER_SENDER_CPU:-$CLUSTER_DRIVER_SENDER_CPU}' \\"
        echo "    -Daeron.receiver.cpu.affinity='${CLUSTER_CLIENT_DRIVER_RECEIVER_CPU:-$CLUSTER_DRIVER_RECEIVER_CPU}'"
    } >"$tmp"
    cb_install_script "$CLIENT" "$tmp" "$CDIR/driver.sh"
    rm -f "$tmp"
    cb_ssh "$CLIENT" "mkdir -p '$cdir'"
    cb_daemon "$CLIENT" "$CDIR/driver.sh" "$CDIR/driver.log" "$CDIR/driver.pid"
    cb_ssh "$CLIENT" "for _ in \$(seq 1 200); do test -f '$cdir/cnc.dat' && exit 0; sleep 0.1; done; exit 1"
}

up() {
    write_properties
    if [ "$MEDIA" = "dpdk" ]; then "$HERE/dpdk.sh" bind "0 3"; fi
    cb_note "single-member cluster on node$NODE"
    cb_ssh "$HOST" "cd '$DIR' && bash member-node.sh start '$DIR'" || cb_die "member-node.sh failed"
    cb_ssh "$HOST" "for _ in \$(seq 1 600); do test -f '$DIR/up' && exit 0; sleep 0.2; done; exit 1" \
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
    if [ "$MEDIA" = "dpdk" ]; then "$HERE/dpdk.sh" unbind "0 3" || true; fi
}

status() {
    cb_ssh "$HOST" "test -f '$DIR/up' && echo 'member0 up' || echo 'member0 down'"
    cb_ssh "$CLIENT" "test -s '$CDIR/driver.pid' && kill -0 \$(cat '$CDIR/driver.pid') && echo 'client driver up' || echo 'client driver down'"
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    status) status ;;
    *) echo "usage: $0 up|down|status" >&2; exit 2 ;;
esac
