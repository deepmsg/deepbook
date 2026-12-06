#!/usr/bin/env bash
# DPDK on the members' data NICs. The gateways and benches stay on the kernel;
# only members 0..2 give their data port to the DPDK driver.
#
#   deploy/cloud-bench/dpdk.sh deploy      # libs, huge pages, binary checks
#   deploy/cloud-bench/dpdk.sh bind [N]    # member N (default: all) eth1 -> vfio
#   deploy/cloud-bench/dpdk.sh unbind [N]  # virtio back, data address restored
#   deploy/cloud-bench/dpdk.sh status
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

IFACE=${CLUSTER_DPDK_IFACE:-eth1}
PCI=${CLUSTER_DPDK_PCI:-0000:00:06.0}
PREFIX=${CLUSTER_DPDK_PREFIX:-24}
HUGEPAGES=${CLUSTER_DPDK_HUGEPAGES:-2048}
RUST_BIN=/opt/deepmsg-dpdk/target/release
CPP_BIN=${CLUSTER_CPP_DPDK_DIR:-/opt/deepmsg-cpp-dpdk/bin}

members() {
    # 0..2 are the cluster members; 3 is the client host (node3). The client
    # joins the DPDK data plane when the campaign's client media is dpdk.
    if [ "${1:-}" = "" ]; then printf '0 1 2 3'; else printf '%s' "$1"; fi
}

host_for() { # <member|3>
    if [ "$1" = 3 ]; then cb_client_host; else cb_member_host "$1"; fi
}

data_ip_for() { # <member|3>
    if [ "$1" = 3 ]; then cb_client_data_ip; else cb_member_data_ip "$1"; fi
}

deploy_one() { # <member>
    local host
    host=$(host_for "$1")
    cb_ssh "$host" "set -e
        if ! command -v dpdk-devbind.py >/dev/null 2>&1; then
            apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq dpdk
        fi
        command -v dpdk-devbind.py >/dev/null
        modprobe vfio-pci 2>/dev/null || true
        if [ -e /sys/module/vfio/parameters/enable_unsafe_noiommu_mode ]; then
            echo 1 > /sys/module/vfio/parameters/enable_unsafe_noiommu_mode
        fi
        sysctl -qw vm.nr_hugepages=$HUGEPAGES
        test -x '$RUST_BIN/deepmsg-archiving-media-driver'
        test -x '$RUST_BIN/deepmsg-driver'
        test -x '$RUST_BIN/deepmsg-archive'
        missing=\$(ldd '$RUST_BIN/deepmsg-archiving-media-driver' | awk '/not found/ {print \$1}')
        [ -z \"\$missing\" ] || { echo \"Rust DPDK driver missing libs: \$missing\"; exit 1; }
        nm -a '$RUST_BIN/deepmsg-archiving-media-driver' | grep -q rte_eal_init
        missing=\$(ldd '$RUST_BIN/deepmsg-driver' | awk '/not found/ {print \$1}')
        [ -z \"\$missing\" ] || { echo \"Rust separate driver missing libs: \$missing\"; exit 1; }
        nm -a '$RUST_BIN/deepmsg-driver' | grep -q rte_eal_init
        if [ -x '$CPP_BIN/deepmsg-cluster-node' ]; then
            missing=\$(ldd '$CPP_BIN/deepmsg-cluster-node' | awk '/not found/ {print \$1}')
            [ -z \"\$missing\" ] || { echo \"C++ DPDK node missing libs: \$missing\"; exit 1; }
            nm -a '$CPP_BIN/deepmsg-cluster-node' | grep -q rte_eal_init
        fi
        echo 'dpdk deploy ok'"
}

bind_one() { # <member>
    local host cidr
    host=$(host_for "$1")
    cidr="$(data_ip_for "$1")/$PREFIX"
    cb_ssh "$host" "set -e
        . /dev/null
        modprobe vfio-pci 2>/dev/null || true
        [ ! -e /sys/module/vfio/parameters/enable_unsafe_noiommu_mode ] || \
            echo 1 > /sys/module/vfio/parameters/enable_unsafe_noiommu_mode
        ip link set '$IFACE' down
        dpdk-devbind.py -b vfio-pci '$PCI'
        dpdk-devbind.py -s | grep '$PCI'
        test \$(( \$(awk '/HugePages_Free/ {print \$2}' /proc/meminfo) )) -ge 512
        echo 'bound $PCI (was $cidr)'"
}

unbind_one() { # <member>
    local host cidr
    host=$(host_for "$1")
    cidr="$(data_ip_for "$1")/$PREFIX"
    cb_ssh "$host" "set -e
        if dpdk-devbind.py -s 2>/dev/null | grep -q '$PCI.*vfio-pci'; then
            dpdk-devbind.py -b virtio-pci '$PCI' || true
            sleep 2
        fi
        ip link set '$IFACE' up
        ip addr replace '$cidr' dev '$IFACE'
        ip -4 -br addr show '$IFACE'"
}

status_one() { # <member>
    local host
    host=$(host_for "$1")
    cb_ssh "$host" "set -e
        echo '== member $1'
        dpdk-devbind.py -s 2>/dev/null | grep '$PCI' || echo 'not in dpdk-devbind'
        awk '/HugePages_Total|HugePages_Free/ {print}' /proc/meminfo
        test -x '$RUST_BIN/deepmsg-archiving-media-driver' && echo 'rust dpdk ok' || echo 'rust dpdk MISSING'
        test -x '$RUST_BIN/deepmsg-driver' && echo 'rust separate driver ok' || echo 'rust separate driver MISSING'
        test -x '$RUST_BIN/deepmsg-archive' && echo 'rust archive ok' || echo 'rust archive MISSING'
        test -x '$CPP_BIN/deepmsg-cluster-node' && echo 'cpp dpdk ok' || echo 'cpp dpdk MISSING'"
}

case "${1:-}" in
    deploy)
        for m in $(members "${2:-}"); do deploy_one "$m"; done
        ;;
    bind)
        for m in $(members "${2:-}"); do bind_one "$m"; done
        ;;
    unbind)
        for m in $(members "${2:-}"); do unbind_one "$m"; done
        ;;
    status)
        for m in $(members); do status_one "$m"; done
        ;;
    *)
        echo "usage: $0 deploy|bind [N]|unbind [N]|status" >&2
        exit 2
        ;;
esac
