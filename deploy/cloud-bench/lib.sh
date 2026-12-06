#!/usr/bin/env bash
# Shared helpers for the cloud-bench campaign.
#
# The member lifecycle stays in deploy/cluster-4host/run-cluster.sh; this
# library only knows how to reach the five hosts, where the files are, and
# how to start/stop a small process on one of them. It deliberately does not
# extract or replace any function of run-cluster.sh (decision 2026-12-06).
set -euo pipefail

CLOUD_BENCH_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "$CLOUD_BENCH_DIR/../.." && pwd)
CLUSTER_RIG_DIR=$REPO_ROOT/deploy/cluster-4host

if [ ! -f "$CLOUD_BENCH_DIR/m8.env" ]; then
    echo "cloud-bench: missing $CLOUD_BENCH_DIR/m8.env" >&2
    echo "  cp deploy/cloud-bench/m8.env.example deploy/cloud-bench/m8.env" >&2
    echo "  and edit the five addresses before running anything." >&2
    exit 1
fi

# hosts.env holds the defaults; m8.env overrides them. `set -a` exports the
# assignments so run-cluster.sh, which is a child process, sees the same
# topology.
set -a
# shellcheck source=../cluster-4host/hosts.env
. "$CLUSTER_RIG_DIR/hosts.env"
# shellcheck source=./m8.env
. "$CLOUD_BENCH_DIR/m8.env"
set +a

BASE=${CLUSTER_BASE_PORT:?}
FIX_PORT=$((BASE + 50))
RECORDS_ROOT=$REPO_ROOT/benchmarks/2026-12-m8-cloud/records

cb_die() { echo "cloud-bench: $*" >&2; exit 1; }
cb_note() { printf '== %s\n' "$*" >&2; }

# --- hosts -----------------------------------------------------------------

cb_member_host() { # <0|1|2>
    local v="CLUSTER_NODE${1}_SSH"
    printf '%s' "${!v:?CLUSTER_NODE${1}_SSH is not set}"
}

cb_client_host() { printf '%s' "${CLUSTER_CLIENT_SSH:?}"; }
cb_jump_host() { printf '%s' "${CLUSTER_JUMP_SSH:?}"; }

cb_ip() { printf '%s' "${1#*@}"; }
cb_member_ip() { cb_ip "$(cb_member_host "$1")"; }
cb_client_ip() { cb_ip "$(cb_client_host)"; }
cb_jump_ip() { cb_ip "$(cb_jump_host)"; }

# The data plane's addresses. On the c9i nodes the control and data NICs are
# different; on a single-VPC rig the data value falls back to the control one.
cb_member_data_ip() {
    local v="CLUSTER_NODE${1}_DATA_IP"
    printf '%s' "${!v:-$(cb_member_ip "$1")}"
}
cb_client_data_ip() { printf '%s' "${CLUSTER_CLIENT_DATA_IP:-$(cb_client_ip)}"; }

# --- paths -----------------------------------------------------------------

cb_member_dir() { printf '%s/member%s' "$CLUSTER_RUN_ROOT" "$1"; }
cb_member_cluster_dir() { printf '%s/cluster' "$(cb_member_dir "$1")"; }
cb_member_driver_dir() { printf '%s/member%s/aeron' "$CLUSTER_DRIVER_ROOT" "$1"; }
cb_client_dir() { printf '%s/client' "$CLUSTER_RUN_ROOT"; }
cb_client_driver_dir() { printf '%s/client/aeron' "$CLUSTER_DRIVER_ROOT"; }
cb_sink_dir() { printf '%s' "$CLUSTER_SINK_CHECKPOINT_DIR"; }

cb_seats_file() { printf '%s' "$CLUSTER_SEATS_FILE"; }

cb_ingress_endpoints() {
    # Suite 2 is a one-member cluster; every other suite has the three
    # members run-cluster.sh starts. The endpoint list follows this count.
    local i out= members=${CLUSTER_MEMBERS:-3}
    for ((i = 0; i < members; i++)); do
        out+="${i}=$(cb_member_data_ip "$i"):$((BASE + i)),"
    done
    printf '%s' "${out%,}"
}

# --- ssh / scp -------------------------------------------------------------

cb_ssh() { # <target> <command...>
    local target=$1
    shift
    ssh -o BatchMode=yes -o ConnectTimeout=10 -o StrictHostKeyChecking=accept-new \
        "$target" "$@"
}

cb_scp_to() { # <local> <target> <remote-path>
    scp -q -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$1" "$2:$3"
}

cb_scp_from() { # <target> <remote-path> <local>
    scp -q -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$1:$2" "$3"
}

cb_install_script() { # <target> <local-script> <remote-path>
    local target=$1 local_script=$2 remote=$3
    cb_ssh "$target" "mkdir -p '$(dirname "$remote")'"
    cb_scp_to "$local_script" "$target" "$remote"
    cb_ssh "$target" "chmod +x '$remote'"
}

cb_daemon() { # <target> <remote-script> <remote-log> <remote-pid>
    local target=$1 script=$2 log=$3 pid=$4
    cb_ssh "$target" "mkdir -p '$(dirname "$log")' '$(dirname "$pid")'; \
        nohup bash '$script' >'$log' 2>&1 & echo \$! >'$pid'"
}

cb_kill_pidfile() { # <target> <remote-pidfile>
    local target=$1 pid=$2
    cb_ssh "$target" "if [ -s '$pid' ]; then kill -TERM \$(cat '$pid') 2>/dev/null || true; \
        for _ in \$(seq 1 50); do kill -0 \$(cat '$pid') 2>/dev/null || break; sleep 0.1; done; \
        kill -KILL \$(cat '$pid') 2>/dev/null || true; rm -f '$pid'; fi" || true
}

cb_wait_line() { # <target> <remote-file> <grep-pattern> <seconds>
    local target=$1 file=$2 pattern=$3 deadline=$((SECONDS + $4))
    while [ "$SECONDS" -lt "$deadline" ]; do
        if cb_ssh "$target" "grep -q -- '$pattern' '$file' 2>/dev/null" 2>/dev/null; then
            return 0
        fi
        sleep 0.2
    done
    echo "cloud-bench: '$pattern' never appeared in $file on $target" >&2
    cb_ssh "$target" "tail -30 '$file' 2>/dev/null" >&2 || true
    return 1
}

# --- checks ----------------------------------------------------------------

cb_assert_16_cores() { # <target>
    local target=$1 nproc cores threads
    nproc=$(cb_ssh "$target" "nproc")
    cores=$(cb_ssh "$target" "lscpu -p=CPU,CORE | grep -v '^#' | awk -F, '{print \$2}' | sort -u | wc -l")
    threads=$(cb_ssh "$target" "lscpu | awk -F: '/Thread\\(s\\) per core/ {gsub(/[^0-9]/,\"\",\$2); print \$2}'")
    if [ "$nproc" != "16" ] || [ "$cores" != "16" ] || [ "$threads" != "1" ]; then
        cb_die "$target is not 16 physical cores / 1 thread per core (nproc=$nproc cores=$cores threads=$threads); the campaign's pinning assumes 16 cores and SMT off"
    fi
}

cb_assert_free_gb() { # <target> <path> <minimum-gb>
    local target=$1 path=$2 minimum=$3 avail
    avail=$(cb_ssh "$target" "df -P -BG '$path' | tail -1 | awk '{gsub(/G/,\"\",\$4); print \$4}'")
    if [ -z "$avail" ] || [ "$avail" -lt "$minimum" ]; then
        cb_die "$target:$path has ${avail:-?} GiB free; the campaign needs at least ${minimum} GiB"
    fi
}

cb_assert_port_free() { # <target> <port>
    local target=$1 port=$2
    if cb_ssh "$target" "ss -ltn | awk '{print \$4}' | grep -Eq '[:.]$port\$'" 2>/dev/null; then
        cb_die "$target already has a listener on :$port"
    fi
}

cb_sha256() { # <target> <path>
    cb_ssh "$1" "sha256sum '$2' | awk '{print \$1}'"
}

# --- run / records ---------------------------------------------------------

cb_run_cluster() { # <run-cluster.sh arguments...>
    cb_note "run-cluster.sh $*"
    "$CLUSTER_RIG_DIR/run-cluster.sh" "$@"
}

cb_new_run() {
    RUN_ID=${RUN_ID:-$(date +%Y%m%d-%H%M%S)}
    RUN_DIR=$RECORDS_ROOT/$RUN_ID
    mkdir -p "$RUN_DIR"/{fingerprint,preflight,logs}
    export RUN_ID RUN_DIR
    cb_note "run $RUN_ID -> $RUN_DIR"
}

cb_case_dir() { # <suite> <case>
    local dir=$RUN_DIR/$1/$2
    mkdir -p "$dir"
    printf '%s' "$dir"
}

cb_save_cmd() { # <case-dir>
    {
        echo "run_id=$RUN_ID"
        echo "date=$(date -Is)"
        echo "commit=$(git -C "$REPO_ROOT" rev-parse HEAD 2>/dev/null || echo unknown)"
        echo "deepmsg_pin=$(sed -nE 's/^deepmsg-.*rev = "([0-9a-f]+)".*/\1/p' "$REPO_ROOT/Cargo.toml" 2>/dev/null | sort -u)"
        echo "base_port=$BASE"
        echo "ingress_endpoints=$(cb_ingress_endpoints)"
    } >"$1/case.env"
}

cb_require_tools() {
    local tool
    for tool in ssh scp curl sha256sum tar; do
        command -v "$tool" >/dev/null 2>&1 || cb_die "missing local tool: $tool"
    done
}
