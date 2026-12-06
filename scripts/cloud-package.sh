#!/usr/bin/env bash
# Build the five-host package on the local machine. The cloud hosts have no
# external network, so every binary, shell script and (optionally) QuestDB/JDK
# travels in this tarball.
#
#   scripts/cloud-package.sh [--questdb TGZ] [--java TGZ] [--out DIR]
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
DEEPMSG=${DEEPBOOK_DEEPMSG_DIR:-$ROOT/../deepmsg}
PROFILE=release
OUT=${CLOUD_PACKAGE_OUT:-$ROOT/dist}
QUESTDB_TGZ=
JAVA_TGZ=
DPDK_RUST_DIR=${DPDK_RUST_DIR:-$ROOT/dist/dpdk-rust-bin}
DPDK_CPP_DIR=${DPDK_CPP_DIR:-$ROOT/dist/dpdk-cpp-bin}

while [ $# -gt 0 ]; do
    case "$1" in
        --questdb) QUESTDB_TGZ=$2; shift 2 ;;
        --java) JAVA_TGZ=$2; shift 2 ;;
        --dpdk-rust) DPDK_RUST_DIR=$2; shift 2 ;;
        --dpdk-cpp) DPDK_CPP_DIR=$2; shift 2 ;;
        --out) OUT=$2; shift 2 ;;
        *) echo "cloud-package: unknown option $1" >&2; exit 2 ;;
    esac
done

PIN=$(sed -nE 's/^deepmsg-.*rev = "([0-9a-f]+)".*/\1/p' "$ROOT/Cargo.toml" | sort -u)
[ "$(printf '%s\n' "$PIN" | grep -c .)" -eq 1 ] || {
    echo "cloud-package: Cargo.toml does not pin one deepmsg rev: [$PIN]" >&2
    exit 1
}
[ -d "$DEEPMSG" ] || { echo "cloud-package: no deepmsg at $DEEPMSG" >&2; exit 1; }

NAME=cloud-bench-$(date +%Y%m%d-%H%M%S)
STAGE=$OUT/$NAME
rm -rf "$STAGE"
mkdir -p "$STAGE/root/deepbook/deepmsg/target/$PROFILE" \
         "$STAGE/root/deepbook/deepbook/target/$PROFILE"

echo "== deepbook release binaries"
cargo build --release -p deepbook-gateway --bins
cargo build --release -p deepbook-bench --bins
cargo build --release -p deepbook-engine-cluster --bin engine-container
cargo build --release -p deepbook-questdb-sink --bin questdb-sink

for bin in fix-gateway ouch-gateway fix-bench ouch-bench fix-scenario engine-container questdb-sink; do
    cp "$ROOT/target/$PROFILE/$bin" "$STAGE/root/deepbook/deepbook/target/$PROFILE/$bin"
done

echo "== deepmsg binaries at $PIN"
# The checkout must be at the pin; the script builds a worktree if it is not.
DEEPBOOK_DEEPMSG_DIR=$DEEPMSG DEEPMSG_PROFILE=$PROFILE "$ROOT/scripts/deepmsg-deps.sh" build
for bin in deepmsg-archiving-media-driver deepmsg-cluster-node deepmsg-clustered-service-container \
           deepmsg-cluster-tool cnc-dump deepmsg-counters-exporter deepmsg-errorlog-exporter; do
    cp "$DEEPMSG/target/$PROFILE/$bin" "$STAGE/root/deepbook/deepmsg/target/$PROFILE/$bin"
done
cp "$DEEPMSG/target/$PROFILE/deepbook-deps.txt" "$STAGE/root/deepbook/deepmsg/target/$PROFILE/"

echo "== controller tree"
for path in deploy scripts benchmarks Cargo.toml Cargo.lock justfile schemas docs README.md; do
    if [ -e "$ROOT/$path" ]; then
        mkdir -p "$STAGE/root/deepbook/deepbook/$(dirname "$path")"
        cp -a "$ROOT/$path" "$STAGE/root/deepbook/deepbook/"
    fi
done
# The deployment scripts are executed, not sourced from a login shell; tar
# preserves the mode, so make sure it is set in the stage.
chmod +x "$STAGE/root/deepbook/deepbook/deploy/cloud-bench/"*.sh
chmod +x "$STAGE/root/deepbook/deepbook/scripts/cloud-"*.sh 2>/dev/null || true
# The per-run addresses and any local scratch file stay out of the package.
rm -f "$STAGE/root/deepbook/deepbook/deploy/cloud-bench/m8.env"

if [ -d "$DPDK_RUST_DIR" ]; then
    echo "== Rust deepmsg DPDK tree"
    mkdir -p "$STAGE/opt/deepmsg-dpdk/target/release"
    cp -a "$DPDK_RUST_DIR"/. "$STAGE/opt/deepmsg-dpdk/target/release/"
fi
if [ -d "$DPDK_CPP_DIR" ]; then
    echo "== C++ deepmsg-cpp DPDK tree"
    mkdir -p "$STAGE/opt/deepmsg-cpp-dpdk/bin"
    cp -a "$DPDK_CPP_DIR"/. "$STAGE/opt/deepmsg-cpp-dpdk/bin/"
fi
if [ -n "$QUESTDB_TGZ" ]; then
    mkdir -p "$STAGE/opt"
    cp "$QUESTDB_TGZ" "$STAGE/opt/questdb-10.2.0.tgz"
fi
if [ -n "$JAVA_TGZ" ]; then
    mkdir -p "$STAGE/opt"
    cp "$JAVA_TGZ" "$STAGE/opt/jdk-25.tgz"
fi

echo "== manifest"
# The manifest must not list itself: the redirection creates the file before
# find runs, so it would record a partially written checksum and every upload
# would fail the self-check.
( cd "$STAGE" && find . -type f ! -name MANIFEST.sha256 -print0 | sort -z | xargs -0 sha256sum > MANIFEST.sha256 )

TARBALL=$OUT/$NAME.tgz
tar --owner=0 --group=0 -C "$STAGE" -czf "$TARBALL" .
rm -rf "$STAGE"
sha256sum "$TARBALL" >"$TARBALL.sha256"
echo "cloud-package: $TARBALL"
echo "cloud-package: $(cut -d' ' -f1 "$TARBALL.sha256")"
