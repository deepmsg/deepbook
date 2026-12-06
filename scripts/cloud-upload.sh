#!/usr/bin/env bash
# Ship one cloud-package tarball to the five hosts and verify its manifest.
# Run from the controller (the Jumpbox) or from a machine that can ssh to all
# five; the package is extracted under / (it contains root/deepbook/... and,
# when supplied, opt/...).
#
#   scripts/cloud-upload.sh --package dist/cloud-bench-<date>.tgz \
#       [--hosts "root@10.0.1.11 root@10.0.1.12 ..."]
set -euo pipefail

PKG=
HOSTS=${CLOUD_BENCH_HOSTS:-}
while [ $# -gt 0 ]; do
    case "$1" in
        --package) PKG=$2; shift 2 ;;
        --hosts) HOSTS=$2; shift 2 ;;
        *) echo "cloud-upload: unknown option $1" >&2; exit 2 ;;
    esac
done
[ -n "$PKG" ] && [ -f "$PKG" ] || { echo "cloud-upload: --package FILE is required" >&2; exit 2; }
[ -n "$HOSTS" ] || {
    echo "cloud-upload: set CLOUD_BENCH_HOSTS or --hosts (five ssh targets)" >&2
    exit 2
}
SHA=$(sha256sum "$PKG" | awk '{print $1}')
REMOTE=/root/deepbook-package.tgz

for host in $HOSTS; do
    echo "== $host"
    scp -q -o BatchMode=yes -o StrictHostKeyChecking=accept-new "$PKG" "$host:$REMOTE"
    ssh -o BatchMode=yes "$host" "test \"\$(sha256sum '$REMOTE' | cut -d' ' -f1)\" = '$SHA'"
    # The archive carries the staging machine's uid/gid and a ./root entry.
    # As root, --no-overwrite-dir keeps the existing /root metadata and
    # --no-same-owner makes the files root-owned; without both, extracting as
    # uid 1000 chowns /root and sshd's StrictModes then refuses root's key.
    ssh -o BatchMode=yes "$host" "mkdir -p /root/deepbook && \
        tar --no-same-owner --no-overwrite-dir -C / -xzf '$REMOTE' && \
        if [ -f /opt/questdb-10.2.0.tgz ]; then mkdir -p /opt && tar --no-same-owner -C /opt -xzf /opt/questdb-10.2.0.tgz; fi && \
        if [ -f /opt/jdk-25.tgz ]; then mkdir -p /opt && tar --no-same-owner -C /opt -xzf /opt/jdk-25.tgz; fi"
    # The tarball's manifest is under the extracted tree; verify it where it
    # landed.
    ssh -o BatchMode=yes "$host" "set -euo pipefail; \
        if [ -f /MANIFEST.sha256 ]; then cd /; fi; \
        if [ -f /root/deepbook/MANIFEST.sha256 ]; then cd /root/deepbook; fi; \
        if [ -f /root/deepbook/deepbook/MANIFEST.sha256 ]; then cd /root/deepbook/deepbook; fi; \
        if [ -f MANIFEST.sha256 ]; then sha256sum -c MANIFEST.sha256 >/dev/null; fi"
done
echo "cloud-upload: $SHA on $(printf '%s ' $HOSTS)"
