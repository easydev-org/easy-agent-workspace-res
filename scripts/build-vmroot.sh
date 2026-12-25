#!/bin/bash
# Build a full Debian root filesystem (systemd as PID 1, guestd as a systemd
# service) and pack it into a 2 GiB sparse raw ext4 root disk for workspace-res
# systemd mode (-base-root / -rootfs).
#
# Usage: scripts/build-vmroot.sh <out-root.raw> [arch] [suite] [root-dir]
# Requires: debootstrap, mke2fs (e2fsprogs), root privileges, network.
set -euo pipefail
OUT=${1:-/work/base-root.raw}
ARCH=${2:-amd64}
SUITE=${3:-bookworm}
DIR=${4:-/work/vmroot}
HERE=$(cd "$(dirname "$0")/.." && pwd)
SIZE=${ROOT_DISK_SIZE:-2G}

if [ ! -x "$DIR/usr/lib/systemd/systemd" ]; then
  mkdir -p "$DIR"
  debootstrap --variant=minbase \
    --include=systemd,systemd-sysv,iproute2,iputils-ping,ca-certificates,e2fsprogs,util-linux,procps,curl,kmod \
    --arch="$ARCH" "$SUITE" "$DIR" http://deb.debian.org/debian
fi

# guestd binary (static, linux/<arch>)
mkdir -p "$DIR/usr/local/bin"
(cd "$HERE/resources/workspace/guestd" && CGO_ENABLED=0 GOOS=linux GOARCH="$ARCH" go build -ldflags='-s -w' -o "$DIR/usr/local/bin/guestd" .)

# systemd units: static network + guestd
mkdir -p "$DIR/etc/systemd/system/multi-user.target.wants"
cat > "$DIR/etc/systemd/system/workspace-network.service" <<'UNIT'
[Unit]
Description=easy-agent workspace static network (consomme 10.0.0.2/24)
Before=guestd.service network-online.target
After=systemd-udevd.service

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/sh -c "ip link set eth0 up; ip addr add 10.0.0.2/24 dev eth0 || true; ip route add default via 10.0.0.1 || true"

[Install]
WantedBy=multi-user.target
UNIT
cat > "$DIR/etc/systemd/system/guestd.service" <<'UNIT'
[Unit]
Description=easy-agent workspace guest agent
After=workspace-network.service
Wants=workspace-network.service

[Service]
Type=simple
ExecStart=/usr/local/bin/guestd
Restart=on-failure
RestartSec=1
Environment=PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

[Install]
WantedBy=multi-user.target
UNIT
ln -sf /etc/systemd/system/workspace-network.service "$DIR/etc/systemd/system/multi-user.target.wants/workspace-network.service"
ln -sf /etc/systemd/system/guestd.service "$DIR/etc/systemd/system/multi-user.target.wants/guestd.service"
cat > "$DIR/etc/fstab" <<'EOF2'
/dev/vda / ext4 defaults 0 1
proc /proc proc defaults 0 0
EOF2

rm -f "$OUT"
truncate -s "$SIZE" "$OUT"
mke2fs -q -t ext4 -F -L root -d "$DIR" "$OUT"
echo "built $OUT ($(stat -c%s "$OUT") bytes, allocated $(( $(stat -c%b "$OUT") * 512 / 1048576 )) MiB, arch=$ARCH root=$DIR)"
