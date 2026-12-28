# easy-agent-workspace-res

Stateful **workspace** resource service for easy-agent (ARP v1 over NATS): one
**OpenVMM** microVM per workspace id, a persistent ext4 disk, an in-guest agent
(`guestd`) over the serial console, idle pause and snapshot/restore.

## One backend for every supported host

OpenVMM (Microsoft, single `openvmm` executable) provides hardware
virtualization on all supported hosts, so the service has a single VM backend:

| Host OS | Arch | OpenVMM hypervisor |
|---|---|---|
| Linux | x64 / arm64 | KVM (`kvm`) or MSHV (`mshv`) |
| Windows | x64 / arm64 | WHP (`whp`, Windows Hypervisor Platform feature) |
| macOS | **arm64 only** | Hypervisor.framework (`hvf`) |

Supported build targets (5): `linux/amd64`, `linux/arm64`, `darwin/arm64`,
`windows/amd64`, `windows/arm64`. **Intel Mac (`darwin/amd64`) is dropped**:
OpenVMM only implements macOS on Apple Silicon, and `workspace-res` exits with
a clear error if built/run there. Guest architecture must match the host
architecture.

## Resource model

- Resource type: `workspace` (stateful), resource id = workspace id
  (e.g. `workspace/ws-1` or just `ws-1`).
- Single role `user` (level 10): can call every method and watch events.
- Methods (`workspace.<method>`):
  - `create` — create/start the VM (idempotent); fails if the virtio-net
    control channel cannot be established
  - `status` — `{state: new|running|frozen|snapshotted, backend: openvmm, isolation: vm, hypervisor}`
  - `exec` — run a shell command in `/workspace` (`cmd`, `timeout_s`)
  - `read_file` / `write_file` / `list` / `stat` — file API inside `/workspace`
  - `upload_file(path, name?)` — read a file from `/workspace` and upload it to the core
    public file service (`POST /v1/files`); returns `{file_code, file:"file:<code>", size,
    sha256, name}` (the file code is the capability URL: `GET /files/<code>`)
  - `download_file(file_code, path)` — fetch `file_code` from the core file service and
    write it into `/workspace/<path>` (created/truncated), returns `{written, path}`
  - `freeze` / `resume` — pause / resume the VM (SIGSTOP-like through the OpenVMM REPL, instant)
  - `snapshot` — save a full VM snapshot (memory + device state) and stop OpenVMM; next use restores in ms
  - `delete` — stop and remove the VM directory (disk + snapshot)
- Events: `state_changed` (`{id, state}`).
- Accounts (permission model): the provider keeps accounts (`arp.AccountStore`) that hold
  `(resource_type, resource_id, role, scope?, ttl?)` entries. Core binds each
  `(agent, service)` to one account id and injects `account_id` into every invoke; the service
  resolves the role from that account's resource list (`ctx.AccountID`/`ctx.Role`) and rejects
  invokes for resources the account does not hold. Two accounts may hold the same workspace
  (sharing); removing it from one account does not affect the other.
- Provision/deprovision: provision adds the workspace to the account's resource list (creates
  the account when `account_id` is empty) without starting the VM; deprovision removes the
  workspace from the account but keeps the VM/disk (use the `delete` method to remove it).
  Events carry the account ids holding the workspace; core routes them to bound agents.

## How a VM runs

```
openvmm --single-process
        --kernel <vmlinux|bzImage|Image> --initrd <initrd.gz>
        --cmdline "console=ttyS0 reboot=k panic=1 init=/init quiet"
        --processors 1 --memory size=<mem>M,file=<dir>/mem.bin
        --pcie-root-complex rc0 --pcie-root-port rc0:rp0
        --virtio-blk file:<dir>/disk.raw,pcie_port=rp0
        --pcie-root-port rc0:rp1 --virtio-net pcie_port=rp1:consomme
        --com1 listen=tcp:127.0.0.1:<free port> --com2 none --com3 none
        --log-file <dir>/openvmm.log
```

### Networking

Every VM gets a `virtio-net` NIC on PCIe root port `rp1` backed by OpenVMM's
**consomme** user-mode NAT (not slirp: a Rust split-TCP NAT that forwards
through ordinary host sockets — no TAP/bridge/root needed on any host OS).
Guest topology: `10.0.0.2/24`, gateway & DNS `10.0.0.1`, outbound only (host
firewall/VPN/proxy apply because traffic uses host sockets). Network access is
mandatory — it also carries the control channel.

- The guest `/etc/resolv.conf` is passed on the kernel cmdline (base64):
  `nameserver 10.0.0.1` (consumme forwards DNS queries to the **host's
  resolver**, including search domains / corporate VPN behaviour) plus the
  host's `/etc/resolv.conf` search list copied in, so short names like
  `kubernetes.default.svc` resolve inside the VM exactly as on the host.
  Override with `-guest-dns 10.96.0.10,...` and/or `-guest-search a,b`
  (`WORKSPACE_GUEST_DNS` / `WORKSPACE_GUEST_SEARCH`).
- The `hostfwd` port used for the control channel is a fresh random loopback
  port per VM start.

- **Persistent disk**: `disk.raw`, a **sparse raw ext4 image, 16 GiB capacity by
  default** (`-disk-mb 16384`). By default it is materialized from an embedded
  sparse template of a freshly formatted empty 16 GiB ext4
  (`internal/workspace/blank16.img.gz`: ~1600 non-zero 4 KiB metadata blocks,
  ~42 KiB compressed). Only those metadata blocks are written into a truncated
  (hole) file, so **on every host OS (Linux/macOS/Windows, no `mkfs.ext4` or
  other tool needed)** a fresh workspace allocates only **~6-25 MiB** on disk;
  the remaining 16 GiB stays a hole that is allocated as the guest writes
  (`du` grows with usage, `du --apparent-size` stays 16 GiB). On Windows the
  file is marked sparse (`FSCTL_SET_SPARSE`) before truncation; on Unix
  truncation creates holes natively. For non-default `-disk-mb` sizes the host
  `mkfs.ext4` is used (sparse truncate + `-m 0 -i 1M -J 4` for >=4 GiB); if it
  is absent the 16 GiB template is used with a warning.
- **File transfer**: `upload_file`/`download_file` stream through the control
  channel in 32 KiB chunks (base64 JSON). Over the TCP/virtio-net channel a
  10 MiB upload takes ~1s and download ~0.2s (measured), so large files are
  practical; on the serial fallback the 16550 UART limits throughput to
  ~50-100 KiB/s. The core file service accepts up to 256 MiB per upload. Both
  methods are ordinary ARP invokes, so an Agent uses
  `invoke(resource_type="workspace", resource_id="<ws>", method="upload_file",
  args={path, name?})` and gets the `file_code` back in the resource result
  message.
- **Lifetime**: `arp.WatchParentDeath()` + the stdin pipe EOF tie OpenVMM to
  `workspace-res`; `SIGINT`/`SIGTERM` closes all VMs (disks/snapshots kept).

## Guest image: two modes

### Minimal initramfs mode (default)

`guestd` is PID 1 of a tiny initramfs (busybox + static Go). Fast boot (~0.6 s),
small (~2.5 MiB), 16 GiB sparse data disk as `/dev/vda` mounted at `/workspace`.

### Full distro / systemd mode (`-base-root` or `-rootfs`)

Boot a real Linux root filesystem with **systemd as PID 1**; `guestd` runs as
the systemd service `guestd.service` (after `workspace-network.service`, which
brings up eth0). `/workspace` is a directory on the root disk (`root.raw`, a
copy/sparse clone of the base root image per workspace, default 2 GiB capacity).

- `-base-root <raw ext4>`: prepared root disk cloned per workspace
  (`cp --reflink=auto --sparse=always`). Build it with:
  `scripts/build-vmroot.sh /work/base-root.raw amd64 bookworm /work/vmroot`
  (debootstrap Debian bookworm minbase + systemd + iproute2 + ping +
  ca-certificates + e2fsprogs + curl + kmod, guestd installed, units enabled,
  `mke2fs -d` packed into a 2 GiB ext4 image; ~140 MiB allocated on host).
- `-rootfs <dir>`: pack a prepared directory into a per-workspace root disk at
  first start (`mke2fs -t ext4 -d`, needs e2fsprogs on the host).
- Boot cmdline: `console=ttyS0 root=/dev/vda rw init=/sbin/init quiet` (no
  initrd). The `ws.resolv=` base64 argument is passed the same way.
- Verified: systemd boots in ~2.1 s, `systemctl is-system-running` works,
  `guestd.service` active, `exec`/`upload_file`/`download_file` over virtio-net
  TCP 7777, network watchdog rebinds the NIC after pause/resume/snapshot
  restore (freeze->resume 4.5 s, restore ~5 s), snapshot save ~0.5 s.
- The kernel must have ext4, virtio-blk, virtio-net, systemd requirements
  (cgroups, devtmpfs, proc/sysfs) built in; the workspace kernel in `/work/ws`
  works.

## Guest image (minimal)

The guest is a Linux kernel (`vmlinux` for x86_64, `Image` for arm64) plus an
initramfs built from `resources/workspace/guestd` (static Go, PID 1) and
busybox:

```sh
scripts/build-guest.sh /path/to/busybox out/initrd.gz amd64   # or arm64
```

`guestd` mounts `/dev/vda` (ext4) at `/workspace`, then serves:
`ping`, `exec` (via `/bin/busybox sh -c`), `read_file`, `write_file`, `list`,
`stat`. Paths are confined to `/workspace`.

## Run

```sh
workspace-res \
  -addr 127.0.0.1:8090 -nats nats://127.0.0.1:4222 -files-url http://127.0.0.1:8080 \
  -root ~/.easy-agent/workspaces \
  -openvmm /path/to/openvmm -kernel /path/to/kernel -initrd /path/to/initrd.gz \
  [-hypervisor kvm|mshv|whp|hvf] [-mem-mib 1024] [-disk-mb 16384] \
  [-guest-dns 10.0.0.1] [-guest-search a,b] \
  [-freeze-idle 70s] [-snap-idle 10m] [-ui-dir path/to/ui] [-backend openvmm|fake]
```

Environment equivalents: `OPENVMM_BIN`, `WORKSPACE_KERNEL`, `WORKSPACE_INITRD`,
`WORKSPACE_ROOT`, `WORKSPACE_UI_DIR`, `OPENVMM_HYPERVISOR`, `WORKSPACE_GUEST_DNS`,
`WORKSPACE_GUEST_SEARCH`, `NATS_URL`, `FILES_URL`.

- Admin HTTP: `GET /healthz`, `GET /v1/workspaces`; UI bundle under
  `/res-ui/workspace-res/0.0.1/`.
- `-backend fake` is an in-memory backend for tests/UI development (no VM).

## i18n

Manifest/type/role/method/event descriptions carry `descriptions` (`en`/`zh`);
method argument schemas use `desc`/`desc_zh`; errors are localized through the
per-invoke `lang` field injected by core (`ctx.T`, `ctx.NewLocalizedError`).

## Tests

```sh
CGO_ENABLED=0 go test ./...
```

Unit tests cover the fake backend + ARP manifest/roles/localized schema/errors.
The OpenVMM backend is exercised end-to-end on Linux KVM (boot, exec, files,
freeze/resume, snapshot → restore).

## Install from the launcher catalog

Component name `workspace-res`, binary `workspace-res`, port `8090`; the
launcher expands `{openvmm}`, `{workspace_kernel}`, `{workspace_initrd}`,
`{workspaces}` and runs it as the `workspace-res` component. The `openvmm`
binary itself is distributed by Microsoft (OpenVMM CI artifacts/releases);
put it under `<data>/bin/openvmm/current/` or set `OPENVMM_BIN`.
