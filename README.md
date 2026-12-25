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
  - `create` — create/start the VM (idempotent)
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
- Provision/deprovision handlers: provision records the role (resource_id → role);
  deprovision deletes the workspace.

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

By default each VM gets a `virtio-net` NIC on PCIe root port `rp1` backed by
OpenVMM's **consomme** user-mode NAT (not slirp: a Rust split-TCP NAT that
forwards through ordinary host sockets — no TAP/bridge/root needed on any
host OS). Guest topology: `10.0.0.2/24`, gateway & DNS `10.0.0.1`, outbound
only (host firewall/VPN/proxy apply because traffic uses host sockets).

- On boot (and after resume/restore) the service configures `eth0` in the
  guest with the static address, default route and `/etc/resolv.conf`.
- `/etc/resolv.conf` gets `nameserver 10.0.0.1` (consomme forwards DNS queries
  to the **host's resolver**, including its search domains and host-network
  behaviour) plus the host's `/etc/resolv.conf` search list copied in, so
  short names like `kubernetes.default.svc` resolve inside the VM exactly as
  on the host. Override with `-guest-dns 10.96.0.10,...` and/or
  `-guest-search a,b` (`WORKSPACE_GUEST_DNS` / `WORKSPACE_GUEST_SEARCH`).
- `-net=false` (`Net: false`) boots an isolated VM with no NIC.
- Resume/restore: OpenVMM's virtio-net does not come back in a state the guest
  driver expects, so the service unbinds/rebinds the NIC's virtio-pci function
  in the guest (via sysfs) after `resume` and after `--restore`, then re-applies
  the address/routes/resolv.conf. Without this the link is up but packets are
  dropped. Note: `tap` backend has the same post-restore problem and is Linux
  only, so consomme is the default everywhere.

- Direct Linux boot (no UEFI/firmware). `--hv` is not needed: with
  `--pcie-root-port` + `--virtio-blk ...,pcie_port=rp0` the guest boots with
  plain PCIe devices (the earlier `partition does not support VPCI devices`
  error only happened when virtio-blk was attached through VMBus/VPCI).
- **Guest control channel (two transports, same protocol)**: `guestd` is PID 1
  inside the initramfs and serves one line-oriented JSON request/response
  protocol (`exec`, `read_file`, `write_file`, `list`, `stat`, `ping`) on:
  - **TCP `10.0.0.2:7777` over virtio-net (fast path, default)**: OpenVMM's
    `--virtio-net ...:consomme:hostfwd=tcp:127.0.0.1:<port>-:7777` forwards a
    host-local port to guestd. All workspace methods (exec/list/stat/read/write
    and therefore upload_file/download_file) go over this channel, ~100 MiB/s.
  - **Serial `ttyS0` (`WSP:<base64(JSON)>`, fallback)**: always present (used
    during boot before eth0 is configured, when `-net=false`, or if the TCP
    channel cannot be established / drops). The host connects to
    `--com1 listen=tcp:...`, ignores kernel log noise (frames are located by
    the `WSP:` prefix) and uses it as the fallback transport. Throughput of the
    OpenVMM 16550 UART is ~100-150 KiB/s, which is only acceptable for small
    requests.
  - After `pause`/`resume` and after a snapshot restore the host drops the old
    TCP connection, reconfigures the NIC over the serial channel and reconnects
    the TCP channel (OpenVMM's virtio-net/consomme state does not survive a
    pause without the guest-side bind/unbind).
- **Pause / resume / snapshot**: OpenVMM's stdin is its interactive console/REPL.
  With a non-terminal stdin it first forwards bytes to the guest console; a
  single `0x11` (Ctrl-Q) switches it to REPL mode, where `pause`, `resume` and
  `save-snapshot <dir>` are executed. The service keeps the write end of that
  pipe open, so if `workspace-res` dies OpenVMM gets EOF and exits.
  `save-snapshot` requires `--memory size=...,file=<mem.bin>`; restoring uses
  `--restore path=<snap dir>,kind=same-vm` with the same boot/device flags
  (and `--memory size=...` only — the restore flag implies the snapshot's
  file-backed memory). A restored VM starts paused, so the service sends
  `resume` right away. Snapshots are one-shot: after a restore the snapshot
  directory is removed and the running VM owns the state.
- **Idle handling**: after `-freeze-idle` (default 70s) the VM is paused
  (`freeze`); after `-snap-idle` (default 10m, `0` disables) a snapshot is saved
  and OpenVMM stopped. The next call restores (or cold-boots) transparently.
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

## Guest image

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
  [-net=true] [-guest-dns 10.0.0.1] [-guest-search a,b] \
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
