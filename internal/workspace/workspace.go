// Package workspace drives one OpenVMM microVM per workspace:
// a persistent raw ext4 disk, an in-guest agent (guestd) over the serial
// console (line-framed base64 JSON), pause-based freeze via the OpenVMM REPL
// and a full snapshot / fast restore after a longer idle period.
//
// The same code path runs on every OpenVMM host:
//   - Linux x64/arm64   (KVM or MSHV)
//   - Windows x64/arm64 (WHP)
//   - macOS arm64       (Hypervisor.framework)
//
// Intel Mac (darwin/amd64) is not supported by OpenVMM; New() returns a clear
// error there.
package workspace

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"
)

// blank16Gz is a freshly mkfs.ext4'd, EMPTY 16 GiB ext4 filesystem stored as a
// sparse template: gzip(<uint64 size><uint32 count> then count * (<uint64
// offset><4096 bytes>)). Only the ~1600 non-zero 4 KiB metadata blocks of the
// image are stored (the rest of the 16 GiB is holes), compressed to ~42 KiB.
// This is what makes a 16 GiB workspace disk cost only ~10-25 MiB on EVERY
// host without needing mkfs.ext4 or any other external tool.
//
//go:embed blank16.img.gz
var blank16Gz []byte

const blank16Size = 16 << 30

// Options configures the workspace backend.
type Options struct {
	Root       string
	OpenVMM    string // path to the openvmm executable (default: PATH)
	KernelPath string
	InitrdPath string
	DiskSizeMB int
	VCPU       int64 // millicores; 500 = 0.5 core (best-effort host quota)
	MemMiB     int
	FreezeIdle time.Duration // pause VM after this idle period
	SnapIdle   time.Duration // snapshot after this longer idle period (0 disables)
	HostCPUs   int
	// Hypervisor optionally forces an OpenVMM hypervisor backend
	// (e.g. "kvm", "whp", "mshv", "hvf"); empty = OpenVMM auto-detect.
	Hypervisor string
	// Net attaches a virtio-net NIC on PCIe root port rc0:rp1 using the
	// OpenVMM user-mode NAT backend "consomme" (guest 10.0.0.2/24, gateway and
	// DNS 10.0.0.1, outbound only; host networking policies/VPN/proxy apply
	// because Consomme forwards via host sockets and the host resolver).
	// Enabled by default; set Net=false to boot an isolated VM.
	Net *bool
	// DNS optionally overrides the guest's DNS server(s) written to
	// /etc/resolv.conf (e.g. a cluster DNS IP like 10.96.0.10 that the host
	// can reach). When empty the guest uses Consomme's gateway DNS (10.0.0.1),
	// which forwards to the host's resolver (including search domains).
	DNS []string
	// SearchDomains optionally overrides the DNS search domains written to
	// /etc/resolv.conf. When empty the host's /etc/resolv.conf search list is
	// copied into the guest at boot (so short Kubernetes service names resolve
	// the same way as on the host).
	SearchDomains []string
}

type Workspace struct {
	id  string
	opt Options
	dir string

	mu         sync.Mutex
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	serial     net.Conn
	serialLn   string
	rpcConn    net.Conn // fast control channel (guestd TCP 7777 via virtio-net hostfwd)
	rpcAddr    string   // host 127.0.0.1:<hostfwd port>
	rpcMu2     sync.Mutex
	rpcWriteMu sync.Mutex
	serialOn   bool   // rpcConn active; otherwise serial fallback
	state      string // new | running | frozen | snapshotted | closed
	lastUse    time.Time
	busyMu     sync.Mutex
	busy       int
	closed     bool
	reaperOn   bool
	limitCmd   *exec.Cmd

	rpcMu   sync.Mutex
	pending map[int64]chan guestResp
	nextID  int64
	readyCh chan struct{}
}

type Status struct {
	ID         string    `json:"id"`
	State      string    `json:"state"`
	Backend    string    `json:"backend"`
	Isolation  string    `json:"isolation"`
	Hypervisor string    `json:"hypervisor,omitempty"`
	LastUse    time.Time `json:"last_use"`
	Snapshot   bool      `json:"snapshot"`
	Running    bool      `json:"running"`
}

// Supported reports whether this host can run the OpenVMM backend.
func Supported() error {
	if runtime.GOOS == "darwin" && runtime.GOARCH != "arm64" {
		return errors.New("OpenVMM only supports macOS on Apple Silicon (arm64); Intel Mac is not supported")
	}
	return nil
}

// New prepares a workspace directory. The VM itself is cold-started on the
// first Start/Exec/file call (or at Create).
func New(id string, opt Options) (*Workspace, error) {
	if err := Supported(); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, errors.New("workspace id is required")
	}
	if opt.VCPU <= 0 {
		opt.VCPU = 500
	}
	if opt.MemMiB <= 0 {
		opt.MemMiB = 1024
	}
	if opt.DiskSizeMB <= 0 {
		opt.DiskSizeMB = 16384 // 16 GiB sparse raw ext4
	}
	if opt.FreezeIdle <= 0 {
		opt.FreezeIdle = 70 * time.Second
	}
	if opt.SnapIdle == 0 {
		opt.SnapIdle = 10 * time.Minute
	}
	if opt.OpenVMM == "" {
		opt.OpenVMM = "openvmm"
	}
	dir := filepath.Join(opt.Root, id)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}
	meta, _ := json.MarshalIndent(map[string]any{
		"id": id, "vcpu_millis": opt.VCPU, "mem_mib": opt.MemMiB, "disk_mb": opt.DiskSizeMB,
		"backend": "openvmm",
	}, "", "  ")
	_ = os.WriteFile(filepath.Join(dir, "meta.json"), append(meta, '\n'), 0644)
	return &Workspace{id: id, opt: opt, dir: dir, state: "new", pending: map[int64]chan guestResp{}}, nil
}

func (w *Workspace) ID() string               { return w.id }
func (w *Workspace) diskPath() string         { return filepath.Join(w.dir, "disk.raw") }
func (w *Workspace) memPath() string          { return filepath.Join(w.dir, "mem.bin") }
func (w *Workspace) snapDir() string          { return filepath.Join(w.dir, "snap") }
func (w *Workspace) snapState() string        { return filepath.Join(w.snapDir(), "state.bin") }
func (w *Workspace) logPath() string          { return filepath.Join(w.dir, "openvmm.log") }
func (w *Workspace) snapTempDir() string      { return filepath.Join(w.dir, "snap.tmp") }
func (w *Workspace) hasSnapshot() bool        { _, err := os.Stat(w.snapState()); return err == nil }
func (w *Workspace) hasRunningSnapshot() bool { return w.hasSnapshot() && w.state == "snapshotted" }

func (w *Workspace) Status() Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	return Status{ID: w.id, State: w.state, Backend: "openvmm", Isolation: "vm",
		Hypervisor: hypervisorName(w.opt.Hypervisor), LastUse: w.lastUse,
		Snapshot: w.state == "snapshotted", Running: w.state == "running" || w.state == "frozen"}
}

// hypervisorName reports the effective OpenVMM hypervisor for this host.
func hypervisorName(forced string) string {
	if forced != "" {
		return forced
	}
	switch runtime.GOOS {
	case "linux":
		return "kvm"
	case "windows":
		return "whp"
	case "darwin":
		return "hvf"
	}
	return ""
}

// ensureDisk creates the persistent sparse ext4 disk image if absent.
//
// The image is a SPARSE raw file whose logical capacity is DiskSizeMB (default
// 16384 = 16 GiB): only blocks written are allocated on the host filesystem,
// the rest is a hole (zeros). Construction:
//
//  1. default (16 GiB): materialize the embedded empty 16 GiB ext4 sparse
//     template — writes only the ~6.4 MiB of filesystem metadata blocks, so
//     the host allocates ~10-25 MiB, and no mkfs.ext4 is needed (identical on
//     Linux, macOS and Windows).
//  2. other sizes with mkfs.ext4 on the host: truncate to the size (sparse)
//     and mkfs.ext4 with sparse-friendly options; the host allocates only the
//     metadata (~4 MiB for 64 MiB, ~10-25 MiB for >=4 GiB).
//  3. other sizes without mkfs.ext4: materialize 16 GiB template and note the
//     requested size could not be honoured.
func (w *Workspace) ensureDisk() error {
	if _, err := os.Stat(w.diskPath()); err == nil {
		return nil
	}
	tmp := w.diskPath() + ".tmp"
	_ = os.Remove(tmp)
	size := int64(w.opt.DiskSizeMB) << 20
	if size == blank16Size {
		if err := materializeBlankTemplate(tmp, size); err != nil {
			return err
		}
		return os.Rename(tmp, w.diskPath())
	}
	// Non-default size: prefer mkfs.ext4 on the host (sparse truncate first).
	if mkfs, err := exec.LookPath("mkfs.ext4"); err == nil {
		f, err := os.Create(tmp)
		if err == nil {
			sparseErr := markSparse(f)
			if sparseErr != nil {
				slog.Warn("mark sparse failed", "err", sparseErr)
			}
			if err = f.Truncate(size); err == nil {
				f.Close()
				args := []string{"-q", "-F", "-L", "workspace", "-m", "0", "-E", "nodiscard,lazy_itable_init=0,lazy_journal_init=0"}
				if size >= 4<<30 {
					args = append(args, "-i", "1048576", "-J", "size=4")
				}
				args = append(args, tmp)
				if out, merr := exec.Command(mkfs, args...).CombinedOutput(); merr == nil {
					return os.Rename(tmp, w.diskPath())
				} else {
					slog.Warn("mkfs.ext4 failed", "err", merr, "out", strings.TrimSpace(string(out)))
				}
			} else {
				f.Close()
			}
			_ = os.Remove(tmp)
		}
	}
	// Fallback: 16 GiB sparse template, with a warning that the requested size
	// differs (e.g. Windows/macOS without e2fsprogs and -disk-mb != 16384).
	slog.Warn("requested disk size differs from the embedded 16 GiB template and mkfs.ext4 is unavailable; creating the 16 GiB template instead",
		"requested_mib", w.opt.DiskSizeMB)
	if err := materializeBlankTemplate(tmp, blank16Size); err != nil {
		return err
	}
	return os.Rename(tmp, w.diskPath())
}

// materializeBlankTemplate writes the embedded 16 GiB empty ext4 image to path
// as a sparse file: the file is truncated to size (=0 allocation) and only the
// non-zero 4 KiB metadata blocks of the template are written at their offsets.
// Reading the holes yields zeros, so the guest sees a valid 16 GiB ext4.
func materializeBlankTemplate(path string, size int64) error {
	zr, err := gzip.NewReader(bytes.NewReader(blank16Gz))
	if err != nil {
		return fmt.Errorf("embedded ext4 template: %w", err)
	}
	defer zr.Close()
	raw, err := io.ReadAll(zr)
	if err != nil {
		return fmt.Errorf("read embedded ext4 template: %w", err)
	}
	if len(raw) < 12 {
		return errors.New("embedded ext4 template is truncated")
	}
	tplSize := int64(binary.LittleEndian.Uint64(raw[0:8]))
	count := int(binary.LittleEndian.Uint32(raw[8:12]))
	if tplSize != size {
		return fmt.Errorf("embedded ext4 template size %d != requested %d", tplSize, size)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	// On Windows mark the file sparse first (NTFS); no-op on Unix.
	if err := markSparse(f); err != nil {
		return fmt.Errorf("mark sparse: %w", err)
	}
	// Truncate creates a sparse file on Linux ext4/xfs/btrfs, macOS APFS/HFS+
	// and Windows NTFS (SetEndOfFile without preallocation): reading unwritten
	// regions returns zeros and only written blocks consume host space.
	if err := f.Truncate(size); err != nil {
		return err
	}
	off := 12
	for i := 0; i < count; i++ {
		if off+8+4096 > len(raw) {
			return errors.New("embedded ext4 template is truncated")
		}
		blockOff := int64(binary.LittleEndian.Uint64(raw[off : off+8]))
		block := raw[off+8 : off+8+4096]
		off += 8 + 4096
		if blockOff < 0 || blockOff+4096 > size {
			return fmt.Errorf("embedded ext4 template block offset %d out of range", blockOff)
		}
		if _, err := f.WriteAt(block, blockOff); err != nil {
			return err
		}
	}
	return f.Close()
}

// Start brings the workspace to "running": restores the snapshot when one is
// pending, resumes a paused VM, or cold-boots OpenVMM.
func (w *Workspace) Start(ctx context.Context) error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return fmt.Errorf("workspace %s closed", w.id)
	}
	switch w.state {
	case "running":
		w.lastUse = time.Now()
		w.mu.Unlock()
		return nil
	case "frozen":
		if err := w.replLocked("resume"); err == nil {
			w.state = "running"
			w.lastUse = time.Now()
			w.mu.Unlock()
			// The virtio-net device needs a guest-side rebind after a pause
			// (same as after a snapshot restore), otherwise packets are dropped.
			// The old TCP control connection is dead after the pause, so drop it
			// first: reconfiguration runs over serial, then TCP is reconnected.
			if w.netEnabled() {
				w.dropRPC()
				cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
				_ = w.configureGuestNetwork(cctx, true)
				_ = w.connectRPC(cctx, 5*time.Second)
				cancel()
			}
			return nil
		}
		w.state = "new"
	case "snapshotted":
		w.mu.Unlock()
		if err := w.bootRestore(ctx); err != nil {
			return err
		}
		return nil
	case "new":
		if w.hasSnapshot() {
			w.mu.Unlock()
			if err := w.bootRestore(ctx); err != nil {
				return err
			}
			return nil
		}
	}
	w.mu.Unlock()
	return w.bootFresh(ctx)
}

func (w *Workspace) bootFresh(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state == "running" {
		return nil
	}
	if err := w.ensureDisk(); err != nil {
		return err
	}
	// Fresh boot: discard any leftover memory file from a killed VM.
	_ = os.Remove(w.memPath())
	if err := w.spawnLocked(ctx, false); err != nil {
		return err
	}
	w.state = "running"
	w.lastUse = time.Now()
	w.startReaperLocked()
	return nil
}

func (w *Workspace) bootRestore(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state == "running" {
		return nil
	}
	if err := w.ensureDisk(); err != nil {
		return err
	}
	if err := w.spawnLocked(ctx, true); err != nil {
		// A corrupt/incompatible snapshot must not brick the workspace:
		// discard it and cold boot from the persistent disk.
		slog.Warn("snapshot restore failed, cold booting", "id", w.id, "err", err)
		_ = os.RemoveAll(w.snapDir())
		if serr := w.spawnLocked(ctx, false); serr != nil {
			return serr
		}
	}
	// Snapshots are one-shot: once restored, the running VM owns the memory
	// state; a later stop persists files on the disk image only.
	_ = os.RemoveAll(w.snapDir())
	w.state = "running"
	w.lastUse = time.Now()
	w.startReaperLocked()
	return nil
}

func (w *Workspace) startReaperLocked() {
	if !w.reaperOn {
		w.reaperOn = true
		go w.reaperLoop()
	}
}

// openvmmArgs builds the OpenVMM command line for a cold boot or a restore.
// Both use identical boot/device flags (required by OpenVMM snapshots).
func (w *Workspace) openvmmArgs(restore bool, serialPort, rpcPort int) []string {
	args := []string{
		"--single-process",
		"--kernel", w.opt.KernelPath,
		"--initrd", w.opt.InitrdPath,
		"--cmdline", "console=ttyS0 reboot=k panic=1 init=/init quiet",
		"--processors", "1",
		"--pcie-root-complex", "rc0",
		"--pcie-root-port", "rc0:rp0",
		"--virtio-blk", "file:" + w.diskPath() + ",pcie_port=rp0",
		"--com1", "listen=tcp:127.0.0.1:" + strconv.Itoa(serialPort),
		"--com2", "none",
		"--com3", "none",
		"--log-file", w.logPath(),
	}
	if w.netEnabled() {
		// The virtio-net NIC is also the fast control channel: consomme
		// forwards host 127.0.0.1:<rpcPort> to guestd's TCP control server on
		// port 7777 (exec/list/read/write/upload/download run over this instead
		// of the ~150 KiB/s 16550 UART).
		netArg := "pcie_port=rp1:consomme"
		if rpcPort > 0 {
			netArg += ":hostfwd=tcp:127.0.0.1:" + strconv.Itoa(rpcPort) + "-:7777"
		}
		args = append(args,
			"--pcie-root-port", "rc0:rp1",
			"--virtio-net", netArg,
		)
	}
	if restore {
		args = append(args, "--memory", "size="+strconv.Itoa(w.opt.MemMiB)+"M")
		args = append(args, "--restore", "path="+w.snapDir()+",kind=same-vm")
	} else {
		args = append(args, "--memory", "size="+strconv.Itoa(w.opt.MemMiB)+"M,file="+w.memPath())
	}
	if w.opt.Hypervisor != "" {
		args = append(args, "--hypervisor", w.opt.Hypervisor)
	}
	return args
}

// netEnabled reports whether a virtio-net (consomme) NIC is attached.
func (w *Workspace) netEnabled() bool {
	return w.opt.Net == nil || *w.opt.Net
}

// guestDNSConfig builds the /etc/resolv.conf content for the guest.
func (w *Workspace) guestDNSConfig() string {
	nameservers := w.opt.DNS
	if len(nameservers) == 0 {
		nameservers = []string{"10.0.0.1"} // Consomme gateway DNS -> host resolver
	}
	search := w.opt.SearchDomains
	if len(search) == 0 {
		search = hostSearchDomains()
	}
	var b strings.Builder
	for _, ns := range nameservers {
		fmt.Fprintf(&b, "nameserver %s\n", ns)
	}
	if len(search) > 0 {
		fmt.Fprintf(&b, "search %s\n", strings.Join(search, " "))
	}
	b.WriteString("options ndots:5\n")
	return b.String()
}

// hostSearchDomains reads the host's DNS search list from /etc/resolv.conf.
func hostSearchDomains() []string {
	raw, err := os.ReadFile("/etc/resolv.conf")
	if err != nil {
		return nil
	}
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) >= 2 && strings.EqualFold(f[0], "search") {
			return f[1:]
		}
	}
	return nil
}

// configureGuestNetwork brings up eth0 in the guest, configures the static
// Consomme address (10.0.0.2/24, gateway 10.0.0.1) and writes /etc/resolv.conf
// with the host's search domains (or overrides). It runs best-effort right
// after guestd is ready, before the first real request is served.
//
// After a snapshot restore the OpenVMM virtio-net device state is restored
// (queues/rings) but the guest driver's view no longer matches it, so packets
// are silently dropped. Unbinding and rebinding the NIC's virtio-pci function
// re-initialises the device in the guest and connectivity comes back.
func (w *Workspace) configureGuestNetwork(ctx context.Context, restore bool) error {
	if !w.netEnabled() {
		return nil
	}
	// Base64 the resolv.conf so quoting/newlines survive the shell.
	dnsCfg := base64.StdEncoding.EncodeToString([]byte(w.guestDNSConfig()))
	script := ""
	if restore {
		// /sys/class/net/eth0/device link resolves to .../virtioN (the virtio
		// bus device), so find the PCI address via /sys/bus/pci/devices.
		script += "d=; for p in /sys/bus/pci/devices/0000:*; do " +
			"if [ -d $p/virtio1/net/eth0 ] || [ -d $p/virtio0/net/eth0 ]; then d=$(basename $p); break; fi; done; " +
			"if [ -n \"$d\" ]; then " +
			"echo $d > /sys/bus/pci/drivers/virtio-pci/unbind 2>/dev/null; sleep 1; " +
			"echo $d > /sys/bus/pci/drivers/virtio-pci/bind 2>/dev/null; sleep 2; fi; "
	}
	script += "ip link set eth0 up 2>/dev/null; " +
		"ip addr add 10.0.0.2/24 dev eth0 2>/dev/null; " +
		"ip route add default via 10.0.0.1 2>/dev/null; " +
		"ip neigh flush all 2>/dev/null; " +
		"mkdir -p /etc; echo " + dnsCfg + " | base64 -d > /etc/resolv.conf"
	resp, err := w.call(ctx, guestReq{OP: "exec", Cmd: script, TimeoutS: 15})
	if err != nil {
		return err
	}
	if !resp.OK && resp.Error != "" {
		return errors.New(resp.Error)
	}
	return nil
}

func (w *Workspace) spawnLocked(ctx context.Context, restore bool) error {
	if err := Supported(); err != nil {
		return err
	}
	if w.opt.KernelPath == "" || w.opt.InitrdPath == "" {
		return errors.New("workspace kernel/initrd not configured (-kernel, -initrd)")
	}
	if _, err := os.Stat(w.opt.KernelPath); err != nil {
		return fmt.Errorf("kernel: %w", err)
	}
	if _, err := os.Stat(w.opt.InitrdPath); err != nil {
		return fmt.Errorf("initrd: %w", err)
	}
	port, err := freeTCPPort()
	if err != nil {
		return err
	}
	rpcPort := 0
	if w.netEnabled() {
		if p2, perr := freeTCPPort(); perr == nil {
			rpcPort = p2
		}
	}
	args := w.openvmmArgs(restore, port, rpcPort)
	cmd := exec.Command(w.opt.OpenVMM, args...)
	cmd.Env = os.Environ()
	cmd.Dir = w.dir
	logf, err := os.OpenFile(w.logPath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer logf.Close()
	// stdin is the OpenVMM interactive REPL (the guest-console stdin bridge
	// only exists when a serial port is bound to "console", which we do not
	// use: COM1 is a TCP listener). Lines like "pause", "resume" and
	// "save-snapshot <dir>" are executed. Keeping the write end open also ties
	// OpenVMM's lifetime to ours: if workspace-res dies, stdin hits EOF and
	// OpenVMM exits.
	inR, inW, err := os.Pipe()
	if err != nil {
		return err
	}
	cmd.Stdin = inR
	cmd.Stdout = logf
	cmd.Stderr = logf
	if err := cmd.Start(); err != nil {
		_ = inR.Close()
		_ = inW.Close()
		return fmt.Errorf("start openvmm: %w", err)
	}
	_ = inR.Close()
	w.cmd = cmd
	w.stdin = inW
	w.serialLn = fmt.Sprintf("127.0.0.1:%d", port)
	w.rpcMu.Lock()
	w.pending = map[int64]chan guestResp{}
	w.rpcMu.Unlock()
	// Connect to the serial socket as soon as OpenVMM creates it.
	conn, err := dialSerial(ctx, w.serialLn, 15*time.Second)
	if err != nil {
		w.killLocked()
		return fmt.Errorf("connect serial: %w", err)
	}
	w.serial = conn
	go w.readSerial(conn)
	if restore {
		// A restored VM comes back paused in the same state as at save time
		// (paused right before save-snapshot), so resume it.
		_ = w.replLocked("resume")
	}
	if err := w.waitReady(ctx, 25*time.Second); err != nil {
		w.killLocked()
		return err
	}
	if err := w.configureGuestNetwork(ctx, restore); err != nil {
		slog.Warn("guest network setup failed", "id", w.id, "err", err)
	}
	if rpcPort > 0 {
		w.rpcAddr = fmt.Sprintf("127.0.0.1:%d", rpcPort)
		if err := w.connectRPC(ctx, 10*time.Second); err != nil {
			slog.Warn("guest tcp control channel unavailable; using serial fallback", "id", w.id, "err", err)
		}
	}
	go w.limitCPU(cmd)
	return nil
}

// dropRPC closes the TCP control connection and clears it, so the next calls
// use the serial fallback until connectRPC is called again. Used around
// pause/resume: the consomme flow does not survive a VM pause.
func (w *Workspace) dropRPC() {
	w.rpcMu2.Lock()
	c := w.rpcConn
	w.rpcConn = nil
	w.rpcMu2.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// connectRPC dials guestd's TCP control server through the consomme hostfwd
// and switches the control channel to it (serial stays as fallback).
func (w *Workspace) connectRPC(ctx context.Context, timeout time.Duration) error {
	addr := w.rpcAddr
	if addr == "" {
		return errors.New("no rpc address")
	}
	deadline := time.Now().Add(timeout)
	var conn net.Conn
	var connBR *bufio.Reader
	var lastErr error
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			// Probe with a ping to be sure guestd is listening and speaking JSON.
			_ = c.SetDeadline(time.Now().Add(3 * time.Second))
			br, perr := probeRPCConn(c)
			if perr == nil {
				_ = c.SetDeadline(time.Time{})
				conn = c
				connBR = br
				break
			}
			lastErr = perr
			_ = c.Close()
		} else {
			lastErr = err
		}
		time.Sleep(150 * time.Millisecond)
	}
	if conn == nil {
		if lastErr == nil {
			lastErr = errors.New("timeout")
		}
		return lastErr
	}
	w.rpcMu2.Lock()
	old := w.rpcConn
	w.rpcConn = conn
	w.rpcMu2.Unlock()
	if old != nil {
		_ = old.Close()
	}
	go w.readRPC(conn, connBR)
	return nil
}

// probeRPCConn sends one ping request line and waits for the JSON response.
func probeRPCConn(c net.Conn) (*bufio.Reader, error) {
	req := guestReq{ID: 0, OP: "ping"}
	raw, _ := json.Marshal(req)
	if _, err := c.Write(append(raw, '\n')); err != nil {
		return nil, err
	}
	br := bufio.NewReaderSize(c, 64*1024)
	line, err := br.ReadBytes('\n')
	if err != nil {
		return nil, err
	}
	var resp guestResp
	if err := json.Unmarshal(line, &resp); err != nil {
		return nil, err
	}
	if !resp.OK {
		return nil, errors.New("ping not ok")
	}
	return br, nil
}

// readRPC reads plain JSON response lines from the TCP control connection.
func (w *Workspace) readRPC(c net.Conn, br *bufio.Reader) {
	sc := bufio.NewScanner(br)
	sc.Buffer(make([]byte, 0, 64*1024), 64*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var resp guestResp
		if json.Unmarshal([]byte(line), &resp) != nil {
			continue
		}
		w.dispatchResp(resp)
	}
	w.rpcMu2.Lock()
	if w.rpcConn == c {
		w.rpcConn = nil
	}
	w.rpcMu2.Unlock()
}

func freeTCPPort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func dialSerial(ctx context.Context, addr string, timeout time.Duration) (net.Conn, error) {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}
		c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			return c, nil
		}
		lastErr = err
		time.Sleep(30 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("timeout")
	}
	return nil, lastErr
}

// waitReady pings guestd until it answers: the startup "ready" frame may be
// emitted before our serial connection attaches.
func (w *Workspace) waitReady(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("guest did not become ready within %s", timeout)
		}
		cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		_, err := w.call(cctx, guestReq{OP: "ping"})
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (w *Workspace) readSerial(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 64*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		idx := strings.Index(line, "WSP:")
		if idx < 0 {
			continue
		}
		payload := strings.TrimSpace(line[idx+4:])
		// The serial console may prefix kernel log text on the same line; take
		// only the base64 token.
		if sp := strings.IndexAny(payload, " \t\r"); sp >= 0 {
			payload = payload[:sp]
		}
		raw, err := base64.StdEncoding.DecodeString(payload)
		if err != nil {
			continue
		}
		var resp guestResp
		if json.Unmarshal(raw, &resp) != nil {
			continue
		}
		if resp.Ready {
			w.rpcMu.Lock()
			ch := w.readyCh
			w.rpcMu.Unlock()
			if ch != nil {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
			continue
		}
		w.dispatchResp(resp)
	}
}

func (w *Workspace) dispatchResp(resp guestResp) {
	w.rpcMu.Lock()
	ch := w.pending[resp.ID]
	w.rpcMu.Unlock()
	if ch != nil {
		select {
		case ch <- resp:
		default:
		}
	}
}

// limitCPU applies a best-effort CPU quota with cpulimit when it is installed
// (Linux/macOS). Windows relies on the host scheduler.
func (w *Workspace) limitCPU(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil || runtime.GOOS == "windows" {
		return
	}
	cp, err := exec.LookPath("cpulimit")
	if err != nil {
		return
	}
	limit := int(w.opt.VCPU / 10)
	if limit <= 0 {
		limit = 1
	}
	if limit > 100 {
		limit = 100
	}
	c := exec.Command(cp, "-p", strconv.Itoa(cmd.Process.Pid), "-l", strconv.Itoa(limit))
	if err := c.Start(); err != nil {
		return
	}
	w.mu.Lock()
	w.limitCmd = c
	w.mu.Unlock()
	_ = c.Wait()
}

func (w *Workspace) killLocked() {
	if w.limitCmd != nil && w.limitCmd.Process != nil {
		_ = w.limitCmd.Process.Kill()
		w.limitCmd = nil
	}
	w.rpcMu2.Lock()
	if w.rpcConn != nil {
		_ = w.rpcConn.Close()
		w.rpcConn = nil
	}
	w.rpcMu2.Unlock()
	if w.serial != nil {
		_ = w.serial.Close()
		w.serial = nil
	}
	if w.stdin != nil {
		_ = w.stdin.Close()
		w.stdin = nil
	}
	if w.cmd != nil && w.cmd.Process != nil {
		_ = w.cmd.Process.Kill()
		_ = w.cmd.Wait()
		w.cmd = nil
	}
	w.rpcMu.Lock()
	for id, ch := range w.pending {
		close(ch)
		delete(w.pending, id)
	}
	w.rpcMu.Unlock()
}

// Freeze pauses the VM (no guest execution, instant resume).
func (w *Workspace) Freeze() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state != "running" {
		return nil
	}
	if err := w.replLocked("pause"); err != nil {
		return err
	}
	w.state = "frozen"
	return nil
}

// Resume unpauses a frozen VM.
func (w *Workspace) Resume() error {
	w.mu.Lock()
	if w.state != "frozen" {
		w.mu.Unlock()
		return nil
	}
	if err := w.replLocked("resume"); err != nil {
		w.mu.Unlock()
		return err
	}
	w.state = "running"
	w.lastUse = time.Now()
	w.mu.Unlock()
	// Re-initialise the guest NIC after pause/resume: OpenVMM's virtio-net
	// device does not resume in a state the guest driver expects, so packets
	// are dropped until the guest driver rebinds the PCI function.
	if w.netEnabled() {
		w.dropRPC()
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = w.configureGuestNetwork(ctx, true)
		_ = w.connectRPC(ctx, 5*time.Second)
	}
	return nil
}

func (w *Workspace) replLocked(line string) error {
	if w.stdin == nil {
		return errors.New("workspace not running")
	}
	// stdin is the interactive REPL directly: the guest-console stdin bridge
	// (console_in) only exists when a serial port is bound to "console", and
	// we bind COM1 to a TCP listener (and optionally virtio-console) instead.
	_, err := io.WriteString(w.stdin, line+"\n")
	return err
}

// Snapshot pauses the VM, saves a full OpenVMM snapshot (memory + device
// state) and terminates the OpenVMM process. The persistent disk stays in
// place. Start() restores the snapshot in milliseconds.
func (w *Workspace) Snapshot() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state == "snapshotted" || w.state == "closed" || w.state == "new" {
		return nil
	}
	if w.state == "frozen" {
		// save-snapshot itself pauses the VM; resume first so the saved state is
		// not double-paused (OpenVMM restore starts paused).
		_ = w.replLocked("resume")
		w.state = "running"
	}
	if w.state == "running" {
		// best effort sync inside the guest before saving
		cctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, _ = w.call(cctx, guestReq{OP: "exec", Cmd: "sync", TimeoutS: 2})
		cancel()
	}
	tmp := w.snapTempDir()
	// OpenVMM refuses to save into an existing directory; it creates it itself.
	_ = os.RemoveAll(tmp)
	if err := w.replLocked("save-snapshot " + tmp); err != nil {
		_ = os.RemoveAll(tmp)
		return err
	}
	// Wait for OpenVMM to finish writing state.bin + manifest.bin + memory.bin.
	deadline := time.Now().Add(30 * time.Second)
	for {
		st1, e1 := os.Stat(filepath.Join(tmp, "state.bin"))
		st2, e2 := os.Stat(filepath.Join(tmp, "manifest.bin"))
		st3, e3 := os.Stat(filepath.Join(tmp, "memory.bin"))
		if e1 == nil && e2 == nil && e3 == nil && st1.Size() > 0 && st2.Size() > 0 && st3.Size() > 0 {
			// Give OpenVMM a moment to finish flushing; then verify sizes are stable.
			time.Sleep(400 * time.Millisecond)
			if s3, err := os.Stat(filepath.Join(tmp, "memory.bin")); err == nil && s3.Size() == st3.Size() {
				break
			}
		}
		if time.Now().After(deadline) {
			_ = os.RemoveAll(tmp)
			return errors.New("save-snapshot timed out")
		}
		time.Sleep(100 * time.Millisecond)
	}
	// OpenVMM blocks resume after a snapshot save; stop it.
	w.killLocked()
	_ = os.RemoveAll(w.snapDir())
	if err := os.Rename(tmp, w.snapDir()); err != nil {
		return err
	}
	// The snapshot memory.bin is normally hard-linked to mem.bin; drop the
	// live memory file so only the snapshot's copy remains.
	_ = os.Remove(w.memPath())
	w.state = "snapshotted"
	return nil
}

// reaperLoop freezes idle VMs and snapshots long-idle VMs.
func (w *Workspace) reaperLoop() {
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for range t.C {
		w.mu.Lock()
		if w.state == "closed" {
			w.mu.Unlock()
			return
		}
		state := w.state
		idle := time.Since(w.lastUse)
		idleOK := idle >= w.opt.FreezeIdle
		w.mu.Unlock()
		if !idleOK {
			continue
		}
		// Do not freeze while a guest RPC is in flight (it would never answer).
		w.busyMu.Lock()
		busy := w.busy > 0
		w.busyMu.Unlock()
		if busy {
			continue
		}
		if state == "running" && idle >= w.opt.FreezeIdle {
			if err := w.Freeze(); err == nil {
				slog.Info("workspace frozen after idle", "id", w.id, "idle", idle.Round(time.Second))
				continue
			} else {
				slog.Warn("freeze failed", "id", w.id, "err", err)
			}
		}
		if (state == "frozen" || state == "running") && w.opt.SnapIdle > 0 && idle >= w.opt.SnapIdle {
			if err := w.Snapshot(); err == nil {
				slog.Info("workspace snapshotted after idle", "id", w.id, "idle", idle.Round(time.Second))
			} else {
				slog.Warn("snapshot failed", "id", w.id, "err", err)
			}
		}
	}
}

// Close terminates the VM, keeping the persistent disk (and any snapshot).
func (w *Workspace) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.state == "closed" {
		return nil
	}
	if w.state == "frozen" {
		_ = w.replLocked("resume")
	}
	if w.state == "running" {
		cctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, _ = w.call(cctx, guestReq{OP: "exec", Cmd: "sync", TimeoutS: 1})
		cancel()
	}
	w.killLocked()
	w.state = "closed"
	return nil
}

// Delete removes every artifact of the workspace.
func (w *Workspace) Delete() error {
	_ = w.Close()
	return os.RemoveAll(w.dir)
}
