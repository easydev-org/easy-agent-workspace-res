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

// blankExt4Gz is a freshly mkfs.ext4'd 64 MiB image (empty filesystem),
// gzip-compressed to a few KiB. It lets a new workspace be created without
// requiring mkfs.ext4 on the host (Windows / macOS do not have one).
//
//go:embed blank_ext4.gz
var blankExt4Gz []byte

const blankExt4Size = 64 << 20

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
}

type Workspace struct {
	id  string
	opt Options
	dir string

	mu       sync.Mutex
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	serial   net.Conn
	serialLn string
	state    string // new | running | frozen | snapshotted | closed
	lastUse  time.Time
	closed   bool
	reaperOn bool
	replOn   bool
	limitCmd *exec.Cmd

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
		opt.DiskSizeMB = 64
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

// ensureDisk creates the persistent ext4 disk image if absent.
func (w *Workspace) ensureDisk() error {
	if _, err := os.Stat(w.diskPath()); err == nil {
		return nil
	}
	tmp := w.diskPath() + ".tmp"
	_ = os.Remove(tmp)
	// Preferred: mkfs.ext4 at the requested size when available on the host.
	if mkfs, err := exec.LookPath("mkfs.ext4"); err == nil && w.opt.DiskSizeMB != blankExt4Size>>20 {
		f, err := os.Create(tmp)
		if err == nil {
			if err = f.Truncate(int64(w.opt.DiskSizeMB) << 20); err == nil {
				f.Close()
				if out, merr := exec.Command(mkfs, "-q", "-F", "-L", "workspace", tmp).CombinedOutput(); merr == nil {
					return os.Rename(tmp, w.diskPath())
				} else {
					slog.Warn("mkfs.ext4 failed, falling back to embedded image", "err", merr, "out", strings.TrimSpace(string(out)))
				}
			} else {
				f.Close()
			}
			_ = os.Remove(tmp)
		}
	}
	// Cross-platform fallback: decompress the embedded empty 64 MiB ext4 image.
	zr, err := gzip.NewReader(bytes.NewReader(blankExt4Gz))
	if err != nil {
		return fmt.Errorf("embedded ext4 image: %w", err)
	}
	defer zr.Close()
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := io.Copy(f, zr); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write disk image: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, w.diskPath())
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
func (w *Workspace) openvmmArgs(restore bool, serialPort int) []string {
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
	args := w.openvmmArgs(restore, port)
	cmd := exec.Command(w.opt.OpenVMM, args...)
	cmd.Env = os.Environ()
	cmd.Dir = w.dir
	logf, err := os.OpenFile(w.logPath(), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer logf.Close()
	// stdin is the OpenVMM interactive console/REPL. With a non-terminal stdin
	// OpenVMM first forwards bytes to the guest serial console; a single Ctrl-Q
	// (0x11) switches it permanently to REPL mode, where lines like "pause",
	// "resume" and "save-snapshot <dir>" are executed. Keeping the write end
	// open also ties OpenVMM's lifetime to ours: if workspace-res dies, stdin
	// hits EOF and OpenVMM exits.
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
	go w.limitCPU(cmd)
	return nil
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
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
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
	defer w.mu.Unlock()
	if w.state != "frozen" {
		return nil
	}
	if err := w.replLocked("resume"); err != nil {
		return err
	}
	w.state = "running"
	w.lastUse = time.Now()
	return nil
}

func (w *Workspace) replLocked(line string) error {
	if w.stdin == nil {
		return errors.New("workspace not running")
	}
	// OpenVMM's non-terminal stdin starts in guest-console forwarding mode and
	// switches to the REPL when it sees Ctrl-Q (0x11). Send the marker together
	// with the first command so the switch and the command are in one read.
	prefix := ""
	if !w.replOn {
		prefix = "\x11"
		w.replOn = true
	}
	_, err := io.WriteString(w.stdin, prefix+line+"\n")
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
		w.mu.Unlock()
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
