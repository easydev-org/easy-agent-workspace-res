//go:build linux

// guestd runs as PID 1 inside the workspace microVM. It mounts the
// persistent ext4 disk at /workspace, configures the virtio-net interface
// itself (from the workspace-res kernel cmdline) and serves the control
// protocol exclusively over TCP on 10.0.0.2:7777 (virtio-net / consomme).
//
// There is no serial fallback: the serial port is only the kernel console
// (written to a log file on the host) and never carries requests.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

type Request struct {
	ID       int64  `json:"id"`
	OP       string `json:"op"`
	Path     string `json:"path,omitempty"`
	Cmd      string `json:"cmd,omitempty"`
	Content  string `json:"content,omitempty"` // base64
	Append   bool   `json:"append,omitempty"`
	Offset   int64  `json:"offset,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
	TimeoutS int    `json:"timeout_s,omitempty"`
}

type Response struct {
	ID       int64  `json:"id"`
	OK       bool   `json:"ok"`
	Output   string `json:"output,omitempty"` // base64
	ExitCode int    `json:"exit_code,omitempty"`
	Data     string `json:"data,omitempty"` // base64
	Entries  []File `json:"entries,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Mode     string `json:"mode,omitempty"`
	Error    string `json:"error,omitempty"`
	Ready    bool   `json:"ready,omitempty"`
}

type File struct {
	Name  string `json:"name"`
	IsDir bool   `json:"is_dir"`
	Size  int64  `json:"size"`
}

const (
	root        = "/workspace"
	guestIP     = "10.0.0.2"
	guestCIDR   = "10.0.0.2/24"
	gatewayIP   = "10.0.0.1"
	listenAddr  = "0.0.0.0:7777"
	busyboxPath = "/bin/busybox"
)

// transport is one client connection (always TCP).
type transport struct {
	w  *bufio.Writer
	mu sync.Mutex
}

func emitTo(t *transport, r Response) {
	raw, _ := json.Marshal(r)
	line := append(raw, '\n')
	t.mu.Lock()
	_, _ = t.w.Write(line)
	_ = t.w.Flush()
	t.mu.Unlock()
}

func main() {
	// PID 1 mode (minimal initramfs guest: guestd IS the init): mount the
	// pseudo filesystems and the workspace disk. Under systemd (real distro
	// rootfs) guestd is a normal service: systemd already mounted everything
	// and /workspace is a directory on the root filesystem.
	if os.Getpid() == 1 {
		_ = os.MkdirAll("/proc", 0755)
		_ = unix.Mount("proc", "/proc", "proc", 0, "")
		_ = os.MkdirAll("/sys", 0755)
		_ = unix.Mount("sysfs", "/sys", "sysfs", 0, "")
		_ = os.MkdirAll("/dev", 0755)
		_ = unix.Mount("devtmpfs", "/dev", "devtmpfs", 0, "")
		_ = os.MkdirAll(root, 0755)
		_ = os.MkdirAll("/tmp", 0755)
		for i := 0; i < 50; i++ {
			if _, err := os.Stat("/dev/vda"); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if err := unix.Mount("/dev/vda", root, "ext4", 0, ""); err != nil {
			fmt.Fprintln(os.Stderr, "guestd: mount /dev/vda:", err)
		}
	} else {
		_ = os.MkdirAll(root, 0755)
		_ = os.MkdirAll("/tmp", 0755)
	}

	resolv := resolvFromCmdline()
	if err := configureNetwork(resolv, false); err != nil {
		fmt.Fprintln(os.Stderr, "guestd: configure network:", err)
	}
	go networkWatchdog(resolv)
	serveTCP()
}

// resolvFromCmdline extracts ws.resolv=<base64> from /proc/cmdline. The host
// passes the guest's /etc/resolv.conf this way (nameserver + search domains)
// because there is no serial control channel.
func resolvFromCmdline() string {
	raw, _ := os.ReadFile("/proc/cmdline")
	for _, f := range strings.Fields(string(raw)) {
		if v, ok := strings.CutPrefix(f, "ws.resolv="); ok {
			b, err := base64.StdEncoding.DecodeString(v)
			if err == nil && len(b) > 0 {
				return string(b)
			}
		}
	}
	return "nameserver 10.0.0.1\noptions ndots:5\n"
}

// haveBusybox reports whether the minimal initramfs busybox exists. Full
// distro rootfs (systemd) guests use the real coreutils/iproute2 instead.
func haveBusybox() bool {
	_, err := os.Stat(busyboxPath)
	return err == nil
}

func bb(args ...string) error {
	name, argv := busyboxPath, args
	if !haveBusybox() {
		if len(args) == 0 {
			return nil
		}
		name, argv = args[0], args[1:]
	}
	cmd := exec.Command(name, argv...)
	cmd.Env = []string{"PATH=/usr/local/sbin:/usr/local/bin:/bin:/sbin:/usr/bin:/usr/sbin"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %v: %s", name, strings.Join(argv, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// configureNetwork brings up eth0 with the static consomme topology. When
// restore is true the NIC's virtio-pci function is unbound and rebound first:
// after a pause or a snapshot restore OpenVMM's virtio-net state no longer
// matches what the guest driver expects and packets are dropped until the
// driver re-initialises the device.
func configureNetwork(resolv string, restore bool) error {
	for i := 0; i < 300; i++ {
		if _, err := os.Stat("/sys/class/net/eth0"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if restore {
		rebindNIC()
	}
	if err := bb("ip", "link", "set", "eth0", "up"); err != nil {
		return err
	}
	// Adding an address/route that already exists is harmless (error ignored).
	_ = bb("ip", "addr", "add", guestCIDR, "dev", "eth0")
	_ = bb("ip", "route", "add", "default", "via", gatewayIP)
	_ = os.MkdirAll("/etc", 0755)
	_ = os.WriteFile("/etc/resolv.conf", []byte(resolv), 0644)
	return nil
}

// rebindNIC unloads and reloads the virtio-net PCI function in the guest, then
// waits for the interface to reappear. /sys/class/net/eth0/device links to
// .../virtioN, so the PCI address is found via /sys/bus/pci/devices.
func rebindNIC() {
	pciAddr := ""
	for i := 0; i < 50 && pciAddr == ""; i++ {
		ents, _ := filepath.Glob("/sys/bus/pci/devices/0000:*")
		for _, p := range ents {
			if _, err := os.Stat(filepath.Join(p, "net", "eth0")); err != nil {
				// virtio device dir is p/virtioN/net/eth0
				if ms, _ := filepath.Glob(filepath.Join(p, "virtio*", "net", "eth0")); len(ms) > 0 {
					pciAddr = filepath.Base(p)
					break
				}
			}
		}
		if pciAddr == "" {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if pciAddr == "" {
		return
	}
	_ = os.WriteFile("/sys/bus/pci/drivers/virtio-pci/unbind", []byte(pciAddr), 0)
	time.Sleep(500 * time.Millisecond)
	_ = os.WriteFile("/sys/bus/pci/drivers/virtio-pci/bind", []byte(pciAddr), 0)
	for i := 0; i < 100; i++ {
		if _, err := os.Stat("/sys/class/net/eth0"); err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
}

// pingGateway sends one ICMP echo to the consomme gateway and waits for the
// reply. Consomme answers gateway pings itself, so this tests the virtio-net
// path (guest driver <-> consomme) without depending on host network/DNS.
func pingGateway(timeout time.Duration) bool {
	c, err := net.ListenPacket("ip4:icmp", "0.0.0.0")
	if err != nil {
		return false
	}
	defer c.Close()
	id := uint16(os.Getpid() & 0xffff)
	msg := make([]byte, 8+8)
	msg[0] = 8 // echo request
	msg[1] = 0
	msg[4] = byte(id >> 8)
	msg[5] = byte(id)
	msg[6] = 0
	msg[7] = 1
	copy(msg[8:], []byte("wd"))
	// checksum
	var sum uint32
	for i := 0; i < len(msg); i += 2 {
		sum += uint32(msg[i])<<8 | uint32(msg[i+1])
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	cs := ^uint16(sum)
	msg[2] = byte(cs >> 8)
	msg[3] = byte(cs)
	dst := &net.IPAddr{IP: net.ParseIP(gatewayIP)}
	if _, err := c.WriteTo(msg, dst); err != nil {
		return false
	}
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 256)
	for {
		n, _, err := c.ReadFrom(buf)
		if err != nil {
			return false
		}
		if n >= 8 && buf[0] == 0 { // echo reply
			return true
		}
	}
}

// networkWatchdog checks the virtio-net path periodically and re-initialises
// the NIC when it breaks (after pause/resume, snapshot restore, or a NIC
// glitch). This replaces the old serial-driven rebind.
func networkWatchdog(resolv string) {
	for {
		time.Sleep(1500 * time.Millisecond)
		if pingGateway(700 * time.Millisecond) {
			continue
		}
		// Two more checks 300ms apart before deciding the virtio-net path is
		// broken (avoids rebinding on a single lost packet).
		ok := false
		for i := 0; i < 2; i++ {
			time.Sleep(300 * time.Millisecond)
			if pingGateway(700 * time.Millisecond) {
				ok = true
				break
			}
		}
		if ok {
			continue
		}
		fmt.Fprintln(os.Stderr, "guestd: network watchdog: rebinding NIC")
		if err := configureNetwork(resolv, true); err != nil {
			fmt.Fprintln(os.Stderr, "guestd: watchdog configure:", err)
		}
	}
}

// serveTCP accepts control connections and serves JSON-line requests.
func serveTCP() {
	var ln net.Listener
	for i := 0; i < 600; i++ {
		if _, err := os.Stat("/sys/class/net/eth0"); err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		l, err := net.Listen("tcp", listenAddr)
		if err == nil {
			ln = l
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if ln == nil {
		fmt.Fprintln(os.Stderr, "guestd: cannot listen on", listenAddr)
		os.Exit(1)
	}
	for {
		c, err := ln.Accept()
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		go serveConn(c)
	}
}

func serveConn(c net.Conn) {
	defer c.Close()
	t := &transport{w: bufio.NewWriterSize(c, 256*1024)}
	sc := bufio.NewScanner(c)
	sc.Buffer(make([]byte, 0, 64*1024), 64*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var req Request
		if json.Unmarshal([]byte(line), &req) != nil {
			continue
		}
		go handle(t, req)
	}
}

func safePath(p string) (string, error) {
	if p == "" {
		return root, nil
	}
	clean := filepath.Clean("/" + p)
	full := filepath.Join(root, clean)
	if full != root && !strings.HasPrefix(full, root+"/") {
		return "", fmt.Errorf("path escapes workspace")
	}
	return full, nil
}

func handle(trans *transport, req Request) {
	defer func() {
		if r := recover(); r != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: fmt.Sprint("panic: ", r)})
		}
	}()
	switch req.OP {
	case "ping":
		emitTo(trans, Response{ID: req.ID, OK: true})
	case "exec":
		timeout := time.Duration(req.TimeoutS) * time.Second
		if timeout <= 0 {
			timeout = 60 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		var cmd *exec.Cmd
		if haveBusybox() {
			cmd = exec.CommandContext(ctx, busyboxPath, "sh", "-c", req.Cmd)
		} else {
			cmd = exec.CommandContext(ctx, "/bin/sh", "-c", req.Cmd)
		}
		cmd.Dir = root
		cmd.Env = []string{"PATH=/usr/local/sbin:/usr/local/bin:/bin:/sbin:/usr/bin:/usr/sbin", "HOME=/workspace", "PWD=/workspace", "TERM=dumb"}
		var buf bytes.Buffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		err := cmd.Run()
		code := 0
		if err != nil {
			code = -1
			if ee, ok := err.(*exec.ExitError); ok {
				code = ee.ExitCode()
			}
		}
		emitTo(trans, Response{ID: req.ID, OK: err == nil || code >= 0, Output: base64.StdEncoding.EncodeToString(buf.Bytes()), ExitCode: code,
			Error: func() string {
				if ctx.Err() == context.DeadlineExceeded {
					return "timeout"
				}
				return ""
			}()})
	case "read_file":
		full, err := safePath(req.Path)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		data, err := os.ReadFile(full)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		total := int64(len(data))
		off := req.Offset
		if off < 0 {
			off = 0
		}
		if off > total {
			off = total
		}
		end := total
		if req.Limit > 0 && off+req.Limit < end {
			end = off + req.Limit
		}
		emitTo(trans, Response{ID: req.ID, OK: true, Data: base64.StdEncoding.EncodeToString(data[off:end]), Size: total})
	case "write_file":
		full, err := safePath(req.Path)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		data, err := base64.StdEncoding.DecodeString(req.Content)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: "bad base64: " + err.Error()})
			return
		}
		if err := os.MkdirAll(filepath.Dir(full), 0755); err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		flags := os.O_CREATE | os.O_WRONLY
		if req.Append {
			flags |= os.O_APPEND
		} else {
			flags |= os.O_TRUNC
		}
		f, err := os.OpenFile(full, flags, 0644)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		_, werr := f.Write(data)
		_ = f.Close()
		if werr != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: werr.Error()})
			return
		}
		emitTo(trans, Response{ID: req.ID, OK: true, Size: int64(len(data))})
	case "list":
		full, err := safePath(req.Path)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		des, err := os.ReadDir(full)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		var out []File
		for _, de := range des {
			info, _ := de.Info()
			size := int64(0)
			if info != nil {
				size = info.Size()
			}
			out = append(out, File{Name: de.Name(), IsDir: de.IsDir(), Size: size})
		}
		emitTo(trans, Response{ID: req.ID, OK: true, Entries: out})
	case "stat":
		full, err := safePath(req.Path)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		info, err := os.Stat(full)
		if err != nil {
			emitTo(trans, Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		emitTo(trans, Response{ID: req.ID, OK: true, Size: info.Size(), Mode: info.Mode().String()})
	default:
		emitTo(trans, Response{ID: req.ID, OK: false, Error: "unknown op " + req.OP})
	}
}

var _ = unsafe.Pointer(nil)
var _ = syscall.Getpid
