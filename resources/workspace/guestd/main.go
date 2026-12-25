//go:build linux

// guestd runs as PID 1 inside the workspace microVM. It mounts the
// persistent ext4 disk at /workspace and speaks a line-oriented protocol on
// the serial console: every frame is "WSP:" + base64(JSON) + "\n".
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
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

const root = "/workspace"

var outMu sync.Mutex

func emit(r Response) {
	raw, _ := json.Marshal(r)
	line := []byte("WSP:" + base64.StdEncoding.EncodeToString(raw) + "\n")
	outMu.Lock()
	// Write the whole frame: a single Write to the serial tty can be partial
	// for large payloads (e.g. read_file of a multi-MB file), which would cut
	// the frame and hang the host's line scanner forever.
	for len(line) > 0 {
		n, err := os.Stdout.Write(line)
		if n > 0 {
			line = line[n:]
		}
		if err != nil {
			if n == 0 {
				break
			}
		}
	}
	outMu.Unlock()
}

func main() {
	_ = os.MkdirAll("/proc", 0755)
	_ = unix.Mount("proc", "/proc", "proc", 0, "")
	_ = os.MkdirAll("/sys", 0755)
	_ = unix.Mount("sysfs", "/sys", "sysfs", 0, "")
	_ = os.MkdirAll("/dev", 0755)
	_ = unix.Mount("devtmpfs", "/dev", "devtmpfs", 0, "")
	_ = os.MkdirAll(root, 0755)
	_ = os.MkdirAll("/tmp", 0755)
	// Wait briefly for the virtio-blk device to appear, then mount it. If the
	// disk is missing/blank, keep the VM alive with an empty /workspace and
	// report the problem through every request instead of hanging boot.
	mounted := false
	for i := 0; i < 50; i++ {
		if _, err := os.Stat("/dev/vda"); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := unix.Mount("/dev/vda", root, "ext4", 0, ""); err != nil {
		emit(Response{OK: false, Error: "mount /dev/vda: " + err.Error()})
	} else {
		mounted = true
	}
	rawTerminal(0)
	emit(Response{Ready: true, OK: mounted})

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 0, 64*1024), 64*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if !strings.HasPrefix(line, "WSP:") {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(line, "WSP:"))
		if err != nil {
			continue
		}
		var req Request
		if json.Unmarshal(raw, &req) != nil {
			continue
		}
		go handle(req)
	}
}

func rawTerminal(fd int) {
	old, err := unix.IoctlGetTermios(fd, unix.TCGETS)
	if err != nil {
		return
	}
	t := *old
	t.Lflag &^= unix.ECHO | unix.ICANON | unix.ISIG | unix.IEXTEN
	t.Iflag &^= unix.ICRNL | unix.IXON
	t.Cc[unix.VMIN] = 1
	t.Cc[unix.VTIME] = 0
	_ = unix.IoctlSetTermios(fd, unix.TCSETS, &t)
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

func handle(req Request) {
	defer func() {
		if r := recover(); r != nil {
			emit(Response{ID: req.ID, OK: false, Error: fmt.Sprint("panic: ", r)})
		}
	}()
	switch req.OP {
	case "ping":
		emit(Response{ID: req.ID, OK: true})
	case "exec":
		timeout := time.Duration(req.TimeoutS) * time.Second
		if timeout <= 0 {
			timeout = 60 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		cmd := exec.CommandContext(ctx, "/bin/busybox", "sh", "-c", req.Cmd)
		cmd.Dir = root
		cmd.Env = []string{"PATH=/bin:/sbin:/usr/bin:/usr/sbin", "HOME=/workspace", "PWD=/workspace"}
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
		emit(Response{ID: req.ID, OK: err == nil || code >= 0, Output: base64.StdEncoding.EncodeToString(buf.Bytes()), ExitCode: code,
			Error: func() string {
				if ctx.Err() == context.DeadlineExceeded {
					return "timeout"
				}
				return ""
			}()})
	case "read_file":
		full, err := safePath(req.Path)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		data, err := os.ReadFile(full)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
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
		emit(Response{ID: req.ID, OK: true, Data: base64.StdEncoding.EncodeToString(data[off:end]), Size: total})
	case "write_file":
		full, err := safePath(req.Path)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		data, err := base64.StdEncoding.DecodeString(req.Content)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: "bad base64: " + err.Error()})
			return
		}
		if err := os.MkdirAll(filepath.Dir(full), 0755); err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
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
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		_, werr := f.Write(data)
		_ = f.Close()
		if werr != nil {
			emit(Response{ID: req.ID, OK: false, Error: werr.Error()})
			return
		}
		emit(Response{ID: req.ID, OK: true, Size: int64(len(data))})
	case "list":
		full, err := safePath(req.Path)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		des, err := os.ReadDir(full)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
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
		emit(Response{ID: req.ID, OK: true, Entries: out})
	case "stat":
		full, err := safePath(req.Path)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		info, err := os.Stat(full)
		if err != nil {
			emit(Response{ID: req.ID, OK: false, Error: err.Error()})
			return
		}
		emit(Response{ID: req.ID, OK: true, Size: info.Size(), Mode: info.Mode().String()})
	default:
		emit(Response{ID: req.ID, OK: false, Error: "unknown op " + req.OP})
	}
}

var _ = unsafe.Pointer(nil)
