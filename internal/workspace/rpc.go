package workspace

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
)

type guestReq struct {
	ID       int64  `json:"id"`
	OP       string `json:"op"`
	Path     string `json:"path,omitempty"`
	Cmd      string `json:"cmd,omitempty"`
	Content  string `json:"content,omitempty"`
	Append   bool   `json:"append,omitempty"`
	Offset   int64  `json:"offset,omitempty"`
	Limit    int64  `json:"limit,omitempty"`
	TimeoutS int    `json:"timeout_s,omitempty"`
}

type guestResp struct {
	ID       int64       `json:"id"`
	OK       bool        `json:"ok"`
	Output   string      `json:"output,omitempty"`
	Data     string      `json:"data,omitempty"`
	Entries  []guestFile `json:"entries,omitempty"`
	Size     int64       `json:"size,omitempty"`
	Mode     string      `json:"mode,omitempty"`
	ExitCode int         `json:"exit_code,omitempty"`
	Error    string      `json:"error,omitempty"`
	Ready    bool        `json:"ready,omitempty"`
}

type guestFile struct {
	Name  string `json:"name"`
	IsDir bool   `json:"is_dir"`
	Size  int64  `json:"size"`
}

// call sends one request to guestd and waits for the matching response.
func (w *Workspace) call(ctx context.Context, req guestReq) (guestResp, error) {
	// Track in-flight guest requests without taking w.mu: call() is also used
	// while spawnLocked/waitReady hold w.mu (no self-deadlock).
	w.busyMu.Lock()
	w.busy++
	w.busyMu.Unlock()
	defer func() {
		w.busyMu.Lock()
		w.busy--
		w.busyMu.Unlock()
	}()
	w.rpcMu.Lock()
	w.nextID++
	req.ID = w.nextID
	ch := make(chan guestResp, 1)
	w.pending[req.ID] = ch
	serial := w.serial
	w.rpcMu.Unlock()
	w.rpcMu2.Lock()
	tcp := w.rpcConn
	w.rpcMu2.Unlock()
	raw, _ := json.Marshal(req)
	var line string
	if tcp != nil {
		// Fast path: plain JSON line over virtio-net (consomme hostfwd -> guestd:7777).
		line = string(raw) + "\n"
		w.rpcWriteMu.Lock()
		_, werr := io.WriteString(tcp, line)
		w.rpcWriteMu.Unlock()
		if werr != nil {
			// Connection dropped (e.g. NIC reset): fall back to serial for this
			// call and let the next resume/reconnect restore the TCP path.
			w.rpcMu2.Lock()
			if w.rpcConn == tcp {
				w.rpcConn = nil
			}
			w.rpcMu2.Unlock()
			_ = tcp.Close()
			tcp = nil
		}
	}
	if tcp == nil {
		if serial == nil {
			return guestResp{}, errors.New("workspace not running")
		}
		line = "WSP:" + base64.StdEncoding.EncodeToString(raw) + "\n"
		w.rpcWriteMu.Lock()
		_, werr := io.WriteString(serial, line)
		w.rpcWriteMu.Unlock()
		if werr != nil {
			return guestResp{}, werr
		}
	}
	select {
	case resp, ok := <-ch:
		if !ok {
			return guestResp{}, errors.New("workspace closed")
		}
		return resp, nil
	case <-ctx.Done():
		return guestResp{}, ctx.Err()
	}
}

// Exec runs a shell command in /workspace.
func (w *Workspace) Exec(ctx context.Context, cmd string, timeoutS int) (string, int, error) {
	if err := w.Start(ctx); err != nil {
		return "", -1, err
	}
	resp, err := w.call(ctx, guestReq{OP: "exec", Cmd: cmd, TimeoutS: timeoutS})
	if err != nil {
		return "", -1, err
	}
	out, _ := base64.StdEncoding.DecodeString(resp.Output)
	if resp.Error != "" && resp.ExitCode == 0 {
		return string(out), resp.ExitCode, errors.New(resp.Error)
	}
	return string(out), resp.ExitCode, nil
}

func (w *Workspace) ReadFile(ctx context.Context, path string, offset, limit int64) ([]byte, int64, error) {
	if err := w.Start(ctx); err != nil {
		return nil, 0, err
	}
	resp, err := w.call(ctx, guestReq{OP: "read_file", Path: path, Offset: offset, Limit: limit})
	if err != nil {
		return nil, 0, err
	}
	if !resp.OK {
		return nil, 0, errors.New(resp.Error)
	}
	data, _ := base64.StdEncoding.DecodeString(resp.Data)
	return data, resp.Size, nil
}

func (w *Workspace) WriteFile(ctx context.Context, path string, data []byte, appendMode bool) (int64, error) {
	if err := w.Start(ctx); err != nil {
		return 0, err
	}
	resp, err := w.call(ctx, guestReq{OP: "write_file", Path: path, Content: base64.StdEncoding.EncodeToString(data), Append: appendMode})
	if err != nil {
		return 0, err
	}
	if !resp.OK {
		return 0, errors.New(resp.Error)
	}
	return resp.Size, nil
}

func (w *Workspace) List(ctx context.Context, path string) ([]guestFile, error) {
	if err := w.Start(ctx); err != nil {
		return nil, err
	}
	resp, err := w.call(ctx, guestReq{OP: "list", Path: path})
	if err != nil {
		return nil, err
	}
	if !resp.OK {
		return nil, errors.New(resp.Error)
	}
	return resp.Entries, nil
}

func (w *Workspace) Stat(ctx context.Context, path string) (int64, string, error) {
	if err := w.Start(ctx); err != nil {
		return 0, "", err
	}
	resp, err := w.call(ctx, guestReq{OP: "stat", Path: path})
	if err != nil {
		return 0, "", err
	}
	if !resp.OK {
		return 0, "", errors.New(resp.Error)
	}
	return resp.Size, resp.Mode, nil
}
