package workspace

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Fake is an in-memory Backend for tests and UI development (no VM).
type Fake struct {
	mu sync.Mutex
	ws map[string]*fakeWS
}

type fakeWS struct {
	state   string
	lastUse time.Time
	files   map[string][]byte
	snap    bool
}

func NewFake() *Fake { return &Fake{ws: map[string]*fakeWS{}} }

func (f *Fake) get(id string) *fakeWS {
	f.mu.Lock()
	defer f.mu.Unlock()
	w, ok := f.ws[id]
	if !ok {
		w = &fakeWS{state: "new", files: map[string][]byte{"/hello.txt": []byte("hello workspace\n")}}
		f.ws[id] = w
	}
	return w
}

func clean(p string) string {
	p = strings.TrimPrefix(p, "/")
	if p == "" {
		return ""
	}
	return "/" + p
}

func (f *Fake) Create(ctx context.Context, id string) (Status, error) {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if w.state == "new" || w.state == "snapshotted" {
		w.state = "running"
	}
	w.lastUse = time.Now()
	return f.statusLocked(id, w), nil
}

func (f *Fake) statusLocked(id string, w *fakeWS) Status {
	return Status{ID: id, State: w.state, Backend: "fake", Isolation: "process", LastUse: w.lastUse,
		Snapshot: w.state == "snapshotted", Running: w.state == "running" || w.state == "frozen"}
}

func (f *Fake) Status(ctx context.Context, id string) Status {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.statusLocked(id, w)
}

func (f *Fake) ensureRunning(w *fakeWS) error {
	if w.state == "frozen" || w.state == "snapshotted" || w.state == "new" {
		w.state = "running"
	}
	w.lastUse = time.Now()
	return nil
}

func (f *Fake) Exec(ctx context.Context, id, cmd string, timeoutS int) (string, int, error) {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.ensureRunning(w)
	cmd = strings.TrimSpace(cmd)
	switch {
	case strings.HasPrefix(cmd, "echo "):
		return strings.TrimPrefix(cmd, "echo ") + "\n", 0, nil
	case cmd == "pwd":
		return "/workspace\n", 0, nil
	case strings.HasPrefix(cmd, "ls"):
		var names []string
		for p := range w.files {
			if !strings.Contains(strings.TrimPrefix(p, "/"), "/") {
				names = append(names, strings.TrimPrefix(p, "/"))
			}
		}
		sort.Strings(names)
		return strings.Join(names, "\n") + "\n", 0, nil
	case strings.HasPrefix(cmd, "cat "):
		p := clean(strings.TrimSpace(strings.TrimPrefix(cmd, "cat ")))
		b, ok := w.files[p]
		if !ok {
			return "cat: " + p + ": No such file or directory\n", 1, nil
		}
		return string(b), 0, nil
	case strings.HasPrefix(cmd, "exit "):
		var code int
		fmt.Sscanf(strings.TrimPrefix(cmd, "exit "), "%d", &code)
		return "", code, nil
	}
	return "ok\n", 0, nil
}

func (f *Fake) ReadFile(ctx context.Context, id, path string, offset, limit int64) ([]byte, int64, error) {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.ensureRunning(w)
	p := clean(path)
	b, ok := w.files[p]
	if !ok {
		return nil, 0, errors.New("no such file: " + p)
	}
	total := int64(len(b))
	if offset < 0 {
		offset = 0
	}
	if offset > total {
		offset = total
	}
	end := total
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	out := make([]byte, end-offset)
	copy(out, b[offset:end])
	return out, total, nil
}

func (f *Fake) WriteFile(ctx context.Context, id, path string, data []byte, appendMode bool) (int64, error) {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.ensureRunning(w)
	p := clean(path)
	if p == "" {
		return 0, errors.New("path is required")
	}
	if appendMode {
		w.files[p] = append(w.files[p], data...)
	} else {
		cp := make([]byte, len(data))
		copy(cp, data)
		w.files[p] = cp
	}
	return int64(len(data)), nil
}

func (f *Fake) List(ctx context.Context, id, path string) ([]File, error) {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.ensureRunning(w)
	dir := clean(path)
	prefix := ""
	if dir != "" {
		prefix = strings.TrimPrefix(dir, "/") + "/"
	}
	seen := map[string]bool{}
	var out []File
	for p, b := range w.files {
		rest := strings.TrimPrefix(p, "/")
		if !strings.HasPrefix(rest, prefix) {
			continue
		}
		rest = strings.TrimPrefix(rest, prefix)
		name := rest
		isDir := false
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			name = rest[:i]
			isDir = true
		}
		if seen[name] {
			continue
		}
		seen[name] = true
		sz := int64(len(b))
		if isDir {
			sz = 0
		}
		out = append(out, File{Name: name, IsDir: isDir, Size: sz})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (f *Fake) Stat(ctx context.Context, id, path string) (int64, string, error) {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	_ = f.ensureRunning(w)
	p := clean(path)
	if p == "" {
		return 0, "drwxr-xr-x", nil
	}
	b, ok := w.files[p]
	if !ok {
		return 0, "", errors.New("no such file: " + p)
	}
	return int64(len(b)), "-rw-r--r--", nil
}

func (f *Fake) Freeze(ctx context.Context, id string) error {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if w.state == "running" {
		w.state = "frozen"
	}
	return nil
}

func (f *Fake) Resume(ctx context.Context, id string) error {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if w.state == "frozen" {
		w.state = "running"
		w.lastUse = time.Now()
	}
	return nil
}

func (f *Fake) Snapshot(ctx context.Context, id string) error {
	w := f.get(id)
	f.mu.Lock()
	defer f.mu.Unlock()
	if w.state != "new" && w.state != "closed" {
		w.state = "snapshotted"
		w.snap = true
	}
	return nil
}

func (f *Fake) Delete(ctx context.Context, id string) error {
	f.mu.Lock()
	delete(f.ws, id)
	f.mu.Unlock()
	return nil
}

var _ Backend = (*Fake)(nil)
