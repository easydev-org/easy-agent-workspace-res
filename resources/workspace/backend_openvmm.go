package workspace

import (
	"context"
	"sync"
	"time"

	"github.com/easydev-org/easy-agent-workspace-res/internal/workspace"
)

// OpenVMMOptions configures the OpenVMM backend.
type OpenVMMOptions = workspace.Options

// OpenVMM is the production Backend: one OpenVMM microVM per workspace id.
type OpenVMM struct {
	opt workspace.Options
	mu  sync.Mutex
	vms map[string]*workspace.Workspace
}

// NewOpenVMM creates the OpenVMM backend. VMs are cold-started on demand and
// idle-paused / snapshotted by each workspace's own reaper.
func NewOpenVMM(opt workspace.Options) *OpenVMM {
	return &OpenVMM{opt: opt, vms: map[string]*workspace.Workspace{}}
}

func (b *OpenVMM) get(id string) (*workspace.Workspace, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if w, ok := b.vms[id]; ok {
		return w, nil
	}
	w, err := workspace.New(id, b.opt)
	if err != nil {
		return nil, err
	}
	b.vms[id] = w
	return w, nil
}

func (b *OpenVMM) forget(id string) {
	b.mu.Lock()
	delete(b.vms, id)
	b.mu.Unlock()
}

func toStatus(st workspace.Status) Status {
	return Status{ID: st.ID, State: st.State, Backend: st.Backend, Isolation: st.Isolation,
		Hypervisor: st.Hypervisor, LastUse: st.LastUse, Snapshot: st.Snapshot, Running: st.Running}
}

func (b *OpenVMM) Create(ctx context.Context, id string) (Status, error) {
	w, err := b.get(id)
	if err != nil {
		return Status{}, err
	}
	if err := w.Start(ctx); err != nil {
		return Status{}, err
	}
	return toStatus(w.Status()), nil
}

func (b *OpenVMM) Status(ctx context.Context, id string) Status {
	w, err := b.get(id)
	if err != nil {
		return Status{ID: id, State: "error", Backend: "openvmm", Isolation: "vm"}
	}
	return toStatus(w.Status())
}

func (b *OpenVMM) Exec(ctx context.Context, id, cmd string, timeoutS int) (string, int, error) {
	w, err := b.get(id)
	if err != nil {
		return "", -1, err
	}
	return w.Exec(ctx, cmd, timeoutS)
}

func (b *OpenVMM) ReadFile(ctx context.Context, id, path string, offset, limit int64) ([]byte, int64, error) {
	w, err := b.get(id)
	if err != nil {
		return nil, 0, err
	}
	return w.ReadFile(ctx, path, offset, limit)
}

func (b *OpenVMM) WriteFile(ctx context.Context, id, path string, data []byte, appendMode bool) (int64, error) {
	w, err := b.get(id)
	if err != nil {
		return 0, err
	}
	return w.WriteFile(ctx, path, data, appendMode)
}

func (b *OpenVMM) List(ctx context.Context, id, path string) ([]File, error) {
	w, err := b.get(id)
	if err != nil {
		return nil, err
	}
	es, err := w.List(ctx, path)
	if err != nil {
		return nil, err
	}
	out := make([]File, 0, len(es))
	for _, e := range es {
		out = append(out, File{Name: e.Name, IsDir: e.IsDir, Size: e.Size})
	}
	return out, nil
}

func (b *OpenVMM) Stat(ctx context.Context, id, path string) (int64, string, error) {
	w, err := b.get(id)
	if err != nil {
		return 0, "", err
	}
	return w.Stat(ctx, path)
}

func (b *OpenVMM) Freeze(ctx context.Context, id string) error {
	w, err := b.get(id)
	if err != nil {
		return err
	}
	return w.Freeze()
}

func (b *OpenVMM) Resume(ctx context.Context, id string) error {
	w, err := b.get(id)
	if err != nil {
		return err
	}
	return w.Resume()
}

func (b *OpenVMM) Snapshot(ctx context.Context, id string) error {
	w, err := b.get(id)
	if err != nil {
		return err
	}
	return w.Snapshot()
}

func (b *OpenVMM) Delete(ctx context.Context, id string) error {
	w, err := b.get(id)
	if err != nil {
		return err
	}
	b.forget(id)
	return w.Delete()
}

// CloseAll closes every VM (called on service shutdown). Disks and snapshots
// are kept on disk for the next start.
func (b *OpenVMM) CloseAll() {
	b.mu.Lock()
	vms := b.vms
	b.vms = map[string]*workspace.Workspace{}
	b.mu.Unlock()
	for _, w := range vms {
		_ = w.Close()
	}
}

var _ Backend = (*OpenVMM)(nil)
var _ = time.Second
