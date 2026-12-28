// Package workspace is the stateful workspace resource service for
// easy-agent: one OpenVMM microVM per workspace id (persistent ext4 disk,
// in-guest agent over serial, idle pause, snapshot/restore).
package workspace

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"strings"
	"time"

	"github.com/easydev-org/easy-agent-core/arp"
)

const (
	ServiceID     = "workspace-res"
	WorkspaceType = "workspace"
)

// File is one directory entry returned by list.
type File struct {
	Name  string `json:"name"`
	IsDir bool   `json:"is_dir"`
	Size  int64  `json:"size"`
}

// Status is the workspace state snapshot returned by status/create.
type Status struct {
	ID         string    `json:"id"`
	State      string    `json:"state"` // new | running | frozen | snapshotted | closed
	Backend    string    `json:"backend"`
	Isolation  string    `json:"isolation"` // vm | process
	Hypervisor string    `json:"hypervisor,omitempty"`
	LastUse    time.Time `json:"last_use"`
	Snapshot   bool      `json:"snapshot"`
	Running    bool      `json:"running"`
}

// Backend is the VM/workspace implementation (OpenVMM in production, Fake in
// tests). Every method is keyed by workspace id; the backend owns lifetime
// and persistence.
type Backend interface {
	Create(ctx context.Context, id string) (Status, error)
	Status(ctx context.Context, id string) Status
	Exec(ctx context.Context, id, cmd string, timeoutS int) (string, int, error)
	ReadFile(ctx context.Context, id, path string, offset, limit int64) ([]byte, int64, error)
	WriteFile(ctx context.Context, id, path string, data []byte, appendMode bool) (int64, error)
	List(ctx context.Context, id, path string) ([]File, error)
	Stat(ctx context.Context, id, path string) (int64, string, error)
	Freeze(ctx context.Context, id string) error
	Resume(ctx context.Context, id string) error
	Snapshot(ctx context.Context, id string) error
	Delete(ctx context.Context, id string) error
}

// Notifier publishes an ARP event (set by main to srv.NotifyEvent).
type Notifier func(ctx context.Context, resourceType, resourceID, eventType string, payload any) error

// Service wires the ARP manifest/methods to a Backend.
type Service struct {
	be     Backend
	files  *arp.FileClient
	svc    *arp.Service
	notify Notifier
}

// Options configures the service.
type Options struct {
	Backend Backend
	Files   *arp.FileClient // shared file service client (upload_file/download_file)
}

func (s *Service) SetNotifier(n Notifier) { s.notify = n }
func (s *Service) ARP() *arp.Service      { return s.svc }

func (s *Service) emit(ctx context.Context, rid, ev string, payload any) {
	if s.notify != nil {
		// Events route by account: the SDK fills account_ids from the account
		// store (every account holding this workspace) and core maps
		// account_id → agent_id via its binding table.
		_ = s.notify(ctx, WorkspaceType, rid, ev, payload)
	}
}

func New(opt Options) *Service {
	be := opt.Backend
	if be == nil {
		be = NewFake()
	}
	s := &Service{be: be, files: opt.Files}
	svc := arp.New(ServiceID, "0.0.1")
	svc.Description = "Persistent Linux microVM workspace backed by OpenVMM (KVM/WHP/HVF): exec, files, idle pause, snapshot/restore."
	svc.Descriptions = arp.L("Persistent Linux microVM workspace backed by OpenVMM (KVM/WHP/HVF): exec, files, idle pause, snapshot/restore.",
		"基于 OpenVMM（KVM/WHP/HVF）的持久化 Linux 微虚机工作区：命令执行、文件读写、空闲暂停、快照/恢复。")
	svc.Resource(arp.ResourceType{Type: WorkspaceType, Stateful: true,
		Description:  "One OpenVMM microVM per workspace id; files persist on an ext4 disk. Single role: user.",
		Descriptions: arp.L("One OpenVMM microVM per workspace id; files persist on an ext4 disk. Single role: user.", "每个 workspace id 对应一台 OpenVMM 微虚机；文件持久化在 ext4 磁盘上。单一角色：user。")})
	svc.Roles(WorkspaceType, map[string]arp.Role{
		"user": {Level: 10, Description: "workspace user: can run commands and read/write files in the workspace",
			Descriptions: arp.L("workspace user: can run commands and read/write files in the workspace", "工作区用户：可在工作区内执行命令、读写文件")},
	})
	svc.WithUI(WorkspaceType, arp.UI{Base: "/res-ui/" + ServiceID + "/0.0.1/", Version: "0.0.1",
		Detail: "workspace/panel", Icon: "workspace/icon", Height: 260})
	svc.Event(WorkspaceType, arp.EventDecl{EventType: "state_changed",
		Description:  "Workspace state changed (new/running/frozen/snapshotted/closed).",
		Descriptions: arp.L("Workspace state changed (new/running/frozen/snapshotted/closed).", "工作区状态变化（new/running/frozen/snapshotted/closed）。"),
		PayloadSchema: map[string]any{"type": "object", "properties": map[string]any{
			"id": map[string]any{"type": "string"}, "state": map[string]any{"type": "string"},
		}}})
	svc.Messages(map[string]arp.L10n{
		"workspace.id_required":      arp.L("resource_id (workspace id) is required", "必须提供 resource_id（工作区 ID）"),
		"workspace.create_failed":    arp.L("create workspace: %s", "创建工作区失败：%s"),
		"workspace.start_failed":     arp.L("start workspace: %s", "启动工作区失败：%s"),
		"workspace.exec_failed":      arp.L("exec failed: %s", "执行命令失败：%s"),
		"workspace.write_failed":     arp.L("write file failed: %s", "写入文件失败：%s"),
		"workspace.file_not_found":   arp.L("file not found: %s", "文件不存在：%s"),
		"workspace.path_not_found":   arp.L("path not found: %s", "路径不存在：%s"),
		"workspace.file_service_off": arp.L("file service not configured", "未配置文件服务"),
		"workspace.upload_failed":    arp.L("file upload failed: %s", "文件上传失败：%s"),
		"workspace.download_failed":  arp.L("file download failed: %s", "文件下载失败：%s"),
		"workspace.operation_failed": arp.L("%s failed: %s", "%s 失败：%s"),
	})
	s.svc = svc
	s.register()
	return s
}

func (s *Service) register() {
	svc := s.svc
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "create", Effect: "write", Idempotent: true, TimeoutMS: 60000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Create/start the workspace VM (idempotent).",
		Descriptions: arp.L("Create/start the workspace VM (idempotent).", "创建/启动工作区虚机（幂等）。")},
		func(ctx *arp.Ctx, a EmptyArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			st, err := s.be.Create(ctx.Cancel, ctx.Resource)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.create_failed", nil, err.Error())
			}
			s.emit(ctx.Cancel, ctx.Resource, "state_changed", map[string]any{"id": st.ID, "state": st.State})
			return st, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "status", Effect: "read", TimeoutMS: 5000, RequiredScope: "workspace:read", RequiredRole: "user",
		Description:  "Get workspace state (new/running/frozen/snapshotted).",
		Descriptions: arp.L("Get workspace state (new/running/frozen/snapshotted).", "获取工作区状态（new/running/frozen/snapshotted）。"),
		UI:           &arp.UI{Card: "workspace/status-card", Height: 160}},
		func(ctx *arp.Ctx, a EmptyArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			return s.be.Status(ctx.Cancel, ctx.Resource), nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "exec", Effect: "write", TimeoutMS: 600000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Run a shell command in /workspace.",
		Descriptions: arp.L("Run a shell command in /workspace.", "在 /workspace 中执行 shell 命令。"),
		UI:           &arp.UI{Card: "workspace/exec-card", Height: 220}},
		func(ctx *arp.Ctx, a ExecArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			out, code, err := s.be.Exec(ctx.Cancel, ctx.Resource, a.Cmd, a.TimeoutS)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.exec_failed", map[string]any{"output": out, "exit_code": code}, err.Error())
			}
			return map[string]any{"output": out, "exit_code": code}, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "read_file", Effect: "read", TimeoutMS: 60000, RequiredScope: "workspace:read", RequiredRole: "user",
		Description:  "Read a file in the workspace (returns base64).",
		Descriptions: arp.L("Read a file in the workspace (returns base64).", "读取工作区中的文件（返回 base64）。")},
		func(ctx *arp.Ctx, a ReadFileArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			data, size, err := s.be.ReadFile(ctx.Cancel, ctx.Resource, a.Path, a.Offset, a.Limit)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrNotFound, "workspace.file_not_found", map[string]any{"path": a.Path}, err.Error())
			}
			return map[string]any{"content_base64": b64(data), "size": size}, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "write_file", Effect: "write", TimeoutMS: 60000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Write a file in the workspace (content or content_base64).",
		Descriptions: arp.L("Write a file in the workspace (content or content_base64).", "写入工作区中的文件（content 或 content_base64）。")},
		func(ctx *arp.Ctx, a WriteFileArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			data, derr := a.decode()
			if derr != nil {
				return nil, arp.InvalidArgs(WorkspaceType+".write_file", []arp.Violation{{Path: "content_base64", Expected: "valid base64 string", Actual: "invalid base64", Message: derr.Error()}})
			}
			n, err := s.be.WriteFile(ctx.Cancel, ctx.Resource, a.Path, data, a.Append)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.write_failed", nil, err.Error())
			}
			return map[string]any{"written": n}, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "list", Effect: "read", TimeoutMS: 30000, RequiredScope: "workspace:read", RequiredRole: "user",
		Description:  "List a directory in the workspace.",
		Descriptions: arp.L("List a directory in the workspace.", "列出工作区中的目录。")},
		func(ctx *arp.Ctx, a PathArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			entries, err := s.be.List(ctx.Cancel, ctx.Resource, a.Path)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrNotFound, "workspace.path_not_found", map[string]any{"path": a.Path}, err.Error())
			}
			return map[string]any{"entries": entries}, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "stat", Effect: "read", TimeoutMS: 30000, RequiredScope: "workspace:read", RequiredRole: "user",
		Description:  "Stat a path in the workspace.",
		Descriptions: arp.L("Stat a path in the workspace.", "查看工作区中路径的元信息。")},
		func(ctx *arp.Ctx, a PathArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			size, mode, err := s.be.Stat(ctx.Cancel, ctx.Resource, a.Path)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrNotFound, "workspace.path_not_found", map[string]any{"path": a.Path}, err.Error())
			}
			return map[string]any{"size": size, "mode": mode}, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "freeze", Effect: "write", Idempotent: true, TimeoutMS: 30000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Pause the workspace VM (instant resume on next use).",
		Descriptions: arp.L("Pause the workspace VM (instant resume on next use).", "暂停工作区虚机（下次使用时立即恢复）。")},
		func(ctx *arp.Ctx, a EmptyArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			if err := s.be.Freeze(ctx.Cancel, ctx.Resource); err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.operation_failed", nil, "freeze", err.Error())
			}
			st := s.be.Status(ctx.Cancel, ctx.Resource)
			s.emit(ctx.Cancel, ctx.Resource, "state_changed", map[string]any{"id": st.ID, "state": st.State})
			return st, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "resume", Effect: "write", Idempotent: true, TimeoutMS: 30000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Resume a frozen workspace VM.",
		Descriptions: arp.L("Resume a frozen workspace VM.", "恢复已暂停的工作区虚机。")},
		func(ctx *arp.Ctx, a EmptyArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			if err := s.be.Resume(ctx.Cancel, ctx.Resource); err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.operation_failed", nil, "resume", err.Error())
			}
			st := s.be.Status(ctx.Cancel, ctx.Resource)
			s.emit(ctx.Cancel, ctx.Resource, "state_changed", map[string]any{"id": st.ID, "state": st.State})
			return st, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "snapshot", Effect: "write", Idempotent: true, TimeoutMS: 120000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Save a full VM snapshot (memory + device state) and stop the VM; next use restores in milliseconds.",
		Descriptions: arp.L("Save a full VM snapshot (memory + device state) and stop the VM; next use restores in milliseconds.", "保存完整虚机快照（内存 + 设备状态）并停止虚机；下次使用时毫秒级恢复。")},
		func(ctx *arp.Ctx, a EmptyArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			if err := s.be.Snapshot(ctx.Cancel, ctx.Resource); err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.operation_failed", nil, "snapshot", err.Error())
			}
			st := s.be.Status(ctx.Cancel, ctx.Resource)
			s.emit(ctx.Cancel, ctx.Resource, "state_changed", map[string]any{"id": st.ID, "state": st.State})
			return st, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "delete", Effect: "write", Idempotent: true, TimeoutMS: 60000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Stop and delete the workspace VM and its disk/snapshot.",
		Descriptions: arp.L("Stop and delete the workspace VM and its disk/snapshot.", "停止并删除工作区虚机及其磁盘/快照。")},
		func(ctx *arp.Ctx, a EmptyArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			if err := s.be.Delete(ctx.Cancel, ctx.Resource); err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.operation_failed", nil, "delete", err.Error())
			}
			s.emit(ctx.Cancel, ctx.Resource, "state_changed", map[string]any{"id": ctx.Resource, "state": "closed"})
			return map[string]any{"deleted": true}, nil
		})
	s.registerFiles()
	// Provisioning (account model): core sends account_id + (resource_type,
	// resource_id, role, scope, ttl). The SDK records the resource on the
	// account's resource list (creating the account if it does not exist); the
	// handler only returns details about the workspace. Workspaces are created
	// lazily on first use, so provisioning does not start the VM.
	arp.Provision(svc, WorkspaceType, func(ctx *arp.Ctx, a arp.ProvisionArgs) (arp.ProvisionResult, *arp.Error) {
		st := s.be.Status(ctx.Cancel, a.ResourceID)
		return arp.ProvisionResult{OK: true, AccountID: a.AccountID, ResourceID: a.ResourceID,
			Details: map[string]any{"state": st.State, "workspace_id": a.ResourceID, "role": a.Role, "backend": st.Backend, "isolation": st.Isolation}}, nil
	})
	// Deprovision removes the resource from the account (the SDK does that
	// before calling the handler); the workspace disk/VM is kept — deleting a
	// workspace is an explicit `delete` method, and another account may still
	// hold the same workspace.
	arp.Deprovision(svc, WorkspaceType, func(ctx *arp.Ctx, a arp.ProvisionArgs) *arp.Error {
		return nil
	})
}

func b64(b []byte) string { return base64.StdEncoding.EncodeToString(b) }

func bytesReader(b []byte) io.Reader { return bytes.NewReader(b) }

func splitPath(p string) []string {
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	if len(parts) == 0 {
		return []string{""}
	}
	return parts
}

func readLimited(r io.Reader, n int64) ([]byte, error) {
	return io.ReadAll(io.LimitReader(r, n))
}

func (a WriteFileArgs) decode() ([]byte, error) {
	if a.ContentBase64 != "" {
		return base64.StdEncoding.DecodeString(a.ContentBase64)
	}
	return []byte(a.Content), nil
}

func (s *Service) registerFiles() {
	svc := s.svc
	// Shared file service capabilities (public API, no auth; file code is the credential).
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "upload_file", Effect: "write", TimeoutMS: 600000, RequiredScope: "workspace:read", RequiredRole: "user",
		Description:  "Upload a file from the workspace to the shared file service; returns file_code.",
		Descriptions: arp.L("Upload a file from the workspace to the shared file service; returns file_code.", "将工作区中的文件上传到共享文件服务，返回 file_code。"),
		UI:           &arp.UI{Card: "workspace/file-card", Height: 140}},
		func(ctx *arp.Ctx, a UploadFileArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			if s.files == nil {
				return nil, ctx.NewLocalizedError(arp.ErrUnavailable, "workspace.file_service_off", nil)
			}
			// Stream the file from the workspace to the file service in chunks:
			// the guest serial channel cannot carry one multi-MB JSON frame.
			// First read a 1-byte probe to learn the total size, then stream
			// chunks through an io.Pipe into the multipart upload.
			_, total, err := s.be.ReadFile(ctx.Cancel, ctx.Resource, a.Path, 0, 1)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrNotFound, "workspace.file_not_found", map[string]any{"path": a.Path}, err.Error())
			}
			pr, pw := io.Pipe()
			go func() {
				const chunk = 32 << 10
				var off int64
				for off < total {
					n := int64(chunk)
					if off+n > total {
						n = total - off
					}
					data, _, rerr := s.be.ReadFile(ctx.Cancel, ctx.Resource, a.Path, off, n)
					if rerr != nil {
						_ = pw.CloseWithError(rerr)
						return
					}
					if len(data) == 0 {
						break
					}
					if _, werr := pw.Write(data); werr != nil {
						_ = pw.CloseWithError(werr)
						return
					}
					off += int64(len(data))
				}
				// Empty file: still upload so a file_code is returned.
				_ = pw.Close()
			}()
			name := a.Name
			if name == "" {
				parts := splitPath(a.Path)
				name = parts[len(parts)-1]
			}
			meta, err := s.files.Upload(ctx.Cancel, name, "", pr)
			_ = pr.Close()
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrUnavailable, "workspace.upload_failed", nil, err.Error())
			}
			return map[string]any{"file_code": meta.Code, "file": "file:" + meta.Code, "size": meta.Size, "sha256": meta.SHA256, "name": name}, nil
		})
	arp.TypedMethod(svc, WorkspaceType, arp.Method{MethodID: "download_file", Effect: "write", TimeoutMS: 600000, RequiredScope: "workspace:write", RequiredRole: "user",
		Description:  "Download a file by file_code from the shared file service into the workspace.",
		Descriptions: arp.L("Download a file by file_code from the shared file service into the workspace.", "按 file_code 从共享文件服务下载文件到工作区。"),
		UI:           &arp.UI{Card: "workspace/file-card", Height: 140}},
		func(ctx *arp.Ctx, a DownloadFileArgs) (any, *arp.Error) {
			if ctx.Resource == "" {
				return nil, ctx.NewLocalizedError(arp.ErrInvalidArgs, "workspace.id_required", nil)
			}
			if s.files == nil {
				return nil, ctx.NewLocalizedError(arp.ErrUnavailable, "workspace.file_service_off", nil)
			}
			rc, _, err := s.files.Download(ctx.Cancel, a.FileCode)
			if err != nil {
				return nil, ctx.NewLocalizedError(arp.ErrNotFound, "workspace.download_failed", map[string]any{"file_code": a.FileCode}, err.Error())
			}
			defer rc.Close()
			// Write the downloaded stream into the workspace in chunks so every
			// guestd write_request frame stays small (serial channel limit).
			const chunk = 32 << 10
			var written int64
			buf := make([]byte, chunk)
			for {
				nr, rerr := rc.Read(buf)
				if nr > 0 {
					w, werr := s.be.WriteFile(ctx.Cancel, ctx.Resource, a.Path, buf[:nr], written > 0)
					if werr != nil {
						return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.write_failed", nil, werr.Error())
					}
					written += int64(w)
				}
				if rerr == io.EOF {
					break
				}
				if rerr != nil {
					return nil, ctx.NewLocalizedError(arp.ErrUnavailable, "workspace.download_failed", nil, rerr.Error())
				}
			}
			if written == 0 {
				// Ensure an empty file exists even for 0-byte downloads.
				if _, werr := s.be.WriteFile(ctx.Cancel, ctx.Resource, a.Path, nil, false); werr != nil {
					return nil, ctx.NewLocalizedError(arp.ErrInternal, "workspace.write_failed", nil, werr.Error())
				}
			}
			n := written
			return map[string]any{"written": n, "path": a.Path}, nil
		})
}

// --- typed method arguments (schema generated from struct tags) ---

type ExecArgs struct {
	Cmd      string `json:"cmd" validate:"required,minlen=1,maxlen=4000,desc=shell command to run in /workspace,desc_zh=要在 /workspace 中执行的 shell 命令"`
	TimeoutS int    `json:"timeout_s" validate:"optional,min=1,max=3000,desc=command timeout in seconds (default 60),desc_zh=命令超时秒数（默认 60）"`
}

type EmptyArgs struct{}

type ReadFileArgs struct {
	Path   string `json:"path" validate:"required,minlen=1,maxlen=1024,desc=file path relative to /workspace,desc_zh=相对于 /workspace 的文件路径"`
	Offset int64  `json:"offset" validate:"optional,min=0,desc=byte offset,desc_zh=字节偏移"`
	Limit  int64  `json:"limit" validate:"optional,min=0,desc=max bytes to return,desc_zh=最多返回的字节数"`
}

type WriteFileArgs struct {
	Path          string `json:"path" validate:"required,minlen=1,maxlen=1024,desc=file path relative to /workspace,desc_zh=相对于 /workspace 的文件路径"`
	Content       string `json:"content" validate:"optional,desc=text content,desc_zh=文本内容"`
	ContentBase64 string `json:"content_base64" validate:"optional,desc=base64 content,desc_zh=base64 内容"`
	Append        bool   `json:"append" validate:"optional,desc=append instead of truncate,desc_zh=追加写入而非覆盖"`
}

type PathArgs struct {
	Path string `json:"path" validate:"optional,maxlen=1024,desc=directory path (default workspace root),desc_zh=目录路径（默认工作区根目录）"`
}

type UploadFileArgs struct {
	Path string `json:"path" validate:"required,minlen=1,maxlen=1024,desc=file path inside the workspace to upload,desc_zh=要上传的工作区内文件路径"`
	Name string `json:"name" validate:"optional,maxlen=200,desc=display file name,desc_zh=显示文件名"`
}

type DownloadFileArgs struct {
	FileCode string `json:"file_code" validate:"required,minlen=8,maxlen=128,desc=file code from the file service,desc_zh=文件服务返回的 file_code"`
	Path     string `json:"path" validate:"required,minlen=1,maxlen=1024,desc=destination path inside the workspace,desc_zh=工作区内的目标路径"`
}
