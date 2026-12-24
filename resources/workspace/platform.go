package workspace

import "github.com/easydev-org/easy-agent-workspace-res/internal/workspace"

// Supported reports whether this host can run the OpenVMM backend (false on
// Intel Mac: OpenVMM only supports macOS on Apple Silicon).
func Supported() error { return workspace.Supported() }
