//go:build !windows

package workspace

import "os"

// On Unix, truncate beyond EOF already creates a hole (S_ISREG sparse file);
// no extra ioctl is needed.
func markSparse(f *os.File) error { return nil }
