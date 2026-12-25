//go:build windows

package workspace

import (
	"os"
	"syscall"
	"unsafe"
)

// FSCTL_SET_SPARSE tells NTFS that the file may contain holes, so extending
// EOF / writing metadata blocks does not allocate zero-filled clusters for the
// rest of the 16 GiB image.
const fsctlSetSparse = 0x000900C4

func markSparse(f *os.File) error {
	var in uint32 // FILE_SET_SPARSE_BUFFER.SetSparse = TRUE
	var ret uint32
	return syscall.DeviceIoControl(syscall.Handle(f.Fd()), fsctlSetSparse,
		(*byte)(unsafe.Pointer(&in)), 0, nil, 0, &ret, nil)
}
