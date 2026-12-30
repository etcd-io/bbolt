package bbolt

import (
	"os"

	"golang.org/x/sys/unix"
)

// prefetchFileSupported reports whether prefetching can read file data from disk.
func prefetchFileSupported(file *os.File) bool {
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(file.Fd()), &stat); err != nil {
		return true
	}
	switch uint32(stat.Type) {
	case unix.TMPFS_MAGIC, unix.RAMFS_MAGIC:
		return false
	default:
		return true
	}
}
