//go:build !windows

package bbolt

import "golang.org/x/sys/unix"

// prefetchLinear advises the kernel that the given part of the mmap will be
// read soon. It is only a hint, so a failure is ignored.
func prefetchLinear(b []byte) { _ = unix.Madvise(b, unix.MADV_WILLNEED) }
