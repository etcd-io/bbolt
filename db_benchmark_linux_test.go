//go:build linux

package bbolt_test

import (
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// pageCacheEvictionSupported is whether evictFromPageCache can be used.
const pageCacheEvictionSupported = true

// evictFromPageCache evicts the file from the OS page cache, and returns the
// number of its pages that are still in the cache, which is 0 if it worked. It
// only drops clean pages, so the file is synced first, and it must not be
// mapped by a process. It doesn't flush the cache of the storage device.
func evictFromPageCache(path string) (int, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()

	if err := f.Sync(); err != nil {
		return 0, fmt.Errorf("sync: %w", err)
	}
	if err := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		return 0, fmt.Errorf("fadvise: %w", err)
	}
	return residentPages(f)
}

// residentPages returns the number of pages of the file that are in the OS
// page cache.
func residentPages(f *os.File) (int, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() == 0 {
		return 0, nil
	}

	// Mapping the file doesn't read it, and neither does mincore.
	data, err := unix.Mmap(int(f.Fd()), 0, int(info.Size()), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return 0, fmt.Errorf("mmap: %w", err)
	}
	defer func() { _ = unix.Munmap(data) }()

	pageSize := os.Getpagesize()
	vec := make([]byte, (len(data)+pageSize-1)/pageSize)
	// golang.org/x/sys/unix doesn't have a wrapper for mincore.
	_, _, errno := unix.Syscall(unix.SYS_MINCORE,
		uintptr(unsafe.Pointer(&data[0])), uintptr(len(data)), uintptr(unsafe.Pointer(&vec[0])))
	if errno != 0 {
		return 0, fmt.Errorf("mincore: %w", errno)
	}

	resident := 0
	for _, v := range vec {
		if v&1 != 0 {
			resident++
		}
	}
	return resident, nil
}
