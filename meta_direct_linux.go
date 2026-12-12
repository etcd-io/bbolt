//go:build linux

package bbolt

import (
	"errors"
	"syscall"
	"unsafe"
)

// readMetaPagesDirectOS reads the two meta pages (2*pageSize bytes from offset
// 0) bypassing the kernel page cache via O_DIRECT so Open can detect unpersisted
// clean meta pages left behind by a failed fdatasync.
//
// If the underlying filesystem does not support O_DIRECT (for example tmpfs or
// FUSE), it returns (nil, false, nil) so Open falls back cleanly.
func readMetaPagesDirectOS(path string, pageSize int) ([]byte, bool, error) {
	metaBytes := 2 * pageSize
	align := pageSize
	if align < 4096 {
		align = 4096
	}
	readLen := ((metaBytes + align - 1) / align) * align

	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_DIRECT|syscall.O_CLOEXEC, 0)
	if err != nil {
		if isDirectIOUnsupported(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	defer func() {
		_ = syscall.Close(fd)
	}()

	raw := make([]byte, readLen+align)
	offset := int(uintptr(unsafe.Pointer(&raw[0])) % uintptr(align))
	if offset != 0 {
		offset = align - offset
	}
	buf := raw[offset : offset+readLen]

	total := 0
	for total < metaBytes {
		n, err := syscall.Pread(fd, buf[total:], int64(total))
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if isDirectIOUnsupported(err) {
				return nil, false, nil
			}
			return nil, false, err
		}
		if n == 0 {
			break
		}
		total += n
	}
	if total < metaBytes {
		return nil, false, nil
	}
	return buf[:metaBytes], true, nil
}

func isDirectIOUnsupported(err error) bool {
	return errors.Is(err, syscall.EINVAL) ||
		errors.Is(err, syscall.EOPNOTSUPP) ||
		errors.Is(err, syscall.ENOSYS)
}
