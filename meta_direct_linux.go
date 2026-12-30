package bbolt

import (
	"errors"
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// readMetaPagesDirect reads both meta pages using O_DIRECT. It returns nil if
// the file system doesn't support that.
//
// O_DIRECT is set on the already open file, because closing another file
// descriptor of the same file would release the fcntl lock used on Android.
func readMetaPagesDirect(f *os.File, pageSize int) (_ []byte, err error) {
	flags, err := unix.FcntlInt(f.Fd(), unix.F_GETFL, 0)
	if err != nil {
		return nil, fmt.Errorf("getting file flags failed: %w", err)
	}
	if _, err = unix.FcntlInt(f.Fd(), unix.F_SETFL, flags|unix.O_DIRECT); err != nil {
		return nil, nil
	}
	defer func() {
		if _, ferr := unix.FcntlInt(f.Fd(), unix.F_SETFL, flags); ferr != nil && err == nil {
			err = fmt.Errorf("resetting file flags failed: %w", ferr)
		}
	}()

	// The buffer's address and size have to be aligned to the block size.
	const align = 4096
	size := max(2*pageSize, align)
	buf := make([]byte, size+align)
	if rem := int(uintptr(unsafe.Pointer(&buf[0])) % align); rem != 0 {
		buf = buf[align-rem:]
	}

	// The file may be smaller than the buffer if the page size is small.
	n, err := f.ReadAt(buf[:size], 0)
	if n >= 2*pageSize {
		return buf[:2*pageSize], nil
	}
	if errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EOPNOTSUPP) {
		return nil, nil
	}
	return nil, err
}
