//go:build !windows && !plan9

package bbolt

import "golang.org/x/sys/unix"

// prefetchSupported is whether madviseWillNeed has an effect.
const prefetchSupported = true

// madviseWillNeed advises the kernel that the given part of the mmap is
// going to be accessed soon. It is only a hint, so a failure is ignored.
func madviseWillNeed(b []byte) {
	_ = unix.Madvise(b, unix.MADV_WILLNEED)
}
