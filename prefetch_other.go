//go:build !linux

package bbolt

import "os"

func prefetchFileSupported(_ *os.File) bool {
	return true
}
