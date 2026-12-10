//go:build !linux

package bbolt_test

import "errors"

// pageCacheEvictionSupported is whether evictFromPageCache can be used.
const pageCacheEvictionSupported = false

// evictFromPageCache is only implemented on Linux.
func evictFromPageCache(path string) (int, error) {
	return 0, errors.New("evicting a file from the page cache is not supported")
}
