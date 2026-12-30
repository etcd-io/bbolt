//go:build !linux

package bbolt

import "os"

func readMetaPagesDirect(*os.File, int) ([]byte, error) {
	return nil, nil
}
