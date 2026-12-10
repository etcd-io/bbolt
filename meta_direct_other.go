//go:build !linux

package bbolt

func readMetaPagesDirectOS(string, int) ([]byte, bool, error) {
	return nil, false, nil
}
