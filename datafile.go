//go:build !plan9

package bbolt

import (
	"os"
	"time"
)

// openDataFile opens the data file. The lock is taken later, by flock.
func openDataFile(db *DB, path string, flag int, mode os.FileMode, _ time.Duration) (*os.File, error) {
	return db.openFile(path, flag, mode)
}

// dataFileWriter returns the function that writes to the data file. The mmap
// shows what is written.
func dataFileWriter(db *DB) func(b []byte, off int64) (int, error) {
	return db.file.WriteAt
}
