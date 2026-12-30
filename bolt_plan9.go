package bbolt

import (
	"errors"
	"io"
	"os"
	"strings"
	"time"
	"unsafe"

	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
)

// Plan 9 has no mmap for files and no advisory locks.
//
// Instead of a mmap, db.dataref is a copy of the data file in memory, and each
// write to the file also goes to the copy.
//
// Instead of a lock, the data file has the exclusive use bit, see stat(5): only
// one process can have it open at a time. This is also so for read-only mode.
// A file server may drop the lock after some minutes without I/O. When another
// process then opens the file, reads and writes of the first one return an
// error, so they do not corrupt the file.

// lockedErrors are in the errors of the file servers for an exclusive use file
// that is already open. The first is also the one of cwfs(4) and gefs(4).
var lockedErrors = []string{
	"file is locked",                  // ramfs(4)
	"file locked",                     // hjfs(4)
	"exclusive lock",                  // fossil(4)
	"exclusive use file already open", // lib9p
}

// openDataFile opens the data file for exclusive use. It waits until no other
// process has it open, or returns ErrTimeout.
func openDataFile(db *DB, path string, flag int, mode os.FileMode, timeout time.Duration) (*os.File, error) {
	// The file may come from another system or from a copy.
	if fi, err := os.Stat(path); err == nil && fi.Mode()&os.ModeExclusive == 0 {
		err := os.Chmod(path, fi.Mode()|os.ModeExclusive)
		// Read-only mode must also work for a file of another user. There is
		// no writer, because that one would have set the bit.
		if err != nil && !db.readOnly {
			return nil, err
		}
	}

	start := time.Now()
	for {
		f, err := db.openFile(path, flag, mode|os.ModeExclusive)
		if err == nil || !isLocked(err) {
			return f, err
		}

		// If we timed out then return an error.
		if timeout != 0 && time.Since(start) > timeout-flockRetryTimeout {
			return nil, berrors.ErrTimeout
		}

		// Wait for a bit and try again.
		time.Sleep(flockRetryTimeout)
	}
}

func isLocked(err error) bool {
	for _, s := range lockedErrors {
		if strings.Contains(err.Error(), s) {
			return true
		}
	}
	return false
}

// flock does nothing: openDataFile has the lock.
func flock(_ *DB, _ bool, _ time.Duration) error {
	return nil
}

// funlock does nothing: the lock ends when the file is closed.
func funlock(_ *DB) error {
	return nil
}

// dataFileWriter returns the function that writes to the data file and to the
// copy in memory.
func dataFileWriter(db *DB) func(b []byte, off int64) (int, error) {
	return func(b []byte, off int64) (int, error) {
		n, err := db.file.WriteAt(b, off)
		if off < int64(len(db.dataref)) {
			copy(db.dataref[off:], b[:n])
		}
		return n, err
	}
}

// fdatasync flushes written data to a file descriptor.
func fdatasync(db *DB) error {
	return db.file.Sync()
}

// mmap reads a DB's data file into memory.
func mmap(db *DB, sz int) error {
	b := make([]byte, sz)
	if _, err := io.ReadFull(io.NewSectionReader(db.file, 0, int64(sz)), b); err != nil &&
		!errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}

	db.dataref = b
	db.data = (*[common.MaxMapSize]byte)(unsafe.Pointer(&b[0]))
	db.datasz = sz
	return nil
}

// munmap drops the copy in memory.
func munmap(db *DB) error {
	db.dataref = nil
	db.data = nil
	db.datasz = 0
	return nil
}

// prefetchSupported is whether madviseWillNeed has an effect.
const prefetchSupported = false

// madviseWillNeed is a no-op on Plan 9.
func madviseWillNeed(_ []byte) {
}

// mlock locks memory of db file
func mlock(_ *DB, _ int) error {
	return errors.New("mlock is not supported on Plan 9")
}

// munlock unlocks memory of db file
func munlock(_ *DB, _ int) error {
	return nil
}
