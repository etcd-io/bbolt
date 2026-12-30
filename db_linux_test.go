package bbolt_test

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	bolt "go.etcd.io/bbolt"
)

// initFsizeEnv names the database file that the child process of
// TestOpen_InitWriteError_NoPartialFile creates under a lowered RLIMIT_FSIZE.
const initFsizeEnv = "BBOLT_TEST_INIT_FSIZE_LIMIT_PATH"

// initFsizeMarker is printed by the child process once the initialization of
// the new database file has failed with EFBIG as expected.
const initFsizeMarker = "init failed with EFBIG"

// Ensure that a failed initialization of a new database file doesn't leave a
// partially written file behind, which would make every later Open fail with
// "file size too small".
func TestOpen_InitWriteError_NoPartialFile(t *testing.T) {
	if path := os.Getenv(initFsizeEnv); path != "" {
		openWithFsizeLimit(t, path)
		return
	}

	path := filepath.Join(t.TempDir(), "db")

	// RLIMIT_FSIZE applies to the whole process, so the Open that is expected
	// to fail runs in a child process.
	cmd := exec.Command(os.Args[0], "-test.run=^TestOpen_InitWriteError_NoPartialFile$", "-test.v")
	cmd.Env = append(os.Environ(), initFsizeEnv+"="+path)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "child process failed:\n%s", out)
	require.Contains(t, string(out), initFsizeMarker, "child process didn't run the test:\n%s", out)

	if info, err := os.Stat(path); err == nil {
		assert.Zero(t, info.Size(), "partially written file left behind")
	} else {
		require.ErrorIs(t, err, os.ErrNotExist)
	}

	// Without the file size limit, the same path must open as a new database.
	db, err := bolt.Open(path, 0600, nil)
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("widgets"))
		if err != nil {
			return err
		}
		return b.Put([]byte("foo"), []byte("bar"))
	})
	require.NoError(t, err)
}

// openWithFsizeLimit lowers the soft RLIMIT_FSIZE to one page, so that writing
// the meta, freelist and leaf pages of a new database file fails partway, and
// then opens path as a new database.
func openWithFsizeLimit(t *testing.T, path string) {
	var rlim unix.Rlimit
	require.NoError(t, unix.Getrlimit(unix.RLIMIT_FSIZE, &rlim))
	limited := rlim
	limited.Cur = uint64(os.Getpagesize())
	require.NoError(t, unix.Setrlimit(unix.RLIMIT_FSIZE, &limited))

	// The Go runtime ignores SIGXFSZ, so the write returns EFBIG instead of
	// the process being killed.
	db, err := bolt.Open(path, 0600, nil)

	// Restore the limit before anything else writes to a file.
	require.NoError(t, unix.Setrlimit(unix.RLIMIT_FSIZE, &rlim))

	if err == nil {
		_ = db.Close()
		t.Fatal("expected Open to fail under RLIMIT_FSIZE")
	}
	if !errors.Is(err, unix.EFBIG) {
		t.Fatalf("expected EFBIG, got: %v", err)
	}
	fmt.Println(initFsizeMarker)
}
