package bbolt

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestOpenPrefetchMatchesFilesystem(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "db"), 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	var stat unix.Statfs_t
	require.NoError(t, unix.Fstatfs(int(db.file.Fd()), &stat))
	memoryBacked := uint32(stat.Type) == unix.TMPFS_MAGIC || uint32(stat.Type) == unix.RAMFS_MAGIC
	require.Equal(t, !memoryBacked, prefetchFileSupported(db.file))
	require.Equal(t, !memoryBacked, db.prefetchEnabled)
}

func TestOpenPrefetchDisabledOnTmpfs(t *testing.T) {
	dir, err := os.MkdirTemp("/dev/shm", "bbolt-prefetch-*")
	if err != nil {
		t.Skipf("/dev/shm is not usable: %v", err)
	}
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })

	var stat unix.Statfs_t
	require.NoError(t, unix.Statfs(dir, &stat))
	if uint32(stat.Type) != unix.TMPFS_MAGIC {
		t.Skipf("/dev/shm is not tmpfs (type 0x%x)", uint32(stat.Type))
	}

	db, err := Open(filepath.Join(dir, "db"), 0600, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.False(t, prefetchFileSupported(db.file))
	require.False(t, db.prefetchEnabled)
}

func TestPrefetchFileSupportedFailsOpen(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "bbolt-prefetch-*")
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.True(t, prefetchFileSupported(file))
}
