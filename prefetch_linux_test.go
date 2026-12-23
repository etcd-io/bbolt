package bbolt

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestPrefetchFileSupported(t *testing.T) {
	for _, tc := range []struct {
		name         string
		root         string
		memoryBacked bool
	}{
		{name: "disk", root: t.TempDir()},
		{name: "tmpfs", root: "/dev/shm", memoryBacked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, err := os.MkdirTemp(tc.root, "bbolt-prefetch-*")
			if os.IsNotExist(err) || os.IsPermission(err) {
				t.Skipf("filesystem unavailable: %v", err)
			}
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
			db, err := Open(filepath.Join(dir, "db"), 0600, nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			var stat unix.Statfs_t
			require.NoError(t, unix.Fstatfs(int(db.file.Fd()), &stat))
			memoryBacked := uint32(stat.Type) == unix.TMPFS_MAGIC || uint32(stat.Type) == unix.RAMFS_MAGIC
			if memoryBacked != tc.memoryBacked {
				t.Skip("fixture filesystem does not match the requested storage type")
			}
			require.Equal(t, !tc.memoryBacked, prefetchFileSupported(db.file))
			require.Equal(t, !tc.memoryBacked, db.prefetchEnabled)
		})
	}
}

func TestPrefetchFileSupportedClosedFile(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "bbolt-prefetch-*")
	require.NoError(t, err)
	require.NoError(t, file.Close())
	require.True(t, prefetchFileSupported(file))
}
