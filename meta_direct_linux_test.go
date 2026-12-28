package bbolt

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestReadMetaPagesDirect(t *testing.T) {
	for _, pageSize := range []int{1024, 4096, 16384, 65536} {
		t.Run(strconv.Itoa(pageSize), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "db")
			db, err := Open(path, 0600, &Options{PageSize: pageSize})
			require.NoError(t, err)
			defer db.Close()

			flags, err := unix.FcntlInt(db.file.Fd(), unix.F_GETFL, 0)
			require.NoError(t, err)
			require.Zero(t, flags&unix.O_DIRECT)

			buf, err := readMetaPagesDirect(db.file, pageSize)
			require.NoError(t, err)
			if buf == nil {
				t.Skip("O_DIRECT isn't supported")
			}

			expected, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, expected[:2*pageSize], buf)
		})
	}
}
