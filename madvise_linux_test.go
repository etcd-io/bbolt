package bbolt_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/internal/btesting"
)

// TestDB_NoMadviseRandom checks whether the kernel recorded MADV_RANDOM for
// the data mapping: the "rr" (VM_RAND_READ) VmFlag in /proc/self/smaps is
// set by default and not set with NoMadviseRandom.
func TestDB_NoMadviseRandom(t *testing.T) {
	for _, noMadviseRandom := range []bool{false, true} {
		t.Run(fmt.Sprintf("NoMadviseRandom=%t", noMadviseRandom), func(t *testing.T) {
			db := btesting.MustCreateDBWithOption(t, &bolt.Options{NoMadviseRandom: noMadviseRandom})
			require.Equal(t, !noMadviseRandom, hasRandReadFlag(t, db.Path()))
		})
	}
}

// hasRandReadFlag reports whether this process's mapping of the file at path
// has the "rr" VmFlag in /proc/self/smaps.
func hasRandReadFlag(t *testing.T, path string) bool {
	t.Helper()

	path, err := filepath.EvalSymlinks(path)
	require.NoError(t, err)
	smaps, err := os.ReadFile("/proc/self/smaps")
	require.NoError(t, err)

	inMapping := false
	for _, line := range strings.Split(string(smaps), "\n") {
		fields := strings.Fields(line)
		switch {
		case len(fields) == 6 && strings.Contains(fields[0], "-"):
			// Header of a file mapping: "start-end perms offset dev inode path".
			inMapping = fields[5] == path
		case inMapping && len(fields) > 0 && fields[0] == "VmFlags:":
			return slices.Contains(fields[1:], "rr")
		}
	}
	t.Fatalf("no mapping of %s in /proc/self/smaps", path)
	return false
}
