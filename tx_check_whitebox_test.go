package bbolt

import (
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt/internal/common"
)

// TestTx_recursivelyCheckBucket ensures that checking all buckets reaches
// every page they consist of, and that the freelist is reconstructed from the
// pages that aren't reached.
func TestTx_recursivelyCheckBucket(t *testing.T) {
	// A page size below the one of the OS results in pages that don't
	// start at an OS page boundary, which prefetching has to deal with.
	for _, pageSize := range []int{0, 1024} {
		t.Run(fmt.Sprintf("pageSize=%d", pageSize), func(t *testing.T) {
			testRecursivelyCheckBucket(t, pageSize)
		})
	}
}

func testRecursivelyCheckBucket(t *testing.T, pageSize int) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := Open(path, 0600, &Options{PageSize: pageSize})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, db.Close())
	}()

	// t.Failed() returns false during panicking, so the db file needs to
	// be saved forcibly on panicking.
	panicked := true
	defer func() {
		if t.Failed() || panicked {
			saveDBFile(t, path)
		}
	}()

	seed := time.Now().UnixNano()
	t.Logf("seed: %d", seed)
	rng := rand.New(rand.NewSource(seed))
	randBytes := func(n int) []byte {
		b := make([]byte, n)
		_, _ = rng.Read(b)
		return b
	}

	// Create buckets that span multiple levels of branch pages, with
	// values that need overflow pages and with buckets nested three
	// levels deep, both inline ones and ones with pages of their own.
	for round := 0; round < 10; round++ {
		err = db.Update(func(tx *Tx) error {
			for i := 0; i < 6; i++ {
				top, err := tx.CreateBucketIfNotExists([]byte(fmt.Sprintf("top-%d", i)))
				if err != nil {
					return err
				}
				for j := 0; j < 300; j++ {
					if err := top.Put(randBytes(16), randBytes(100)); err != nil {
						return err
					}
				}

				nested, err := top.CreateBucketIfNotExists([]byte(fmt.Sprintf("nested-%d", round%4)))
				if err != nil {
					return err
				}
				if err := nested.Put(randBytes(8), randBytes(5*4096)); err != nil {
					return err
				}

				// The first bucket on the third level stays small
				// enough to be inline, the second one doesn't.
				inline, err := nested.CreateBucketIfNotExists([]byte("deep-inline"))
				if err != nil {
					return err
				}
				if err := inline.Put([]byte("key"), []byte("value")); err != nil {
					return err
				}

				deep, err := nested.CreateBucketIfNotExists([]byte("deep"))
				if err != nil {
					return err
				}
				for j := 0; j < 30; j++ {
					if err := deep.Put(randBytes(8), randBytes(64)); err != nil {
						return err
					}
				}
			}
			return nil
		})
		require.NoError(t, err)
	}

	// Free a good number of pages.
	err = db.Update(func(tx *Tx) error {
		for i := 0; i < 6; i += 2 {
			if err := tx.DeleteBucket([]byte(fmt.Sprintf("top-%d", i))); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	runCheckBucket := func() []common.Pgid {
		tx, err := db.Begin(false)
		require.NoError(t, err)
		defer func() {
			require.NoError(t, tx.Rollback())
		}()

		reachable := make(map[common.Pgid]*common.Page)
		ch := make(chan error)
		go func() {
			defer close(ch)
			tx.recursivelyCheckBucket(tx.root, reachable, make(map[common.Pgid]bool), HexKVStringer(), ch)
		}()
		for err := range ch {
			require.NoError(t, err)
		}

		return slices.Sorted(maps.Keys(reachable))
	}

	// Scan the whole file page by page to find the pages that must be
	// reachable: every page that isn't free is a meta page, a freelist
	// page or it belongs to a bucket, along with its overflow pages.
	var expected, expectedFree []common.Pgid
	require.NoError(t, db.View(func(tx *Tx) error {
		for id := common.Pgid(0); id < tx.meta.Pgid(); {
			if db.freelist.Freed(id) {
				expectedFree = append(expectedFree, id)
				id++
				continue
			}

			p := tx.page(id)
			require.Equal(t, id, p.Id())
			for i := common.Pgid(0); i <= common.Pgid(p.Overflow()); i++ {
				switch {
				case p.IsBranchPage() || p.IsLeafPage():
					expected = append(expected, id+i)
				case p.IsFreelistPage():
					expectedFree = append(expectedFree, id+i)
				default:
					require.True(t, p.IsMetaPage(), "page %d: unexpected type: %s", id, p.Typ())
				}
			}
			id += common.Pgid(p.Overflow()) + 1
		}
		return nil
	}))
	require.NotEmpty(t, expected)

	actualReachablePages := runCheckBucket()
	require.Equal(t, expected, actualReachablePages)

	// The freelist reconstructed when opening a database without a synced
	// freelist consists of all pages that no bucket reaches. Here that
	// includes the pages of the synced freelist, which a database that
	// needs to reconstruct it doesn't have.
	require.NotEmpty(t, expectedFree)
	require.Equal(t, expectedFree, db.freepages())
	panicked = false
}

// saveDBFile copies the db file to a directory that outlives the test, so
// that a failure can be looked into.
func saveDBFile(t *testing.T, path string) {
	// The name of a subtest contains a path separator.
	name := strings.ReplaceAll(t.Name(), "/", "_")
	dir, err := os.MkdirTemp(os.Getenv("RESULTS_DIR"), "bbolt-"+name+"-*")
	require.NoError(t, err)

	backupPath := filepath.Join(dir, "db.bak")
	require.NoError(t, common.CopyFile(path, backupPath))
	t.Logf("DB file saved to %s", backupPath)
}
