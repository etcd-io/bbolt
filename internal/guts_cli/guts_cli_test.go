package guts_cli_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/internal/btesting"
	"go.etcd.io/bbolt/internal/common"
	"go.etcd.io/bbolt/internal/guts_cli"
)

// TestReadPageAndHWMSize_ActiveMetaPage1 ensures that the high water mark is
// read from the active meta page, which is meta page 1 after a transaction
// with an odd ID, instead of always from meta page 0.
func TestReadPageAndHWMSize_ActiveMetaPage1(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})

	// txid 2 is written to meta page 0.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("data"))
		return err
	}))

	// txid 3 is written to meta page 1, and grows the db with an
	// overflowed leaf page.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("data")).Put([]byte("key"), make([]byte, 64*1024))
	}))

	var overflowPgid int
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		for id := 2; ; id++ {
			p, err := tx.Page(id)
			require.NoError(t, err)
			require.NotNil(t, p, "no overflowed page found")
			if p.Type == "leaf" && p.OverflowCount > 0 {
				overflowPgid = id
				return nil
			}
		}
	}))
	path := db.Path()
	require.NoError(t, db.Close())

	activeMeta, activeMetaPgid, err := guts_cli.GetActiveMetaPage(path)
	require.NoError(t, err)
	require.Equal(t, common.Pgid(1), activeMetaPgid)

	_, buf0, err := guts_cli.ReadPage(path, 0)
	require.NoError(t, err)
	require.Less(t, common.LoadPageMeta(buf0).Pgid(), activeMeta.Pgid(), "meta page 0 is expected to be stale")

	pageSize, hwm, err := guts_cli.ReadPageAndHWMSize(path)
	require.NoError(t, err)
	require.Equal(t, uint64(4096), pageSize)
	require.Equal(t, activeMeta.Pgid(), hwm)

	p, _, err := guts_cli.ReadPage(path, uint64(overflowPgid))
	require.NoError(t, err)
	require.True(t, p.IsLeafPage())
	require.NotZero(t, p.Overflow())
}
