package command_test

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/cmd/bbolt/command"
	"go.etcd.io/bbolt/internal/btesting"
)

func TestPageCommand_Run(t *testing.T) {
	t.Log("Creating a new database")
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
	db.Close()

	defer requireDBNoChange(t, dbData(t, db.Path()), db.Path())

	exp := "Page ID:    0\n" +
		"Page Type:  meta\n" +
		"Total Size: 4096 bytes\n" +
		"Overflow pages: 0\n" +
		"Version:    2\n" +
		"Page Size:  4096 bytes\n" +
		"Flags:      00000000\n" +
		"Root:       <pgid=3>\n" +
		"Freelist:   <pgid=2>\n" +
		"HWM:        <pgid=4>\n" +
		"Txn ID:     0\n" +
		"Checksum:   07516e114689fdee\n\n"

	t.Log("Running page command")
	rootCmd := command.NewRootCommand()
	outBuf := &bytes.Buffer{}
	rootCmd.SetOut(outBuf)
	rootCmd.SetArgs([]string{"page", db.Path(), "0"})

	err := rootCmd.Execute()
	require.NoError(t, err)
	require.Equal(t, exp, outBuf.String(), "unexpected stdout")
}

func TestPageCommand_ExclusiveArgs(t *testing.T) {
	testCases := []struct {
		name    string
		pageIds string
		allFlag string
		expErr  error
	}{
		{
			name:    "flag only",
			pageIds: "",
			allFlag: "--all",
			expErr:  nil,
		},
		{
			name:    "pageIds only",
			pageIds: "0",
			allFlag: "",
			expErr:  nil,
		},
		{
			name:    "pageIds and flag",
			pageIds: "0",
			allFlag: "--all",
			expErr:  command.ErrInvalidPageArgs,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Log("Creating a new database")
			db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})
			db.Close()

			defer requireDBNoChange(t, dbData(t, db.Path()), db.Path())

			t.Log("Running page command")
			rootCmd := command.NewRootCommand()
			outBuf := &bytes.Buffer{}
			rootCmd.SetOut(outBuf)
			rootCmd.SetArgs([]string{"page", db.Path(), tc.pageIds, tc.allFlag})

			err := rootCmd.Execute()
			require.Equal(t, tc.expErr, err)
		})
	}
}

func TestPageCommand_NoArgs(t *testing.T) {
	expErr := errors.New("requires at least 1 arg(s), only received 0")
	rootCmd := command.NewRootCommand()
	rootCmd.SetArgs([]string{"page"})
	err := rootCmd.Execute()
	require.ErrorContains(t, err, expErr.Error())
}

// TestPageCommand_AllPagesWithActiveMetaPage1 ensures that `page --all`
// prints every page below the high water mark of the active meta page,
// even when it is meta page 1 and meta page 0 has a lower high water mark.
func TestPageCommand_AllPagesWithActiveMetaPage1(t *testing.T) {
	db := btesting.MustCreateDBWithOption(t, &bolt.Options{PageSize: 4096})

	// txid 2 is written to meta page 0.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("data"))
		return err
	}))
	// txid 3 is written to meta page 1, and grows the db.
	require.NoError(t, db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("data")).Put([]byte("key"), make([]byte, 64*1024))
	}))

	var pageIDs []int
	require.NoError(t, db.View(func(tx *bolt.Tx) error {
		for id := 0; ; {
			p, err := tx.Page(id)
			require.NoError(t, err)
			if p == nil {
				return nil
			}
			pageIDs = append(pageIDs, id)
			id++
			if p.Type != "free" {
				id += p.OverflowCount
			}
		}
	}))
	db.Close()

	defer requireDBNoChange(t, dbData(t, db.Path()), db.Path())

	rootCmd := command.NewRootCommand()
	outBuf := &bytes.Buffer{}
	rootCmd.SetOut(outBuf)
	rootCmd.SetArgs([]string{"page", db.Path(), "--all"})
	require.NoError(t, rootCmd.Execute())

	out := outBuf.String()
	require.NotContains(t, out, "failed")
	for _, id := range pageIDs {
		require.Contains(t, out, fmt.Sprintf("Page ID:    %d\n", id))
	}
	require.Equal(t, len(pageIDs), strings.Count(out, "Page ID:"))
}
