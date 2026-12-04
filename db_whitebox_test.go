package bbolt

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt/errors"
)

func TestOpenWithPreLoadFreelist(t *testing.T) {
	testCases := []struct {
		name                    string
		readonly                bool
		preLoadFreePage         bool
		expectedFreePagesLoaded bool
	}{
		{
			name:                    "write mode always load free pages",
			readonly:                false,
			preLoadFreePage:         false,
			expectedFreePagesLoaded: true,
		},
		{
			name:                    "readonly mode load free pages when flag set",
			readonly:                true,
			preLoadFreePage:         true,
			expectedFreePagesLoaded: true,
		},
		{
			name:                    "readonly mode doesn't load free pages when flag not set",
			readonly:                true,
			preLoadFreePage:         false,
			expectedFreePagesLoaded: false,
		},
	}

	fileName, err := prepareData(t)
	require.NoError(t, err)

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(fileName, 0666, &Options{
				ReadOnly:        tc.readonly,
				PreLoadFreelist: tc.preLoadFreePage,
			})
			require.NoError(t, err)

			assert.Equal(t, tc.expectedFreePagesLoaded, db.freelist != nil)

			assert.NoError(t, db.Close())
		})
	}
}

func TestMethodPage(t *testing.T) {
	testCases := []struct {
		name            string
		readonly        bool
		preLoadFreePage bool
		expectedError   error
	}{
		{
			name:            "write mode",
			readonly:        false,
			preLoadFreePage: false,
			expectedError:   nil,
		},
		{
			name:            "readonly mode with preloading free pages",
			readonly:        true,
			preLoadFreePage: true,
			expectedError:   nil,
		},
		{
			name:            "readonly mode without preloading free pages",
			readonly:        true,
			preLoadFreePage: false,
			expectedError:   errors.ErrFreePagesNotLoaded,
		},
	}

	fileName, err := prepareData(t)
	require.NoError(t, err)

	for _, tc := range testCases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			db, err := Open(fileName, 0666, &Options{
				ReadOnly:        tc.readonly,
				PreLoadFreelist: tc.preLoadFreePage,
			})
			require.NoError(t, err)
			defer db.Close()

			tx, err := db.Begin(!tc.readonly)
			require.NoError(t, err)

			_, err = tx.Page(0)
			require.Equal(t, tc.expectedError, err)

			if tc.readonly {
				require.NoError(t, tx.Rollback())
			} else {
				require.NoError(t, tx.Commit())
			}

			require.NoError(t, db.Close())
		})
	}
}

// TestOpenRejectsFileTruncatedBelowTheHighWaterMark verifies that Open refuses
// a file whose size is below the high-water mark recorded in its newest valid
// meta page. Such a file still has two valid meta pages, so without the check
// it opens successfully and the first access to a page past EOF faults the
// process instead of returning an error.
//
// See https://github.com/etcd-io/bbolt/issues/1365.
func TestOpenRejectsFileTruncatedBelowTheHighWaterMark(t *testing.T) {
	const (
		pageSize = 16 << 10
		keys     = 300
	)

	dir := t.TempDir()
	path := filepath.Join(dir, "db")

	db, err := Open(path, 0600, &Options{PageSize: pageSize})
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		v := make([]byte, 1024)
		for i := 0; i < keys; i++ {
			if err := b.Put([]byte(fmt.Sprintf("k%05d", i)), v); err != nil {
				return err
			}
		}
		return nil
	}))
	pgid := int(db.meta().Pgid())
	require.NoError(t, db.Close())

	original, err := os.ReadFile(path)
	require.NoError(t, err)
	highWaterMark := pgid * pageSize
	require.Greater(t, len(original), highWaterMark, "database file should extend past its high-water mark")

	// A copy truncated exactly at the high-water mark is missing no referenced
	// page, so it must still open and read back completely.
	t.Run("exact high-water mark opens", func(t *testing.T) {
		exact := filepath.Join(t.TempDir(), "db")
		require.NoError(t, os.WriteFile(exact, original[:highWaterMark], 0600))

		db, err := Open(exact, 0400, &Options{ReadOnly: true})
		require.NoError(t, err)
		defer db.Close()

		var n int
		require.NoError(t, db.View(func(tx *Tx) error {
			b := tx.Bucket([]byte("b"))
			if b == nil {
				return fmt.Errorf("bucket b not found")
			}
			return b.ForEach(func(_, _ []byte) error {
				n++
				return nil
			})
		}))
		require.Equal(t, keys, n)
	})

	testCases := []struct {
		name string
		size int
	}{
		{name: "two pages", size: 2 * pageSize},
		{name: "half the pages", size: pgid / 2 * pageSize},
		{name: "one page short", size: (pgid - 1) * pageSize},
		{name: "partial last page", size: highWaterMark - 1},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.GreaterOrEqual(t, tc.size, 2*pageSize, "truncation must stay at or above the two-page minimum")
			require.Less(t, tc.size, highWaterMark)

			truncated := filepath.Join(t.TempDir(), "db")
			require.NoError(t, os.WriteFile(truncated, original[:tc.size], 0600))

			_, err := Open(truncated, 0600, nil)
			require.ErrorIs(t, err, errors.ErrFileTruncated)
			assert.Contains(t, err.Error(), "database file is truncated")

			_, err = Open(truncated, 0400, &Options{ReadOnly: true})
			require.ErrorIs(t, err, errors.ErrFileTruncated)
		})
	}
}

func prepareData(t *testing.T) (string, error) {
	fileName := filepath.Join(t.TempDir(), "db")
	db, err := Open(fileName, 0666, nil)
	if err != nil {
		return "", err
	}
	if err := db.Close(); err != nil {
		return "", err
	}

	return fileName, nil
}
