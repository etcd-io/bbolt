package bbolt

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/common"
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

func TestPrefetchRange(t *testing.T) {
	const defaultMmapSize = 1 << 20

	// The last page of the largest mmap possible. Rounding its end up to
	// the next OS page doesn't fit into an int.
	const lastPage = math.MaxInt/4096 - 1

	testCases := []struct {
		name        string
		first, last common.Pgid
		pageSize    int
		osPageSize  int
		mmapSize    int

		expectedStart, expectedEnd int
		expectedOK                 bool
	}{
		{
			name:  "single page",
			first: 3, last: 3, pageSize: 4096, osPageSize: 4096,
			expectedStart: 3 * 4096, expectedEnd: 4 * 4096, expectedOK: true,
		},
		{
			name:  "multiple pages",
			first: 3, last: 7, pageSize: 4096, osPageSize: 4096,
			expectedStart: 3 * 4096, expectedEnd: 8 * 4096, expectedOK: true,
		},
		{
			name:  "pages smaller than OS pages",
			first: 5, last: 6, pageSize: 1024, osPageSize: 4096,
			expectedStart: 4096, expectedEnd: 8192, expectedOK: true,
		},
		{
			name:  "pages smaller than OS pages across a boundary",
			first: 7, last: 8, pageSize: 1024, osPageSize: 4096,
			expectedStart: 4096, expectedEnd: 3 * 4096, expectedOK: true,
		},
		{
			name:  "pages larger than OS pages",
			first: 1, last: 1, pageSize: 16384, osPageSize: 4096,
			expectedStart: 16384, expectedEnd: 2 * 16384, expectedOK: true,
		},
		{
			name:  "last page of the mmap",
			first: 255, last: 255, pageSize: 4096, osPageSize: 16384,
			expectedStart: 252 * 4096, expectedEnd: defaultMmapSize, expectedOK: true,
		},
		{
			name:  "last page of the largest mmap",
			first: lastPage, last: lastPage, pageSize: 4096, osPageSize: 16384,
			mmapSize:      math.MaxInt,
			expectedStart: lastPage*4096 - lastPage*4096%16384, expectedEnd: math.MaxInt, expectedOK: true,
		},
		{
			name:  "beyond the mmap",
			first: 255, last: 256, pageSize: 4096, osPageSize: 4096,
		},
		{
			name:  "page id overflowing the offset",
			first: 1, last: common.Pgid(math.MaxUint64), pageSize: 4096, osPageSize: 4096,
		},
		{
			name:  "empty range",
			first: 4, last: 3, pageSize: 4096, osPageSize: 4096,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mmapSize := tc.mmapSize
			if mmapSize == 0 {
				mmapSize = defaultMmapSize
			}

			start, end, ok := prefetchRange(tc.first, tc.last, tc.pageSize, tc.osPageSize, mmapSize)
			require.Equal(t, tc.expectedOK, ok)
			require.Equal(t, tc.expectedStart, start)
			require.Equal(t, tc.expectedEnd, end)
		})
	}
}

func TestForEachOverflowRead(t *testing.T) {
	const pageSize = 4096

	type pageRange struct{ first, last common.Pgid }

	bucket := make([]byte, common.BucketHeaderSize)
	inode := func(flags uint32, key, value []byte) common.Inode {
		var in common.Inode
		in.SetFlags(flags)
		in.SetKey(key)
		in.SetValue(value)
		return in
	}

	testCases := []struct {
		name     string
		flags    uint16
		overflow uint32
		count    uint16
		ksize    uint32
		inodes   common.Inodes
		expected []pageRange
	}{
		{
			name:  "leaf page without overflow",
			flags: common.LeafPageFlag,
			inodes: common.Inodes{
				inode(0, []byte("a"), make([]byte, 100)),
				inode(0, []byte("b"), make([]byte, 100)),
			},
		},
		{
			// The second key starts on the second page and the third
			// one on the third page. The last two pages only hold the
			// value of the third key.
			name:     "leaf page with overflow",
			flags:    common.LeafPageFlag,
			overflow: 4,
			inodes: common.Inodes{
				inode(0, []byte("a"), make([]byte, 6000)),
				inode(0, []byte("b"), make([]byte, 5000)),
				inode(0, []byte("c"), make([]byte, 9000)),
			},
			expected: []pageRange{{11, 11}, {12, 12}},
		},
		{
			// The third page only holds the value of the second key,
			// so it is not part of either range.
			name:     "leaf page with keys apart from each other",
			flags:    common.LeafPageFlag,
			overflow: 3,
			inodes: common.Inodes{
				inode(0, []byte("a"), make([]byte, 6000)),
				inode(0, []byte("b"), make([]byte, 9000)),
				inode(0, []byte("c"), make([]byte, 100)),
			},
			expected: []pageRange{{11, 11}, {13, 13}},
		},
		{
			// Both the second key and the bucket are on the second
			// page, which must be reported only once.
			name:     "leaf page with keys sharing an overflow page",
			flags:    common.LeafPageFlag,
			overflow: 1,
			inodes: common.Inodes{
				inode(0, []byte("a"), make([]byte, 6000)),
				inode(0, []byte("b"), make([]byte, 100)),
				inode(common.BucketLeafFlag, []byte("c"), bucket),
			},
			expected: []pageRange{{11, 11}},
		},
		{
			// The elements of a page with that count would take up
			// more than its two pages.
			name:     "leaf page with a corrupt count",
			flags:    common.LeafPageFlag,
			overflow: 1,
			count:    math.MaxUint16,
			inodes: common.Inodes{
				inode(0, []byte("a"), make([]byte, 6000)),
				inode(0, []byte("b"), make([]byte, 100)),
			},
		},
		{
			// The end of the second key is beyond what fits into 32
			// bits, it must not wrap around to before its start.
			name:     "leaf page with a corrupt key size",
			flags:    common.LeafPageFlag,
			overflow: 3,
			ksize:    0xFFFFF000,
			inodes: common.Inodes{
				inode(0, []byte("a"), make([]byte, 6000)),
				inode(0, []byte("b"), make([]byte, 100)),
			},
			expected: []pageRange{{11, 13}},
		},
		{
			name:     "branch page with overflow",
			flags:    common.BranchPageFlag,
			overflow: 2,
			inodes: common.Inodes{
				inode(0, make([]byte, 5000), nil),
				inode(0, make([]byte, 5000), nil),
			},
			expected: []pageRange{{11, 12}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			buf := make([]byte, (int(tc.overflow)+1)*pageSize)
			p := common.LoadPage(buf)
			p.SetId(10)
			p.SetFlags(tc.flags)
			p.SetCount(uint16(len(tc.inodes)))
			p.SetOverflow(tc.overflow)

			common.WriteInodeToPage(tc.inodes, p)
			if tc.count != 0 {
				p.SetCount(tc.count)
			}
			if tc.ksize != 0 {
				p.LeafPageElement(1).SetKsize(tc.ksize)
			}

			var got []pageRange
			forEachOverflowRead(p, pageSize, func(first, last common.Pgid) {
				got = append(got, pageRange{first, last})
			})
			require.Equal(t, tc.expected, got)
		})
	}
}
