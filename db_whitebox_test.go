package bbolt

import (
	"math"
	"path/filepath"
	"testing"
	"unsafe"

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
				common.NewINode(0, 0, []byte("a"), make([]byte, 100)),
				common.NewINode(0, 0, []byte("b"), make([]byte, 100)),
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
				common.NewINode(0, 0, []byte("a"), make([]byte, 6000)),
				common.NewINode(0, 0, []byte("b"), make([]byte, 5000)),
				common.NewINode(0, 0, []byte("c"), make([]byte, 9000)),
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
				common.NewINode(0, 0, []byte("a"), make([]byte, 6000)),
				common.NewINode(0, 0, []byte("b"), make([]byte, 9000)),
				common.NewINode(0, 0, []byte("c"), make([]byte, 100)),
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
				common.NewINode(0, 0, []byte("a"), make([]byte, 6000)),
				common.NewINode(0, 0, []byte("b"), make([]byte, 100)),
				common.NewINode(common.BucketLeafFlag, 0, []byte("c"), bucket),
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
				common.NewINode(0, 0, []byte("a"), make([]byte, 6000)),
				common.NewINode(0, 0, []byte("b"), make([]byte, 100)),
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
				common.NewINode(0, 0, []byte("a"), make([]byte, 6000)),
				common.NewINode(0, 0, []byte("b"), make([]byte, 100)),
			},
			expected: []pageRange{{11, 13}},
		},
		{
			name:     "branch page with overflow",
			flags:    common.BranchPageFlag,
			overflow: 2,
			inodes: common.Inodes{
				common.NewINode(0, 0, make([]byte, 5000), nil),
				common.NewINode(0, 0, make([]byte, 5000), nil),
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

func TestPagesBelow(t *testing.T) {
	const pageSize = 4096

	bucketValue := func(root common.Pgid, inlinePage []byte) []byte {
		value := make([]byte, common.BucketHeaderSize+len(inlinePage))
		*(*common.InBucket)(unsafe.Pointer(&value[0])) = common.NewInBucket(root, 0)
		copy(value[common.BucketHeaderSize:], inlinePage)
		return value
	}

	// The value of the fourth element is as large as a page, so the
	// bucket of the last element is on the overflow page.
	inodes := common.Inodes{
		common.NewINode(0, 0, []byte("a"), make([]byte, 100)),
		common.NewINode(common.BucketLeafFlag, 0, []byte("b"), bucketValue(42, nil)),
		common.NewINode(common.BucketLeafFlag, 0, []byte("c"), bucketValue(0, make([]byte, common.PageHeaderSize))),
		common.NewINode(0, 0, []byte("d"), make([]byte, pageSize)),
		common.NewINode(common.BucketLeafFlag, 0, []byte("e"), bucketValue(77, nil)),
	}

	buf := make([]byte, 2*pageSize)
	p := common.LoadPage(buf)
	p.SetId(10)
	p.SetFlags(common.LeafPageFlag)
	p.SetCount(uint16(len(inodes)))
	p.SetOverflow(1)
	common.WriteInodeToPage(inodes, p)

	roots := func(size uint64) []common.Pgid {
		got := make([]common.Pgid, len(inodes))
		for i := range inodes {
			got[i] = bucketRoot(p, uint16(i), size)
		}
		return got
	}

	t.Run("bucket roots", func(t *testing.T) {
		require.Equal(t, []common.Pgid{0, 42, 0, 0, 77}, roots(2*pageSize))
	})
	t.Run("bucket beyond the page", func(t *testing.T) {
		// The bucket of the last element is on the overflow page.
		require.Equal(t, []common.Pgid{0, 42, 0, 0, 0}, roots(pageSize))
	})
	t.Run("leaf page", func(t *testing.T) {
		require.Equal(t, []common.Pgid{42, 77}, pagesBelow(p, 2*pageSize, nil))
	})
	t.Run("leaf page with a corrupt count", func(t *testing.T) {
		// The elements of a page with that count would take up more
		// than its two pages.
		p.SetCount(math.MaxUint16)
		defer p.SetCount(uint16(len(inodes)))
		require.Nil(t, pagesBelow(p, 2*pageSize, nil))
	})
	t.Run("leaf page without buckets", func(t *testing.T) {
		buf := make([]byte, pageSize)
		p := common.LoadPage(buf)
		p.SetFlags(common.LeafPageFlag)
		p.SetCount(2)
		common.WriteInodeToPage(common.Inodes{
			common.NewINode(0, 0, []byte("a"), make([]byte, 100)),
			common.NewINode(0, 0, []byte("b"), make([]byte, 100)),
		}, p)
		require.Nil(t, pagesBelow(p, pageSize, nil))
	})
	t.Run("branch page", func(t *testing.T) {
		children := []common.Pgid{5, 6, 9}
		branch := make(common.Inodes, len(children))
		for i, id := range children {
			branch[i] = common.NewINode(0, id, []byte{byte('a' + i)}, nil)
		}

		buf := make([]byte, pageSize)
		p := common.LoadPage(buf)
		p.SetFlags(common.BranchPageFlag)
		p.SetCount(uint16(len(branch)))
		common.WriteInodeToPage(branch, p)
		require.Equal(t, children, pagesBelow(p, pageSize, nil))

		p.SetCount(math.MaxUint16)
		require.Nil(t, pagesBelow(p, pageSize, nil))
	})
	t.Run("other page", func(t *testing.T) {
		buf := make([]byte, pageSize)
		p := common.LoadPage(buf)
		p.SetFlags(common.FreelistPageFlag)
		p.SetCount(3)
		require.Nil(t, pagesBelow(p, pageSize, nil))
	})
}
