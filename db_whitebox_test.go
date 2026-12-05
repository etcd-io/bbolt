package bbolt

import (
	stderrors "errors"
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

func TestDB_RefusesWritesAfterSyncError(t *testing.T) {
	injectedErr := stderrors.New("injected EIO")

	t.Run("writeMeta fdatasync failure", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "test.db")
		db, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
		require.NoError(t, err)
		defer db.Close()

		require.NoError(t, db.Update(func(tx *Tx) error {
			b, err := tx.CreateBucket([]byte("b"))
			if err != nil {
				return err
			}
			return b.Put([]byte("k1"), []byte("v1"))
		}))

		// Allow data-page fdatasync to succeed, fail meta-page fdatasync once.
		syncCalls := 0
		origSync := db.ops.fdatasync
		db.ops.fdatasync = func(d *DB) error {
			syncCalls++
			if syncCalls == 2 {
				return injectedErr
			}
			return origSync(d)
		}

		commitErr := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("b")).Put([]byte("k2"), []byte("v2"))
		})
		require.ErrorIs(t, commitErr, injectedErr)

		// Even if subsequent fdatasync calls would succeed, this DB handle must
		// refuse further write transactions until closed and reopened.
		db.ops.fdatasync = origSync

		_, err = db.Begin(true)
		require.ErrorIs(t, err, errors.ErrDatabaseSyncFailed)
		require.ErrorIs(t, err, injectedErr)

		err = db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("b")).Put([]byte("k3"), []byte("v3"))
		})
		require.ErrorIs(t, err, errors.ErrDatabaseSyncFailed)
		require.ErrorIs(t, err, injectedErr)

		err = db.Batch(func(tx *Tx) error {
			return tx.Bucket([]byte("b")).Put([]byte("k3"), []byte("v3"))
		})
		require.ErrorIs(t, err, errors.ErrDatabaseSyncFailed)
		require.ErrorIs(t, err, injectedErr)

		// Read-only transactions and Close remain usable.
		require.NoError(t, db.View(func(tx *Tx) error {
			require.NotNil(t, tx.Bucket([]byte("b")))
			return nil
		}))
		require.NoError(t, db.Close())

		// Reopening produces a fresh writable handle.
		reopened, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
		require.NoError(t, err)
		defer reopened.Close()
		require.NoError(t, reopened.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("b")).Put([]byte("k4"), []byte("v4"))
		}))
	})

	t.Run("data page fdatasync failure", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "test.db")
		db, err := Open(dbPath, 0600, nil)
		require.NoError(t, err)
		defer db.Close()

		require.NoError(t, db.Update(func(tx *Tx) error {
			_, err := tx.CreateBucket([]byte("b"))
			return err
		}))

		origSync := db.ops.fdatasync
		db.ops.fdatasync = func(*DB) error { return injectedErr }

		err = db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("b")).Put([]byte("k1"), []byte("v1"))
		})
		require.ErrorIs(t, err, injectedErr)

		db.ops.fdatasync = origSync
		_, err = db.Begin(true)
		require.ErrorIs(t, err, errors.ErrDatabaseSyncFailed)
		require.ErrorIs(t, err, injectedErr)
	})

	t.Run("grow fileSync failure", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "test.db")
		db, err := Open(dbPath, 0600, nil)
		require.NoError(t, err)
		defer db.Close()

		origFileSync := db.ops.fileSync
		db.ops.fileSync = func() error { return injectedErr }

		info, err := db.file.Stat()
		require.NoError(t, err)
		err = db.grow(int(info.Size()) + db.pageSize)
		require.Error(t, err)
		require.Contains(t, err.Error(), injectedErr.Error())

		db.ops.fileSync = origFileSync
		_, err = db.Begin(true)
		require.ErrorIs(t, err, errors.ErrDatabaseSyncFailed)
		require.ErrorIs(t, err, injectedErr)
	})

	t.Run("explicit DB.Sync failure", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), "test.db")
		db, err := Open(dbPath, 0600, &Options{NoSync: true})
		require.NoError(t, err)
		defer db.Close()

		origSync := db.ops.fdatasync
		db.ops.fdatasync = func(*DB) error { return injectedErr }
		require.ErrorIs(t, db.Sync(), injectedErr)

		db.ops.fdatasync = origSync
		_, err = db.Begin(true)
		require.ErrorIs(t, err, errors.ErrDatabaseSyncFailed)
		require.ErrorIs(t, err, injectedErr)
	})
}

func TestOpen_VerifyMetaPagesOnDisk(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
	require.NoError(t, err)

	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k1"), []byte("v1"))
	}))
	pageSize := db.pageSize
	require.NoError(t, db.Close())

	// Snapshot durable meta pages at tx N-1.
	oldFileBytes, err := os.ReadFile(dbPath)
	require.NoError(t, err)
	oldMetaPages := append([]byte(nil), oldFileBytes[:2*pageSize]...)

	// Advance the database to tx N (simulating a newer meta page visible in
	// the OS page cache while disk still holds oldMetaPages).
	db, err = Open(dbPath, 0600, &Options{NoFreelistSync: true})
	require.NoError(t, err)
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.Bucket([]byte("b")).Put([]byte("k2"), []byte("v2"))
	}))
	require.NoError(t, db.Close())

	newFileBytes, err := os.ReadFile(dbPath)
	require.NoError(t, err)
	newMetaPages := append([]byte(nil), newFileBytes[:2*pageSize]...)

	origReadDirect := readMetaPagesDirect
	t.Cleanup(func() { readMetaPagesDirect = origReadDirect })

	t.Run("matching direct-read meta pages succeeds", func(t *testing.T) {
		readMetaPagesDirect = func(string, int) ([]byte, bool, error) {
			return newMetaPages, true, nil
		}
		reopened, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
		require.NoError(t, err)
		require.NoError(t, reopened.Close())
	})

	t.Run("direct I/O unsupported falls back cleanly", func(t *testing.T) {
		readMetaPagesDirect = func(string, int) ([]byte, bool, error) {
			return nil, false, nil
		}
		reopened, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
		require.NoError(t, err)
		require.NoError(t, reopened.Close())
	})

	t.Run("mismatched on-disk meta page fails Open with ErrMetaPageMismatch", func(t *testing.T) {
		readMetaPagesDirect = func(string, int) ([]byte, bool, error) {
			return oldMetaPages, true, nil
		}
		reopened, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
		require.Nil(t, reopened)
		require.ErrorIs(t, err, errors.ErrMetaPageMismatch)
	})

	t.Run("direct read I/O error fails Open", func(t *testing.T) {
		directIOErr := stderrors.New("direct read EIO")
		readMetaPagesDirect = func(string, int) ([]byte, bool, error) {
			return nil, false, directIOErr
		}
		reopened, err := Open(dbPath, 0600, &Options{NoFreelistSync: true})
		require.Nil(t, reopened)
		require.ErrorIs(t, err, directIOErr)
	})
}
