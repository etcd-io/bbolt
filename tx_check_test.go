package bbolt_test

import (
	"fmt"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.etcd.io/bbolt"
	berrors "go.etcd.io/bbolt/errors"
	"go.etcd.io/bbolt/internal/btesting"
	"go.etcd.io/bbolt/internal/common"
	"go.etcd.io/bbolt/internal/freelist"
	"go.etcd.io/bbolt/internal/guts_cli"
	"go.etcd.io/bbolt/internal/surgeon"
)

func TestTx_Check_CorruptPage(t *testing.T) {
	bucketName := []byte("data")

	t.Log("Creating db file.")
	db := btesting.MustCreateDBWithOption(t, &bbolt.Options{PageSize: 4096})

	// Each page can hold roughly 20 key/values pair, so 100 such
	// key/value pairs will consume about 5 leaf pages.
	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	t.Log("Corrupting a random leaf page.")
	victimPageId, validPageIds := corruptRandomLeafPageInBucket(t, db.DB, bucketName)

	t.Log("Running consistency check.")
	vErr := db.View(func(tx *bbolt.Tx) error {
		var cErrs []error

		t.Log("Check corrupted page.")
		errChan := tx.Check(bbolt.WithPageId(uint64(victimPageId)))
		for cErr := range errChan {
			cErrs = append(cErrs, cErr)
		}
		require.Greater(t, len(cErrs), 0)

		t.Log("Check valid pages.")
		cErrs = cErrs[:0]
		for _, pgId := range validPageIds {
			errChan = tx.Check(bbolt.WithPageId(uint64(pgId)))
			for cErr := range errChan {
				cErrs = append(cErrs, cErr)
			}
			require.Equal(t, 0, len(cErrs))
		}
		return nil
	})
	require.NoError(t, vErr)
	t.Log("All check passed")

	// Manually close the db, otherwise the PostTestCleanup will
	// check the db again and accordingly fail the test.
	db.MustClose()
}

func TestTx_Check_WithNestBucket(t *testing.T) {
	parentBucketName := []byte("parentBucket")

	t.Log("Creating db file.")
	db := btesting.MustCreateDBWithOption(t, &bbolt.Options{PageSize: 4096})

	err := db.Update(func(tx *bbolt.Tx) error {
		pb, bErr := tx.CreateBucket(parentBucketName)
		if bErr != nil {
			return bErr
		}

		t.Log("put some key/values under the parent bucket directly")
		for i := 0; i < 10; i++ {
			k, v := fmt.Sprintf("%04d", i), fmt.Sprintf("value_%4d", i)
			if pErr := pb.Put([]byte(k), []byte(v)); pErr != nil {
				return pErr
			}
		}

		t.Log("create a nested bucket and put some key/values under the nested bucket")
		cb, bErr := pb.CreateBucket([]byte("nestedBucket"))
		if bErr != nil {
			return bErr
		}

		for i := 0; i < 2000; i++ {
			k, v := fmt.Sprintf("%04d", i), fmt.Sprintf("value_%4d", i)
			if pErr := cb.Put([]byte(k), []byte(v)); pErr != nil {
				return pErr
			}
		}

		return nil
	})
	require.NoError(t, err)

	// Get the bucket's root page.
	bucketRootPageId := mustGetBucketRootPage(t, db.DB, parentBucketName)

	t.Logf("Running consistency check starting from pageId: %d", bucketRootPageId)
	vErr := db.View(func(tx *bbolt.Tx) error {
		var cErrs []error

		errChan := tx.Check(bbolt.WithPageId(uint64(bucketRootPageId)))
		for cErr := range errChan {
			cErrs = append(cErrs, cErr)
		}
		require.Equal(t, 0, len(cErrs))

		return nil
	})
	require.NoError(t, vErr)
	t.Log("All check passed")

	// Manually close the db, otherwise the PostTestCleanup will
	// check the db again and accordingly fail the test.
	db.MustClose()
}

func TestTx_Check_Panic(t *testing.T) {
	bucketName := []byte("data")
	t.Log("Creating db file.")
	db := btesting.MustCreateDBWithOption(t, &bbolt.Options{PageSize: 4096})

	// Each page can hold roughly 20 key/values pair, so 100 such
	// key/value pairs will consume about 5 leaf pages.
	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	corruptRootPage(t, db.DB, bucketName)

	path := db.Path()

	require.NoError(t, db.Close())

	db = btesting.MustOpenDBWithOption(t, path, &bbolt.Options{PageSize: 4096})

	vErr := db.View(func(tx *bbolt.Tx) error {
		errChan := tx.Check()
		for cErr := range errChan {
			fmt.Println("cErr", cErr)
			return cErr
		}
		return nil
	})
	require.Error(t, vErr)
	require.ErrorContains(t, vErr, "has unexpected type/flags: 0")

	// Manually close the db, otherwise the PostTestCleanup will
	// check the db again and accordingly fail the test.
	db.MustClose()
}

// TestTx_Check_WritableTx ensures that Check isn't supported in a writable
// transaction, while committing a writable transaction in strict mode, which
// runs the check internally, still works.
func TestTx_Check_WritableTx(t *testing.T) {
	db := btesting.MustCreateDB(t)
	db.StrictMode = true

	err := db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		require.NoError(t, err)
		require.NoError(t, b.Put([]byte("key"), []byte("value")))

		var errs []error
		for cErr := range tx.Check() {
			errs = append(errs, cErr)
		}
		require.Equal(t, []error{berrors.ErrTxWritable}, errs)
		return nil
	})
	require.NoError(t, err)

	err = db.View(func(tx *bbolt.Tx) error {
		for cErr := range tx.Check() {
			return cErr
		}
		return nil
	})
	require.NoError(t, err)
}

// TestTx_Check_RandomData ensures that Check passes on a db with random
// buckets and data, with the freelist that was synced as well as with one
// that is reconstructed, and that the reconstructed freelist has the same
// number of free pages as the synced one, plus the pages which the synced one
// was stored in.
func TestTx_Check_RandomData(t *testing.T) {
	seed := time.Now().UnixNano()
	t.Logf("seed: %d", seed)
	rng := rand.New(rand.NewSource(seed))
	randBytes := func(n int) []byte {
		b := make([]byte, n)
		_, _ = rng.Read(b)
		return b
	}

	db := btesting.MustCreateDB(t)

	// t.Failed() returns false during panicking, so the db file needs to
	// be saved forcibly on panicking.
	panicked := true
	defer func() {
		if t.Failed() || panicked {
			backupDB(t, db.Path(), testResultsDirectory(t))
		}
	}()

	// Create buckets that span multiple levels of branch pages, with
	// values that need overflow pages and with buckets nested three
	// levels deep, both inline ones and ones with pages of their own.
	bucketCount := 4 + rng.Intn(4)
	for round := 0; round < 5+rng.Intn(5); round++ {
		err := db.Update(func(tx *bbolt.Tx) error {
			for i := 0; i < bucketCount; i++ {
				top, err := tx.CreateBucketIfNotExists([]byte(fmt.Sprintf("top-%d", i)))
				if err != nil {
					return err
				}
				for j := 0; j < 100+rng.Intn(400); j++ {
					if err := top.Put(randBytes(16), randBytes(1+rng.Intn(200))); err != nil {
						return err
					}
				}

				nested, err := top.CreateBucketIfNotExists([]byte(fmt.Sprintf("nested-%d", rng.Intn(4))))
				if err != nil {
					return err
				}
				if err := nested.Put(randBytes(8), randBytes(1+rng.Intn(5*4096))); err != nil {
					return err
				}

				// A bucket only stays inline as long as it is small,
				// so depending on how much data it gets, the bucket
				// on the third level is inline or not, or it stops
				// being inline in one of the rounds.
				deep, err := nested.CreateBucketIfNotExists([]byte(fmt.Sprintf("deep-%d", rng.Intn(3))))
				if err != nil {
					return err
				}
				for j := 0; j < rng.Intn(30); j++ {
					if err := deep.Put(randBytes(8), randBytes(1+rng.Intn(64))); err != nil {
						return err
					}
				}

				// This one is always inline.
				inline, err := top.CreateBucketIfNotExists([]byte("inline"))
				if err != nil {
					return err
				}
				if err := inline.Put([]byte("key"), []byte("value")); err != nil {
					return err
				}
			}
			return nil
		})
		require.NoError(t, err)
	}

	// Free a good number of pages.
	err := db.Update(func(tx *bbolt.Tx) error {
		for i := 0; i < bucketCount; i += 2 {
			if err := tx.DeleteBucket([]byte(fmt.Sprintf("top-%d", i))); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	db.MustCheck()
	db.MustClose()

	freePages, freelistPages := mustReadFreelist(t, db.Path())
	require.NotEmpty(t, freePages)

	// Without a freelist in the db file, it is reconstructed on open from
	// the pages that the check doesn't reach. Clearing the freelist only
	// removes the reference to it from the meta pages, so the pages it was
	// stored in aren't reachable anymore and become free as well.
	require.NoError(t, surgeon.ClearFreelist(db.Path()))
	db.SetOptions(&bbolt.Options{NoFreelistSync: true})
	db.MustReopen()
	require.Equal(t, len(freePages)+len(freelistPages), db.Stats().FreePageN)

	db.MustCheck()
	db.MustClose()
	panicked = false
}

func TestTx_RecursivelyCheckPages_MisplacedPage(t *testing.T) {
	db := btesting.MustCreateDB(t)
	db.ForceDisableStrictMode()
	require.NoError(t,
		db.Fill([]byte("data"), 1, 10000,
			func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
			func(tx int, k int) []byte { return make([]byte, 100) },
		))
	require.NoError(t, db.Close())

	xRay := surgeon.NewXRay(db.Path())

	path1, err := xRay.FindPathsToKey([]byte("0451"))
	require.NoError(t, err, "cannot find page that contains key:'0451'")
	require.Len(t, path1, 1, "Expected only one page that contains key:'0451'")

	path2, err := xRay.FindPathsToKey([]byte("7563"))
	require.NoError(t, err, "cannot find page that contains key:'7563'")
	require.Len(t, path2, 1, "Expected only one page that contains key:'7563'")

	srcPage := path1[0][len(path1[0])-1]
	targetPage := path2[0][len(path2[0])-1]
	require.NoError(t, surgeon.CopyPage(db.Path(), srcPage, targetPage))

	db.MustReopen()
	db.ForceDisableStrictMode()
	require.NoError(t, db.View(func(tx *bbolt.Tx) error {
		// Collect all the errors.
		var errors []error
		for err := range tx.Check() {
			errors = append(errors, err)
		}
		require.Len(t, errors, 1)
		require.ErrorContains(t, errors[0], fmt.Sprintf("leaf page(%v) needs to be >= the key in the ancestor", targetPage))
		return nil
	}))
	require.NoError(t, db.Close())
}

func TestTx_RecursivelyCheckPages_CorruptedLeaf(t *testing.T) {
	db := btesting.MustCreateDB(t)
	db.ForceDisableStrictMode()
	require.NoError(t,
		db.Fill([]byte("data"), 1, 10000,
			func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
			func(tx int, k int) []byte { return make([]byte, 100) },
		))
	require.NoError(t, db.Close())

	xray := surgeon.NewXRay(db.Path())

	path1, err := xray.FindPathsToKey([]byte("0451"))
	require.NoError(t, err, "cannot find page that contains key:'0451'")
	require.Len(t, path1, 1, "Expected only one page that contains key:'0451'")

	srcPage := path1[0][len(path1[0])-1]
	p, pbuf, err := guts_cli.ReadPage(db.Path(), uint64(srcPage))
	require.NoError(t, err)
	require.Positive(t, p.Count(), "page must be not empty")
	p.LeafPageElement(p.Count() / 2).Key()[0] = 'z'
	require.NoError(t, guts_cli.WritePage(db.Path(), pbuf))

	db.MustReopen()
	db.ForceDisableStrictMode()
	require.NoError(t, db.View(func(tx *bbolt.Tx) error {
		// Collect all the errors.
		var errors []error
		for err := range tx.Check() {
			errors = append(errors, err)
		}
		require.Len(t, errors, 2)
		require.ErrorContains(t, errors[0], fmt.Sprintf("leaf page(%v) needs to be < than key of the next element in ancestor", srcPage))
		require.ErrorContains(t, errors[1], fmt.Sprintf("leaf page(%v) needs to be > (found <) than previous element", srcPage))
		return nil
	}))
	require.NoError(t, db.Close())
}

func TestTx_Check_ReachableFreedOverflowPage(t *testing.T) {
	bucketName := []byte("data")
	opts := &bbolt.Options{PageSize: 4096}
	db := btesting.MustCreateDBWithOption(t, opts)
	db.ForceDisableStrictMode()

	// Write a value larger than one page so its leaf spans multiple pages (overflow > 0).
	err := db.Update(func(tx *bbolt.Tx) error {
		b, err := tx.CreateBucket(bucketName)
		if err != nil {
			return err
		}
		return b.Put([]byte("big"), make([]byte, 10000))
	})
	require.NoError(t, err)

	// Confirm the healthy database passes Tx.Check with zero errors.
	require.NoError(t, db.View(func(tx *bbolt.Tx) error {
		for cErr := range tx.Check() {
			return cErr
		}
		return nil
	}))

	leafPageId := mustGetBucketRootPage(t, db.DB, bucketName)
	path := db.Path()
	require.NoError(t, db.Close())

	leafPage, _, err := guts_cli.ReadPage(path, uint64(leafPageId))
	require.NoError(t, err)
	require.True(t, leafPage.IsLeafPage())
	require.Greater(t, leafPage.Overflow(), uint32(0), "expected multi-page leaf with overflow > 0")
	overflowPageId := leafPageId + 1

	// Corrupt the on-disk freelist so an in-use overflow page is also marked freed.
	meta, _, err := guts_cli.GetActiveMetaPage(path)
	require.NoError(t, err)
	flPageId := meta.Freelist()
	require.NotEqual(t, common.PgidNoFreelist, flPageId)

	flPage, flBuf, err := guts_cli.ReadPage(path, uint64(flPageId))
	require.NoError(t, err)
	require.True(t, flPage.IsFreelistPage())

	ids := append([]common.Pgid(nil), flPage.FreelistPageIds()...)
	t.Log("Intentionally add a reachable page ID into the free list")
	ids = append(ids, overflowPageId)
	slices.Sort(ids)
	fl := freelist.NewArrayFreelist()
	fl.Init(ids)
	fl.Write(flPage)
	require.NoError(t, guts_cli.WritePage(path, flBuf))

	corruptDB := btesting.MustOpenDBWithOption(t, path, opts)
	corruptDB.ForceDisableStrictMode()
	defer corruptDB.MustClose()

	require.NoError(t, corruptDB.View(func(tx *bbolt.Tx) error {
		var cErrs []error
		for cErr := range tx.Check() {
			cErrs = append(cErrs, cErr)
		}
		require.Len(t, cErrs, 1)
		require.EqualError(t, cErrs[0], fmt.Sprintf("page %d: reachable freed", overflowPageId))
		return nil
	}))
}

// TestTx_Check_EmptyBranchPage ensures that Check reports a branch page that
// has no elements, which leaves the pages below it unreachable.
func TestTx_Check_EmptyBranchPage(t *testing.T) {
	testCases := []struct {
		name             string
		withNestedBucket bool
	}{
		{name: "without nested bucket"},
		{name: "with nested bucket", withNestedBucket: true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			bucketName := []byte("data")
			db := btesting.MustCreateDBWithOption(t, &bbolt.Options{PageSize: 4096})

			// Each page can hold roughly 20 key/values pair, so 100 such
			// key/value pairs will consume about 5 leaf pages.
			err := db.Fill(bucketName, 1, 100,
				func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
				func(tx int, k int) []byte { return make([]byte, 100) },
			)
			require.NoError(t, err)

			if tc.withNestedBucket {
				// "00" sorts before all the keys above ("0000" to
				// "0099"), so the nested bucket is in the leftmost
				// leaf page.
				require.NoError(t, db.Update(func(tx *bbolt.Tx) error {
					_, err := tx.Bucket(bucketName).CreateBucket([]byte("00"))
					return err
				}))
			}

			rootPageId := mustGetBucketRootPage(t, db.DB, bucketName)
			rootPage, rootPageBuf, err := guts_cli.ReadPage(db.Path(), uint64(rootPageId))
			require.NoError(t, err)
			require.True(t, rootPage.IsBranchPage())
			rootPage.SetCount(0)
			require.NoError(t, guts_cli.WritePage(db.Path(), rootPageBuf))

			require.NoError(t, db.View(func(tx *bbolt.Tx) error {
				var cErrs []error
				for cErr := range tx.Check() {
					cErrs = append(cErrs, cErr)
				}
				// The pages below the branch page are reported as
				// well, as they are unreachable.
				require.Greater(t, len(cErrs), 1)
				require.EqualError(t, cErrs[0], fmt.Sprintf("page %d: branch page has no elements (stack: [%d])", rootPageId, rootPageId))
				for _, cErr := range cErrs[1:] {
					require.ErrorContains(t, cErr, "unreachable unfreed")
				}
				return nil
			}))

			// Manually close the db, otherwise the PostTestCleanup will
			// check the db again and accordingly fail the test.
			db.MustClose()
		})
	}
}

// mustReadFreelist reads the freelist in the db file and returns the free
// pages, along with the pages that the freelist itself is stored in.
//
// TODO: read the freelist with the codec once it is extracted, see
// https://github.com/etcd-io/bbolt/pull/1344.
func mustReadFreelist(t testing.TB, path string) (freePages, freelistPages []common.Pgid) {
	meta, _, err := guts_cli.GetActiveMetaPage(path)
	require.NoError(t, err)

	freelistPage, _, err := guts_cli.ReadPage(path, uint64(meta.Freelist()))
	require.NoError(t, err)
	require.True(t, freelistPage.IsFreelistPage())

	freePages = slices.Sorted(slices.Values(freelistPage.FreelistPageIds()))
	for i := common.Pgid(0); i <= common.Pgid(freelistPage.Overflow()); i++ {
		freelistPages = append(freelistPages, meta.Freelist()+i)
	}
	return freePages, freelistPages
}

// corruptRandomLeafPage corrupts one random leaf page.
func corruptRandomLeafPageInBucket(t testing.TB, db *bbolt.DB, bucketName []byte) (victimPageId common.Pgid, validPageIds []common.Pgid) {
	bucketRootPageId := mustGetBucketRootPage(t, db, bucketName)
	bucketRootPage, _, err := guts_cli.ReadPage(db.Path(), uint64(bucketRootPageId))
	require.NoError(t, err)
	require.True(t, bucketRootPage.IsBranchPage())

	// Retrieve all the leaf pages included in the branch page, and pick up random one from them.
	var bucketPageIds []common.Pgid
	for _, bpe := range bucketRootPage.BranchPageElements() {
		bucketPageIds = append(bucketPageIds, bpe.Pgid())
	}
	randomIdx := rand.Intn(len(bucketPageIds))
	victimPageId = bucketPageIds[randomIdx]
	validPageIds = append(bucketPageIds[:randomIdx], bucketPageIds[randomIdx+1:]...)

	victimPage, victimBuf, err := guts_cli.ReadPage(db.Path(), uint64(victimPageId))
	require.NoError(t, err)
	require.True(t, victimPage.IsLeafPage())
	require.True(t, victimPage.Count() > 1)

	// intentionally make the second key < the first key.
	element := victimPage.LeafPageElement(1)
	key := element.Key()
	key[0] = 0

	// Write the corrupt page to db file.
	err = guts_cli.WritePage(db.Path(), victimBuf)
	require.NoError(t, err)
	return victimPageId, validPageIds
}

func corruptRootPage(t testing.TB, db *bbolt.DB, bucketName []byte) {
	bucketRootPageId := mustGetBucketRootPage(t, db, bucketName)
	bucketRootPage, bucketRootPageBuf, err := guts_cli.ReadPage(db.Path(), uint64(bucketRootPageId))
	require.NoError(t, err)
	require.True(t, bucketRootPage.IsBranchPage())

	bucketRootPage.SetFlags(0)

	err = guts_cli.WritePage(db.Path(), bucketRootPageBuf)
	require.NoError(t, err)
}

// mustGetBucketRootPage returns the root page for the provided bucket.
func mustGetBucketRootPage(t testing.TB, db *bbolt.DB, bucketName []byte) common.Pgid {
	var rootPageId common.Pgid
	_ = db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket(bucketName)
		require.NotNil(t, b)
		rootPageId = b.RootPage()
		return nil
	})

	return rootPageId
}

func TestTx_Check_AbandonedReceiverDoesNotLeakGoroutine(t *testing.T) {
	bucketName := []byte("data")
	db := btesting.MustCreateDBWithOption(t, &bbolt.Options{PageSize: 4096})

	err := db.Fill(bucketName, 1, 100,
		func(tx int, k int) []byte { return []byte(fmt.Sprintf("%04d", k)) },
		func(tx int, k int) []byte { return make([]byte, 100) },
	)
	require.NoError(t, err)

	corruptEveryLeafPageInBucket(t, db.DB, bucketName)

	// The checker must have more than one finding to report, otherwise it
	// never blocks on a second send and there is nothing to leak.
	var all []error
	require.NoError(t, db.View(func(tx *bbolt.Tx) error {
		for cErr := range tx.Check() {
			all = append(all, cErr)
		}
		return nil
	}))
	require.Greater(t, len(all), 1, "the corrupted db must report several errors")

	vErr := db.View(func(tx *bbolt.Tx) error {
		// Take only the first error and return, leaving the rest of the
		// channel unread.
		cErr := <-tx.Check()
		require.Error(t, cErr)
		return cErr
	})
	require.Error(t, vErr)

	// No goroutine may stay parked inside the checker once the caller is gone.
	require.Eventually(t, func() bool {
		return !checkerGoroutineRunning()
	}, 2*time.Second, 10*time.Millisecond, "the Check goroutine is still blocked after the caller stopped receiving")

	db.MustClose()
}

// corruptEveryLeafPageInBucket breaks the key order of every leaf page under
// the bucket's root, so a full check reports one error per leaf page.
func corruptEveryLeafPageInBucket(t testing.TB, db *bbolt.DB, bucketName []byte) {
	bucketRootPage, _, err := guts_cli.ReadPage(db.Path(), uint64(mustGetBucketRootPage(t, db, bucketName)))
	require.NoError(t, err)
	require.True(t, bucketRootPage.IsBranchPage())

	for _, bpe := range bucketRootPage.BranchPageElements() {
		leaf, buf, err := guts_cli.ReadPage(db.Path(), uint64(bpe.Pgid()))
		require.NoError(t, err)
		require.True(t, leaf.IsLeafPage())
		require.Greater(t, leaf.Count(), uint16(1))

		// Make the second key sort before the first.
		leaf.LeafPageElement(1).Key()[0] = 0
		require.NoError(t, guts_cli.WritePage(db.Path(), buf))
	}
}

// checkerGoroutineRunning reports whether any goroutine is executing Tx.check.
func checkerGoroutineRunning() bool {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			return strings.Contains(string(buf[:n]), "go.etcd.io/bbolt.(*Tx).check(")
		}
		buf = make([]byte, 2*len(buf))
	}
}
