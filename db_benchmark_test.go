package bbolt_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	bolt "go.etcd.io/bbolt"
	"go.etcd.io/bbolt/internal/btesting"
)

func BenchmarkDBBatchAutomatic(b *testing.B) {
	db := btesting.MustCreateDB(b)

	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := make(chan struct{})
		var wg sync.WaitGroup

		for round := 0; round < 1000; round++ {
			wg.Add(1)

			go func(id uint32) {
				defer wg.Done()
				<-start

				h := fnv.New32a()
				buf := make([]byte, 4)
				binary.LittleEndian.PutUint32(buf, id)
				_, _ = h.Write(buf[:])
				k := h.Sum(nil)
				insert := func(tx *bolt.Tx) error {
					b := tx.Bucket([]byte("bench"))
					return b.Put(k, []byte("filler"))
				}
				if err := db.Batch(insert); err != nil {
					b.Error(err)
					return
				}
			}(uint32(round))
		}
		close(start)
		wg.Wait()
	}

	b.StopTimer()
	validateBatchBench(b, db)
}

func BenchmarkDBBatchSingle(b *testing.B) {
	db := btesting.MustCreateDB(b)
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := make(chan struct{})
		var wg sync.WaitGroup

		for round := 0; round < 1000; round++ {
			wg.Add(1)
			go func(id uint32) {
				defer wg.Done()
				<-start

				h := fnv.New32a()
				buf := make([]byte, 4)
				binary.LittleEndian.PutUint32(buf, id)
				_, _ = h.Write(buf[:])
				k := h.Sum(nil)
				insert := func(tx *bolt.Tx) error {
					b := tx.Bucket([]byte("bench"))
					return b.Put(k, []byte("filler"))
				}
				if err := db.Update(insert); err != nil {
					b.Error(err)
					return
				}
			}(uint32(round))
		}
		close(start)
		wg.Wait()
	}

	b.StopTimer()
	validateBatchBench(b, db)
}

func BenchmarkDBBatchManual10x100(b *testing.B) {
	db := btesting.MustCreateDB(b)
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := make(chan struct{})
		var wg sync.WaitGroup
		errCh := make(chan error, 10)

		for major := 0; major < 10; major++ {
			wg.Add(1)
			go func(id uint32) {
				defer wg.Done()
				<-start

				insert100 := func(tx *bolt.Tx) error {
					h := fnv.New32a()
					buf := make([]byte, 4)
					for minor := uint32(0); minor < 100; minor++ {
						binary.LittleEndian.PutUint32(buf, uint32(id*100+minor))
						h.Reset()
						_, _ = h.Write(buf[:])
						k := h.Sum(nil)
						b := tx.Bucket([]byte("bench"))
						if err := b.Put(k, []byte("filler")); err != nil {
							return err
						}
					}
					return nil
				}
				err := db.Update(insert100)
				errCh <- err
			}(uint32(major))
		}
		close(start)
		wg.Wait()
		close(errCh)
		for err := range errCh {
			if err != nil {
				b.Fatal(err)
			}
		}
	}

	b.StopTimer()
	validateBatchBench(b, db)
}

func validateBatchBench(b *testing.B, db *btesting.DB) {
	var rollback = errors.New("sentinel error to cause rollback")
	validate := func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("bench"))
		h := fnv.New32a()
		buf := make([]byte, 4)
		for id := uint32(0); id < 1000; id++ {
			binary.LittleEndian.PutUint32(buf, id)
			h.Reset()
			_, _ = h.Write(buf[:])
			k := h.Sum(nil)
			v := bucket.Get(k)
			if v == nil {
				b.Errorf("not found id=%d key=%x", id, k)
				continue
			}
			if g, e := v, []byte("filler"); !bytes.Equal(g, e) {
				b.Errorf("bad value for id=%d key=%x: %s != %q", id, k, g, e)
			}
			if err := bucket.Delete(k); err != nil {
				return err
			}
		}
		// should be empty now
		c := bucket.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			b.Errorf("unexpected key: %x = %q", k, v)
		}
		return rollback
	}
	if err := db.Update(validate); err != nil && err != rollback {
		b.Error(err)
	}
}

// noFreelistSyncBenchmarkKeyCounts are the numbers of keys that the databases
// of the NoFreelistSync benchmarks are populated with. The largest database is
// about 20 GiB, so the directory of the benchmarks needs that much free space,
// see benchmarkDirEnv.
var noFreelistSyncBenchmarkKeyCounts = []int{2_000, 20_000, 100_000, 200_000, 500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000}

// benchmarkDirEnv is the environment variable that sets the directory the
// NoFreelistSync benchmarks create their databases in.
const benchmarkDirEnv = "BBOLT_BENCHMARK_DIR"

// benchmarkDir returns a new directory for the databases of a benchmark, which
// is removed when it ends. It is not in the default temporary directory, which
// is a memory backed file system (tmpfs) on many systems, where the time of
// fsync and of reading from the storage isn't measured. It is in the directory
// set by BBOLT_BENCHMARK_DIR, or else in the working directory.
func benchmarkDir(b *testing.B) string {
	b.Helper()

	parent := os.Getenv(benchmarkDirEnv)
	if parent == "" {
		parent = "."
	}
	dir, err := os.MkdirTemp(parent, "bbolt-benchmark-")
	require.NoError(b, err)
	b.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

// createDBWithFreePages creates a database with the given NoFreelistSync
// option, in a directory from benchmarkDir, populates it with numKeys keys, and
// removes the first half of them, so that their pages are free. It returns the
// database, which is open, and the options it was opened with.
func createDBWithFreePages(b *testing.B, numKeys int, noFreelistSync bool) (*btesting.DB, *bolt.Options) {
	b.Helper()

	const (
		numTx     = 10
		valueSize = 1000
	)

	options := &bolt.Options{
		PageSize:       4096,
		NoFreelistSync: noFreelistSync,
	}
	db := btesting.MustOpenDBWithOption(b, filepath.Join(benchmarkDir(b), "db"), options)

	// Populate the database.
	keysPerTx := numKeys / numTx
	require.NoError(b, db.Fill([]byte("data"), numTx, keysPerTx,
		func(tx int, k int) []byte { return u64tob(uint64(tx*keysPerTx + k)) },
		func(tx int, k int) []byte { return make([]byte, valueSize) },
	))

	// Remove the first half of the keys, so that their pages are freed.
	require.NoError(b, db.Update(func(tx *bolt.Tx) error {
		bk := tx.Bucket([]byte("data"))
		for i := 0; i < numKeys/2; i++ {
			if err := bk.Delete(u64tob(uint64(i))); err != nil {
				return err
			}
		}
		return nil
	}))

	// The pages freed above are only released by the next read-write
	// transaction, and this one also writes the freelist, if it is synced.
	require.NoError(b, db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("bench"))
		return err
	}))

	return db, options
}

// BenchmarkDBCommitNoFreelistSync compares the duration of a commit with and
// without NoFreelistSync. Without NoFreelistSync, every commit writes the
// freelist, which takes longer the more free pages there are.
func BenchmarkDBCommitNoFreelistSync(b *testing.B) {
	for _, numKeys := range noFreelistSyncBenchmarkKeyCounts {
		for _, noFreelistSync := range []bool{false, true} {
			b.Run(fmt.Sprintf("keys=%d/NoFreelistSync=%t", numKeys, noFreelistSync), func(b *testing.B) {
				db, _ := createDBWithFreePages(b, numKeys, noFreelistSync)
				freePages := db.Stats().FreePageN
				info, err := os.Stat(db.Path())
				require.NoError(b, err)

				value := make([]byte, 16)
				b.ReportAllocs()
				b.ResetTimer()
				// ResetTimer clears the metrics reported before it.
				b.ReportMetric(float64(freePages), "free-pages")
				b.ReportMetric(float64(info.Size())/(1<<20), "db-MiB")

				for i := 0; i < b.N; i++ {
					err := db.Update(func(tx *bolt.Tx) error {
						return tx.Bucket([]byte("bench")).Put(u64tob(uint64(i)), value)
					})
					require.NoError(b, err)
				}
			})
		}
	}
}

// BenchmarkDBOpenNoFreelistSync compares the duration of opening a database
// with and without NoFreelistSync. Without NoFreelistSync, the freelist is read
// from a page. With it, the freelist is rebuilt by scanning the database, which
// takes longer the larger the database is. The size of the database file is
// reported as db-MiB.
//
// It runs with the database in the OS page cache (cache=warm), and, on Linux,
// with it evicted from the cache before every open (cache=cold). The cold result
// includes the latency of the storage, so it needs a real disk, not a memory
// backed file system such as tmpfs, where the cold cases are skipped.
//
// The databases are created in the directory set by the environment variable
// BBOLT_BENCHMARK_DIR, or else in the working directory, not in the default
// temporary directory.
//
// Only compare results from the same machine. The warm result depends on
// the memory available for the cache too.
func BenchmarkDBOpenNoFreelistSync(b *testing.B) {
	for _, numKeys := range noFreelistSyncBenchmarkKeyCounts {
		for _, noFreelistSync := range []bool{false, true} {
			b.Run(fmt.Sprintf("keys=%d/NoFreelistSync=%t", numKeys, noFreelistSync), func(b *testing.B) {
				db, options := createDBWithFreePages(b, numKeys, noFreelistSync)
				benchmarkDBOpen(b, db, options)
			})
		}
	}
}

// BenchmarkDBOpenNoFreelistSyncNestedBuckets measures the duration of opening
// a database with NoFreelistSync whose data is spread over many small nested
// buckets, rather than held by a single bucket as it is for
// BenchmarkDBOpenNoFreelistSync. Rebuilding the freelist reads the root page
// of every one of them. See BenchmarkDBOpenNoFreelistSync for how it runs.
func BenchmarkDBOpenNoFreelistSyncNestedBuckets(b *testing.B) {
	for _, numBuckets := range []int{2_000, 20_000, 100_000, 300_000} {
		b.Run(fmt.Sprintf("buckets=%d", numBuckets), func(b *testing.B) {
			db, options := createDBWithNestedBuckets(b, numBuckets)
			benchmarkDBOpen(b, db, options)
		})
	}
}

// createDBWithNestedBuckets creates a database with NoFreelistSync, in a
// directory from benchmarkDir, with numBuckets buckets nested in a single
// bucket. Each of them is too large to be inline, so it has a root page of
// its own. It returns the database, which is open, and the options it was
// opened with.
func createDBWithNestedBuckets(b *testing.B, numBuckets int) (*btesting.DB, *bolt.Options) {
	b.Helper()

	const (
		bucketsPerTx = 2000
		numValues    = 2
		valueSize    = 700
	)

	options := &bolt.Options{
		PageSize:       4096,
		NoFreelistSync: true,
	}
	db := btesting.MustOpenDBWithOption(b, filepath.Join(benchmarkDir(b), "db"), options)

	// Create the buckets in a random order, as they are when they are
	// added over time, so that their root pages aren't next to each
	// other in the order of their keys.
	order := rand.New(rand.NewSource(1)).Perm(numBuckets)
	value := make([]byte, valueSize)
	for len(order) > 0 {
		n := min(bucketsPerTx, len(order))
		require.NoError(b, db.Update(func(tx *bolt.Tx) error {
			parent, err := tx.CreateBucketIfNotExists([]byte("data"))
			if err != nil {
				return err
			}
			for _, i := range order[:n] {
				nested, err := parent.CreateBucket(u64tob(uint64(i)))
				if err != nil {
					return err
				}
				for v := 0; v < numValues; v++ {
					if err := nested.Put(u64tob(uint64(v)), value); err != nil {
						return err
					}
				}
			}
			return nil
		}))
		order = order[n:]
	}

	return db, options
}

// benchmarkDBOpen closes the given database and measures the duration of
// opening it with the given options, with the database in the OS page cache
// and, where that is supported, with it evicted from the cache.
func benchmarkDBOpen(b *testing.B, db *btesting.DB, options *bolt.Options) {
	b.Helper()

	caches := []string{"warm"}
	if pageCacheEvictionSupported {
		caches = append(caches, "cold")
	}

	freePages := db.Stats().FreePageN
	path := db.Path()
	db.MustClose()
	info, err := os.Stat(path)
	require.NoError(b, err)

	for _, cache := range caches {
		b.Run("cache="+cache, func(b *testing.B) {
			cold := cache == "cold"

			b.ReportAllocs()
			b.ResetTimer()
			// ResetTimer clears the metrics reported before it.
			b.ReportMetric(float64(freePages), "free-pages")
			b.ReportMetric(float64(info.Size())/(1<<20), "db-MiB")

			for i := 0; i < b.N; i++ {
				if cold {
					b.StopTimer()
					resident, err := evictFromPageCache(path)
					require.NoError(b, err)
					if resident != 0 {
						b.Skipf("%d pages of %s are still in the page cache after evicting it, is it on a memory backed file system? Set %s to a directory on a disk", resident, path, benchmarkDirEnv)
					}
					b.StartTimer()
				}

				// Open it with the same options it was created with, and
				// leave closing it out of the measurement.
				opened, err := bolt.Open(path, 0600, options)
				require.NoError(b, err)

				b.StopTimer()
				require.NoError(b, opened.Close())
				b.StartTimer()
			}
		})
	}
}
