package bbolt

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"slices"
	"testing"
)

func TestFreepagesLinearMatchesWalk(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			db, err := Open(filepath.Join(t.TempDir(), "db"), 0600, &Options{NoFreelistSync: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for txn := 0; txn < 30; txn++ {
				err := db.Update(func(tx *Tx) error {
					for i := 0; i < 50; i++ {
						name := []byte(fmt.Sprintf("b%d", r.Intn(8)))
						b, err := tx.CreateBucketIfNotExists(name)
						if err != nil {
							return err
						}
						if r.Intn(3) == 0 {
							if b, err = b.CreateBucketIfNotExists([]byte(fmt.Sprintf("n%d", r.Intn(4)))); err != nil {
								return err
							}
						}
						for j := 0; j < 20; j++ {
							k := []byte(fmt.Sprintf("k%06d", r.Intn(5000)))
							switch r.Intn(4) {
							case 0:
								_ = b.Delete(k)
							case 1:
								_ = b.Put(k, make([]byte, r.Intn(20000))) // overflow values
							default:
								_ = b.Put(k, make([]byte, r.Intn(200)))
							}
						}
					}
					if r.Intn(5) == 0 {
						_ = tx.DeleteBucket([]byte(fmt.Sprintf("b%d", r.Intn(8))))
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			var want, got []uint64
			db.mmaplock.RLock()
			for _, p := range db.freepagesWalk() {
				want = append(want, uint64(p))
			}
			fids, ok := db.freepagesLinear()
			db.mmaplock.RUnlock()
			if !ok {
				t.Fatal("linear scan bailed out")
			}
			for _, p := range fids {
				got = append(got, uint64(p))
			}
			if !slices.Equal(want, got) {
				t.Fatalf("mismatch: walk %d free, linear %d free", len(want), len(got))
			}
			t.Logf("hwm=%d free=%d", db.meta().Pgid(), len(got))
		})
	}
}
