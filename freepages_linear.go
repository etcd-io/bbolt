package bbolt

import (
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"go.etcd.io/bbolt/internal/common"
)

// freepagesLinear rebuilds the freelist with one sequential pass over the
// file instead of a pointer-chasing tree walk. It returns false if the scan
// finds something unexpected, in which case the caller falls back to the walk.
//
// bbolt has no "free" page flag: freeing a page doesn't touch its bytes, so a
// free page still looks like the branch/leaf page it used to be. A linear scan
// therefore can't classify pages on its own. What it can do is read every
// page once, in large sequential parallel I/Os, and record the few bytes the
// tree walk needs (overflow, child pgids, bucket roots). The reachability walk
// then runs entirely in memory. Stale pages get recorded too but are never
// visited, because a pgid maps to exactly one location in the file.

const linearChunkPages = 2048 // 8 MiB with 4 KiB pages

type linearChunk struct {
	edges []common.Pgid
	spans map[common.Pgid]uint64 // parent -> start<<32 | end into edges
}

func (db *DB) freepagesLinear() ([]common.Pgid, bool) {
	hwm := db.meta().Pgid()
	psz := uintptr(db.pageSize)

	// ov[p] = overflow+1 if page p has a valid branch/leaf header, else 0.
	ov := make([]uint32, hwm)
	nchunks := (int(hwm) + linearChunkPages - 1) / linearChunkPages
	chunks := make([]linearChunk, nchunks)

	var next atomic.Int64
	var wg sync.WaitGroup
	workers := runtime.GOMAXPROCS(0)
	if workers < 8 {
		workers = 8 // keep I/O queue depth up even on small machines
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				k := int(next.Add(1) - 1)
				if k >= nchunks {
					return
				}
				lo := common.Pgid(k * linearChunkPages)
				hi := lo + linearChunkPages
				if hi > hwm {
					hi = hwm
				}
				prefetchLinear(db.data[uintptr(lo)*psz : uintptr(hi)*psz])
				c := &chunks[k]
				for id := lo; id < hi; id++ {
					p := db.page(id)
					if p.Id() != id {
						continue // continuation page, meta, or garbage
					}
					f := p.Flags()
					if f != common.BranchPageFlag && f != common.LeafPageFlag {
						continue
					}
					o := p.Overflow()
					if uint64(id)+uint64(o) >= uint64(hwm) {
						continue
					}
					span := uintptr(o+1) * psz
					n := uintptr(p.Count())
					hdr := unsafe.Sizeof(common.Page{})
					start := len(c.edges)
					if f == common.BranchPageFlag {
						if hdr+n*16 > span {
							continue
						}
						for _, e := range p.BranchPageElements() {
							c.edges = append(c.edges, e.Pgid())
						}
					} else {
						if hdr+n*16 > span {
							continue
						}
						ok := true
						for i := range p.LeafPageElements() {
							e := p.LeafPageElement(uint16(i))
							if !e.IsBucketEntry() {
								continue
							}
							// Bounds check before dereferencing the value.
							off := uintptr(unsafe.Pointer(e)) - uintptr(unsafe.Pointer(p)) +
								uintptr(e.Pos()) + uintptr(e.Ksize())
							if off+unsafe.Sizeof(common.InBucket{}) > span {
								ok = false
								break
							}
							if r := e.Bucket().RootPage(); r != 0 {
								c.edges = append(c.edges, r)
							}
						}
						if !ok {
							c.edges = c.edges[:start]
							continue
						}
					}
					ov[id] = o + 1
					if len(c.edges) > start {
						if c.spans == nil {
							c.spans = make(map[common.Pgid]uint64)
						}
						c.spans[id] = uint64(start)<<32 | uint64(len(c.edges))
					}
				}
			}
		}()
	}
	wg.Wait()

	// In-memory reachability walk.
	reach := make([]uint64, (hwm+63)/64)
	set := func(p common.Pgid) bool {
		w, b := p/64, uint64(1)<<(p%64)
		if reach[w]&b != 0 {
			return false
		}
		reach[w] |= b
		return true
	}
	stack := []common.Pgid{db.meta().RootBucket().RootPage()}
	for len(stack) > 0 {
		p := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if p < 2 || p >= hwm || ov[p] == 0 {
			return nil, false // corrupt or unexpected; caller falls back
		}
		for q := p; q < p+common.Pgid(ov[p]); q++ {
			if !set(q) {
				return nil, false // page referenced twice
			}
		}
		c := &chunks[int(p)/linearChunkPages]
		if s, ok := c.spans[p]; ok {
			stack = append(stack, c.edges[s>>32:s&0xffffffff]...)
		}
	}

	var fids []common.Pgid
	for i := common.Pgid(2); i < hwm; i++ {
		if reach[i/64]&(uint64(1)<<(i%64)) == 0 {
			fids = append(fids, i)
		}
	}
	return fids, true
}
