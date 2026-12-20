package bbolt

import (
	"fmt"
	"testing"
	"unsafe"

	"go.etcd.io/bbolt/internal/common"
)

// Ensure that a node can insert a key/value.
func TestNode_put(t *testing.T) {
	m := &common.Meta{}
	m.SetPgid(1)
	n := &node{inodes: make(common.Inodes, 0), bucket: &Bucket{tx: &Tx{meta: m}}}
	n.put([]byte("baz"), []byte("baz"), []byte("2"), 0, 0)
	n.put([]byte("foo"), []byte("foo"), []byte("0"), 0, 0)
	n.put([]byte("bar"), []byte("bar"), []byte("1"), 0, 0)
	n.put([]byte("foo"), []byte("foo"), []byte("3"), 0, common.LeafPageFlag)

	if len(n.inodes) != 3 {
		t.Fatalf("exp=3; got=%d", len(n.inodes))
	}
	if k, v := n.inodes[0].Key(), n.inodes[0].Value(); string(k) != "bar" || string(v) != "1" {
		t.Fatalf("exp=<bar,1>; got=<%s,%s>", k, v)
	}
	if k, v := n.inodes[1].Key(), n.inodes[1].Value(); string(k) != "baz" || string(v) != "2" {
		t.Fatalf("exp=<baz,2>; got=<%s,%s>", k, v)
	}
	if k, v := n.inodes[2].Key(), n.inodes[2].Value(); string(k) != "foo" || string(v) != "3" {
		t.Fatalf("exp=<foo,3>; got=<%s,%s>", k, v)
	}
	if n.inodes[2].Flags() != uint32(common.LeafPageFlag) {
		t.Fatalf("not a leaf: %d", n.inodes[2].Flags())
	}
}

// Ensure that a node can deserialize from a leaf page.
func TestNode_read_LeafPage(t *testing.T) {
	// Create a page.
	var buf [4096]byte
	page := (*common.Page)(unsafe.Pointer(&buf[0]))
	page.SetFlags(common.LeafPageFlag)
	page.SetCount(2)

	// Insert 2 elements at the beginning. sizeof(leafPageElement) == 16
	nodes := page.LeafPageElements()
	//nodes := (*[3]leafPageElement)(unsafe.Pointer(uintptr(unsafe.Pointer(page)) + unsafe.Sizeof(*page)))
	nodes[0] = *common.NewLeafPageElement(0, 32, 3, 4)  // pos = sizeof(leafPageElement) * 2
	nodes[1] = *common.NewLeafPageElement(0, 23, 10, 3) // pos = sizeof(leafPageElement) + 3 + 4

	// Write data for the nodes at the end.
	const s = "barfoozhelloworldbye"
	data := common.UnsafeByteSlice(unsafe.Pointer(uintptr(unsafe.Pointer(page))+unsafe.Sizeof(*page)+common.LeafPageElementSize*2), 0, 0, len(s))
	copy(data, s)

	// Deserialize page into a leaf.
	n := &node{}
	n.read(page)

	// Check that there are two inodes with correct data.
	if !n.isLeaf {
		t.Fatal("expected leaf")
	}
	if len(n.inodes) != 2 {
		t.Fatalf("exp=2; got=%d", len(n.inodes))
	}
	if k, v := n.inodes[0].Key(), n.inodes[0].Value(); string(k) != "bar" || string(v) != "fooz" {
		t.Fatalf("exp=<bar,fooz>; got=<%s,%s>", k, v)
	}
	if k, v := n.inodes[1].Key(), n.inodes[1].Value(); string(k) != "helloworld" || string(v) != "bye" {
		t.Fatalf("exp=<helloworld,bye>; got=<%s,%s>", k, v)
	}
}

// Ensure that a node can serialize into a leaf page.
func TestNode_write_LeafPage(t *testing.T) {
	// Create a node.
	m := &common.Meta{}
	m.SetPgid(1)
	n := &node{isLeaf: true, inodes: make(common.Inodes, 0), bucket: &Bucket{tx: &Tx{db: &DB{}, meta: m}}}
	n.put([]byte("susy"), []byte("susy"), []byte("que"), 0, 0)
	n.put([]byte("ricki"), []byte("ricki"), []byte("lake"), 0, 0)
	n.put([]byte("john"), []byte("john"), []byte("johnson"), 0, 0)

	// Write it to a page.
	var buf [4096]byte
	p := (*common.Page)(unsafe.Pointer(&buf[0]))
	n.write(p)

	// Read the page back in.
	n2 := &node{}
	n2.read(p)

	// Check that the two pages are the same.
	if len(n2.inodes) != 3 {
		t.Fatalf("exp=3; got=%d", len(n2.inodes))
	}
	if k, v := n2.inodes[0].Key(), n2.inodes[0].Value(); string(k) != "john" || string(v) != "johnson" {
		t.Fatalf("exp=<john,johnson>; got=<%s,%s>", k, v)
	}
	if k, v := n2.inodes[1].Key(), n2.inodes[1].Value(); string(k) != "ricki" || string(v) != "lake" {
		t.Fatalf("exp=<ricki,lake>; got=<%s,%s>", k, v)
	}
	if k, v := n2.inodes[2].Key(), n2.inodes[2].Value(); string(k) != "susy" || string(v) != "que" {
		t.Fatalf("exp=<susy,que>; got=<%s,%s>", k, v)
	}
}

// Ensure that a node can split into appropriate subgroups.
func TestNode_split(t *testing.T) {
	// Create a node.
	m := &common.Meta{}
	m.SetPgid(1)
	n := &node{inodes: make(common.Inodes, 0), bucket: &Bucket{tx: &Tx{db: &DB{}, meta: m}}}
	n.put([]byte("00000001"), []byte("00000001"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000002"), []byte("00000002"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000003"), []byte("00000003"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000004"), []byte("00000004"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000005"), []byte("00000005"), []byte("0123456701234567"), 0, 0)

	// Split between 2 & 3.
	n.split(100)

	var parent = n.parent
	if len(parent.children) != 2 {
		t.Fatalf("exp=2; got=%d", len(parent.children))
	}
	if len(parent.children[0].inodes) != 2 {
		t.Fatalf("exp=2; got=%d", len(parent.children[0].inodes))
	}
	if len(parent.children[1].inodes) != 3 {
		t.Fatalf("exp=3; got=%d", len(parent.children[1].inodes))
	}
}

func newTestNode(isLeaf bool, valueSizes ...int) *node {
	m := &common.Meta{}
	m.SetPgid(1)
	n := &node{isLeaf: isLeaf, inodes: make(common.Inodes, 0), bucket: &Bucket{tx: &Tx{db: &DB{}, meta: m}}}
	for i, vs := range valueSizes {
		key := []byte(fmt.Sprintf("%08d", i+1))
		n.put(key, key, make([]byte, vs), 0, 0)
	}
	return n
}

// Ensure that splitIndex leaves at least minKeys() inodes on both sides,
// for both leaf and branch nodes and any threshold.
func TestNode_splitIndex_MinKeys(t *testing.T) {
	for _, isLeaf := range []bool{true, false} {
		for count := 2; count <= 10; count++ {
			for _, threshold := range []int{1, 50, 100, 1 << 20} {
				sizes := make([]int, count)
				n := newTestNode(isLeaf, sizes...)
				if count < n.minKeys()*2 {
					continue
				}
				index, _ := n.splitIndex(threshold, 4096)
				if int(index) < n.minKeys() || count-int(index) < n.minKeys() {
					t.Fatalf("leaf=%v count=%d threshold=%d: split %d + %d violates minKeys=%d",
						isLeaf, count, threshold, index, count-int(index), n.minKeys())
				}
			}
		}
	}
}

// Ensure that a branch node with exactly 4 keys that doesn't fit in a page is
// split into 2 + 2.
func TestNode_split_Branch_FourKeys(t *testing.T) {
	n := newTestNode(false, 16, 16, 16, 16)
	n.split(100)

	children := n.parent.children
	if len(children) != 2 || len(children[0].inodes) != 2 || len(children[1].inodes) != 2 {
		t.Fatalf("exp=2+2; got %d pages", len(children))
	}
}

// Ensure that a branch node with fewer than 4 keys is never split.
func TestNode_split_Branch_ThreeKeys(t *testing.T) {
	n := newTestNode(false, 4096, 4096, 4096)
	n.split(100)
	if n.parent != nil {
		t.Fatalf("expected nil parent")
	}
}

// Ensure that a leaf node with a small and a huge element is split in two
// pages, instead of keeping both in a single overflow page.
func TestNode_split_Leaf_TwoKeys(t *testing.T) {
	n := newTestNode(true, 8, 10000)
	n.split(4096)

	children := n.parent.children
	if len(children) != 2 || len(children[0].inodes) != 1 || len(children[1].inodes) != 1 {
		t.Fatalf("exp=1+1; got %d pages", len(children))
	}
}

// Ensure that leaves with elements that are large relative to the page size
// still get 2 elements per page, instead of 1 element per page which would
// waste half of the space.
func TestNode_split_Leaf_FillPolicy(t *testing.T) {
	for _, valueSize := range []int{1000, 1500, 2000} {
		n := newTestNode(true, make([]int, 8)...)
		for i := range n.inodes {
			n.inodes[i].SetValue(make([]byte, valueSize))
		}
		n.bucket.FillPercent = DefaultFillPercent

		nodes := n.split(4096)
		if len(nodes) != 4 {
			t.Fatalf("valueSize=%d: exp=4 pages; got=%d", valueSize, len(nodes))
		}
		for i, nd := range nodes {
			if len(nd.inodes) != 2 {
				t.Fatalf("valueSize=%d: page %d: exp=2 inodes; got=%d", valueSize, i, len(nd.inodes))
			}
		}
	}
}

// Ensure that a huge element is separated from its small neighbours instead of
// sharing an overflow page with them.
func TestNode_split_Leaf_HugeElementInTheMiddle(t *testing.T) {
	n := newTestNode(true, 100, 100, 10000, 100, 100)
	n.bucket.FillPercent = DefaultFillPercent

	nodes := n.split(4096)
	var got []int
	for _, nd := range nodes {
		got = append(got, len(nd.inodes))
	}
	exp := []int{2, 1, 2}
	if len(got) != len(exp) {
		t.Fatalf("exp=%v; got=%v", exp, got)
	}
	for i := range exp {
		if got[i] != exp[i] {
			t.Fatalf("exp=%v; got=%v", exp, got)
		}
	}
}

// Ensure that a single leaf element is never split.
func TestNode_split_Leaf_OneKey(t *testing.T) {
	n := newTestNode(true, 10000)
	n.split(4096)
	if n.parent != nil {
		t.Fatalf("expected nil parent")
	}
}

// Ensure that after repeated splits every page respects minKeys() and no
// inode is lost or reordered.
func TestNode_split_RepeatedSplit_MinKeys(t *testing.T) {
	for _, isLeaf := range []bool{true, false} {
		for count := 1; count <= 50; count++ {
			sizes := make([]int, count)
			for i := range sizes {
				sizes[i] = (i * 37) % 300
			}
			n := newTestNode(isLeaf, sizes...)
			nodes := n.split(512)

			total := 0
			for _, nd := range nodes {
				total += len(nd.inodes)
				if len(nodes) > 1 && len(nd.inodes) < n.minKeys() {
					t.Fatalf("leaf=%v count=%d: page with %d keys < minKeys=%d", isLeaf, count, len(nd.inodes), n.minKeys())
				}
			}
			if total != count {
				t.Fatalf("leaf=%v count=%d: lost inodes, total=%d", isLeaf, count, total)
			}
		}
	}
}

// Ensure that a page with the minimum number of inodes just returns a single node.
func TestNode_split_MinKeys(t *testing.T) {
	// Create a node.
	m := &common.Meta{}
	m.SetPgid(1)
	n := &node{inodes: make(common.Inodes, 0), bucket: &Bucket{tx: &Tx{db: &DB{}, meta: m}}}
	n.put([]byte("00000001"), []byte("00000001"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000002"), []byte("00000002"), []byte("0123456701234567"), 0, 0)

	// Split.
	n.split(20)
	if n.parent != nil {
		t.Fatalf("expected nil parent")
	}
}

// Ensure that a node that has keys that all fit on a page just returns one leaf.
func TestNode_split_SinglePage(t *testing.T) {
	// Create a node.
	m := &common.Meta{}
	m.SetPgid(1)
	n := &node{inodes: make(common.Inodes, 0), bucket: &Bucket{tx: &Tx{db: &DB{}, meta: m}}}
	n.put([]byte("00000001"), []byte("00000001"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000002"), []byte("00000002"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000003"), []byte("00000003"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000004"), []byte("00000004"), []byte("0123456701234567"), 0, 0)
	n.put([]byte("00000005"), []byte("00000005"), []byte("0123456701234567"), 0, 0)

	// Split.
	n.split(4096)
	if n.parent != nil {
		t.Fatalf("expected nil parent")
	}
}
