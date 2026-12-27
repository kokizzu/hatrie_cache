package hatDataStructure

import (
	"math/bits"
	"reflect"
	"testing"
)

// Test-only. A dense source can survive deletion below the promotion
// threshold. Rebuilding those rows may produce an observable sparse result.
func fts109Union[K comparable](index *BitmapIndex[K], keys ...K) RoaringBitmap {
	if index != nil && index.buckets != nil && len(keys) == 2 {
		a, b := index.buckets[keys[0]], index.buckets[keys[1]]
		if len(a.containers) == 1 && len(b.containers) == 1 {
			x, y := a.containers[0], b.containers[0]
			if x.key == y.key && x.bits != nil && y.bits != nil &&
				(x.cardinality > roaringBitmapArrayMaxSize || y.cardinality > roaringBitmapArrayMaxSize) {
				dst := roaringBitmapContainer{key: x.key, bits: new([roaringBitmapBitmapWords]uint64)}
				for i, word := range x.bits {
					merged := word | y.bits[i]
					dst.bits[i] = merged
					dst.cardinality += uint32(bits.OnesCount64(merged))
				}
				return RoaringBitmap{containers: []roaringBitmapContainer{dst}, count: uint64(dst.cardinality)}
			}
		}
	}
	return index.Union(keys...)
}

func TestFTS109DenseUnion(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		start, offset, size, retain uint32
		fast                        bool
	}{
		{"overlap", 0, 2048, 8192, 8192, true},
		{"disjoint", 0, 32768, 32768, 32768, true},
		{"maxRow", 0xffffe000, 4095, 4097, 4097, true},
		{"sameRows", 0, 0, 4097, 4097, true},
		{"afterDelete", 0, 0, 4097, 4096, false},
		{"sparse", 0, 1, 4096, 4096, false},
		{"differentHigh", 0, 65536, 4097, 4097, false},
		{"crossing", 64000, 2, 8192, 8192, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx := NewBitmapIndex[int]()
			for i := uint32(0); i < tc.size; i++ {
				idx.Add(1, tc.start+i)
				idx.Add(2, tc.start+tc.offset+i)
			}
			for i := tc.retain; i < tc.size; i++ {
				idx.Remove(1, tc.start+i)
				idx.Remove(2, tc.start+tc.offset+i)
			}
			for _, keys := range [][]int{{1, 2}, {2, 1}, {1, 1}, {1, 3}, {1}, {}, {1, 2, 1}} {
				want := idx.Union(keys...)
				got := fts109Union(idx, keys...)
				if got.Info() != want.Info() || !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) ||
					!reflect.DeepEqual(got.Values(), want.Values()) {
					t.Fatalf("union %v differs from row-wise rebuild", keys)
				}
				if got.Count() > 0 {
					if got.Remove(tc.start) != 1 || !idx.Contains(1, tc.start) {
						t.Fatalf("union %v does not own its rows", keys)
					}
					got.Remove(tc.start + tc.offset)
					if !idx.Contains(2, tc.start+tc.offset) {
						t.Fatalf("union %v mutated the second bucket", keys)
					}
				}
			}
			if tc.fast {
				var result RoaringBitmap
				before := testing.AllocsPerRun(10, func() { result = idx.Union(1, 2) })
				after := testing.AllocsPerRun(10, func() { result = fts109Union(idx, 1, 2) })
				t.Logf("allocations per union %.0f -> %.0f", before, after)
				if result.Count() == 0 || after >= before {
					t.Fatal("no allocation reduction")
				}
			}
		})
	}
	var empty *BitmapIndex[int]
	if fts109Union(empty, 1, 2).Count() != 0 {
		t.Fatal("nil index returned rows")
	}
}
