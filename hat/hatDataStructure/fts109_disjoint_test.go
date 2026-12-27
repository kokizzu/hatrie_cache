package hatDataStructure

import (
	"reflect"
	"testing"
)

var fts109DisjointCases = []fts109MixedCase{
	{"splitMixed", 0, 8192, 65536, 2, false},
	{"splitDense", 0, 8192, 65536, 8192, true},
	{"splitSparse", 0, 4096, 65536, 4096, true},
	{"splitMulti", 64000, 8192, 196608, 4097, false},
	{"splitMax", 0, 2, 0xfffff000, 4096, true},
	{"retained", 0, 4096, 65536, 2, false},
	{"sharedKey", 0, 8192, 8190, 32, true},
	{"touching", 64000, 8192, 65536, 2, false},
}

func TestFTS109ZeroBuckets(t *testing.T) {
	// A zero index returns before hashing either key. An interface key
	// can contain a slice, which would panic even on a nil map lookup.
	var zero BitmapIndex[any]
	for _, idx := range []*BitmapIndex[any]{nil, &zero} {
		for _, keys := range [][2]any{{[]int{1}, "b"}, {"a", []int{2}}} {
			if got := idx.Union(keys[:]...); !reflect.DeepEqual(got, NewRoaringBitmap()) {
				t.Fatal("expected an empty union without hashing keys")
			}
		}
	}
}

func TestFTS109Disjoint(t *testing.T) {
	for _, tc := range fts109DisjointCases {
		t.Run(tc.name, func(t *testing.T) {
			idx, keys, want := tc.build()
			left, right := idx.buckets[1].Snapshot(), idx.buckets[2].Snapshot()
			for _, order := range [][]int{keys, {keys[1], keys[0]}} {
				got := idx.Union(order...)
				if got.Info() != want.Info() || !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) ||
					!reflect.DeepEqual(got.Values(), want.Values()) {
					t.Fatalf("union differs from row replay for %v", order)
				}
				got.Remove(tc.start, tc.second)
				got.Add(tc.start + 12345)
				if !reflect.DeepEqual(idx.buckets[1].Snapshot(), left) || !reflect.DeepEqual(idx.buckets[2].Snapshot(), right) {
					t.Fatal("result mutation changed an operand")
				}
			}
			n := testing.AllocsPerRun(32, func() { fts109Result = idx.Union(keys...) })
			t.Logf("disjoint-union %s allocs=%.0f", tc.name, n)
			got := idx.Union(keys...)
			idx.Remove(1, tc.start)
			idx.Remove(2, tc.second)
			if !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) {
				t.Fatal("operand mutation changed the result")
			}
		})
	}
}

func BenchmarkFTS109Disjoint(b *testing.B) {
	for _, tc := range fts109DisjointCases {
		b.Run(tc.name, func(b *testing.B) {
			idx, keys, _ := tc.build()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				fts109Result = idx.Union(keys...)
			}
		})
	}
}
