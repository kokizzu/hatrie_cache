package hatDataStructure

import (
	"reflect"
	"testing"
)

type fts109MixedCase struct {
	name                      string
	start, keep, second, size uint32
	reverse                   bool
}

var fts109MixedCases = []fts109MixedCase{
	{"subset", 0, 8192, 32, 32, false},
	{"reverse", 0, 8192, 8190, 32, true},
	{"boundary", 0, 4097, 61440, 4096, false},
	{"maxRow", 0xffff0000, 4097, 0xfffffffe, 2, true},
	{"retained", 0, 4096, 63, 2, false},
	{"otherKey", 0, 8192, 65536, 2, false},
	{"twoDense", 0, 8192, 4096, 4097, false},
	{"crossing", 64000, 8192, 65535, 2, true},
}

func (tc fts109MixedCase) build() (*BitmapIndex[int], []int, RoaringBitmap) {
	idx := NewBitmapIndex[int]()
	want := NewRoaringBitmap()
	for i := uint32(0); i < tc.keep; i++ {
		idx.Add(1, tc.start+i)
		want.Add(tc.start + i)
	}
	if tc.name == "retained" {
		idx.Add(1, tc.keep)
		idx.Remove(1, tc.keep)
	}
	for i := uint32(0); i < tc.size; i++ {
		idx.Add(2, tc.second+i)
		want.Add(tc.second + i)
	}
	keys := []int{1, 2}
	if tc.reverse {
		keys[0], keys[1] = keys[1], keys[0]
	}
	return idx, keys, want
}

func TestFTS109Mixed(t *testing.T) {
	for _, tc := range fts109MixedCases {
		t.Run(tc.name, func(t *testing.T) {
			idx, keys, want := tc.build()
			a, b := idx.buckets[1].Snapshot(), idx.buckets[2].Snapshot()
			for _, order := range [][]int{keys, {keys[1], keys[0]}} {
				got := idx.Union(order...)
				if got.Info() != want.Info() || !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) ||
					!reflect.DeepEqual(got.Values(), want.Values()) {
					t.Fatalf("different union for %v", order)
				}
				got.Remove(tc.start, tc.second)
				got.Add(tc.start + 12345)
				if !reflect.DeepEqual(a, idx.buckets[1].Snapshot()) || !reflect.DeepEqual(b, idx.buckets[2].Snapshot()) {
					t.Fatal("union changed an input")
				}
			}
			if tc.name == "otherKey" && fts109AuditBatch(t, idx, keys) {
				return
			}
			n := testing.AllocsPerRun(5, func() { fts109Result = idx.Union(keys...) })
			t.Logf("mixed-union %s allocs=%.0f", tc.name, n)
		})
	}
}

func BenchmarkFTS109Mixed(b *testing.B) {
	for _, tc := range fts109MixedCases {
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
