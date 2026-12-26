package hatDataStructure

import (
	"reflect"
	"testing"
)

type fts109Case struct {
	name                        string
	start, offset, size, retain uint32
	keys                        []int
}

var fts109Cases = []fts109Case{
	{"overlap", 0, 2048, 8192, 8192, []int{1, 2}},
	{"disjoint", 0, 32768, 32768, 32768, []int{1, 2}},
	{"maxRow", 0xffffe000, 4095, 4097, 4097, []int{1, 2}},
	{"sameRows", 0, 0, 4097, 4097, []int{1, 2}},
	{"afterDelete", 0, 0, 4097, 4096, []int{1, 2}},
	{"sparse", 0, 1, 4096, 4096, []int{1, 2}},
	{"differentHigh", 0, 65536, 4097, 4097, []int{1, 2}},
	{"crossing", 64000, 2, 8192, 8192, []int{1, 2}},
	{"single", 0, 2048, 8192, 8192, []int{1}},
	{"missing", 0, 2048, 8192, 8192, []int{1, 3}},
	{"repeated", 0, 2048, 8192, 8192, []int{1, 1}},
	{"three", 0, 2048, 8192, 8192, []int{1, 2, 1}},
}

func (tc fts109Case) build() *BitmapIndex[int] {
	idx := NewBitmapIndex[int]()
	for i := uint32(0); i < tc.size; i++ {
		idx.Add(1, tc.start+i)
		idx.Add(2, tc.start+tc.offset+i)
	}
	for i := tc.retain; i < tc.size; i++ {
		idx.Remove(1, tc.start+i)
		idx.Remove(2, tc.start+tc.offset+i)
	}
	return idx
}

func TestFTS109Public(t *testing.T) {
	for _, tc := range fts109Cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := tc.build()
			before := idx.Info()
			for _, keys := range [][]int{tc.keys, {2, 1}, {1, 1}, {1, 3}, {1}, {}, {1, 2, 1}} {
				// Reconstruct directly from fixture rows, independent of Union.
				want := NewRoaringBitmap()
				for _, key := range keys {
					if key == 1 || key == 2 {
						for i := uint32(0); i < tc.retain; i++ {
							want.Add(tc.start + uint32(key-1)*tc.offset + i)
						}
					}
				}
				got := idx.Union(keys...)
				if got.Info() != want.Info() || !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) ||
					!reflect.DeepEqual(got.Values(), want.Values()) {
					t.Fatalf("public union %v differs from fixture", keys)
				}
				got.Remove(tc.start, tc.start+tc.offset)
				if !idx.Contains(1, tc.start) || !idx.Contains(2, tc.start+tc.offset) || idx.Info() != before {
					t.Fatalf("result aliases input for %v", keys)
				}
			}
		})
	}
}

var fts109Result RoaringBitmap

func BenchmarkFTS109Public(b *testing.B) {
	for _, tc := range fts109Cases {
		b.Run(tc.name, func(b *testing.B) {
			idx := tc.build()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				fts109Result = idx.Union(tc.keys...)
			}
		})
	}
}
