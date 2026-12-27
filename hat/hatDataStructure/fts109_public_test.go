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
	fts109CheckCases(t, fts109Cases)
}

var fts109UnaryCases = []fts109Case{
	{"dense", 0, 0, 8192, 8192, []int{1}},
	{"sparse", 0, 0, 4096, 4096, []int{2}},
	{"multi", 64000, 0, 8192, 8192, []int{1}},
	{"maxRow", 0xffffefff, 0, 4097, 4097, []int{2}},
	{"retained", 0, 0, 4097, 4096, []int{1}},
	{"lateRetained", 64000, 0, 5633, 5632, []int{2}},
	{"tiny", 7, 0, 1, 1, []int{1}},
	{"pair", 0, 2048, 8192, 8192, []int{1, 2}},
}

func TestFTS109Unary(t *testing.T) {
	fts109CheckCases(t, fts109UnaryCases)
}

func fts109CheckCases(t *testing.T, cases []fts109Case) {
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := tc.build()
			before := idx.Info()
			for _, keys := range [][]int{tc.keys, {2, 1}, {1, 1}, {1, 3}, {1}, {3}, {}, {1, 2, 1}} {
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
				got.Remove(tc.start, tc.start+tc.offset, tc.start+tc.retain-1)
				if !idx.Contains(1, tc.start) || !idx.Contains(2, tc.start+tc.offset) || idx.Info() != before ||
					!idx.Contains(1, tc.start+tc.retain-1) || !idx.Contains(2, tc.start+tc.offset+tc.retain-1) {
					t.Fatalf("result aliases input for %v", keys)
				}
			}
			got := idx.Union(tc.keys...)
			saved := got.Snapshot()
			idx.Remove(1, tc.start)
			idx.Remove(2, tc.start+tc.offset)
			if !reflect.DeepEqual(got.Snapshot(), saved) {
				t.Fatal("operand mutation changed the result")
			}
		})
	}
}

var fts109Result RoaringBitmap

func BenchmarkFTS109Public(b *testing.B) {
	fts109BenchmarkCases(b, fts109Cases)
}

func BenchmarkFTS109Unary(b *testing.B) {
	fts109BenchmarkCases(b, fts109UnaryCases)
}

func fts109BenchmarkCases(b *testing.B, cases []fts109Case) {
	for _, tc := range cases {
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
