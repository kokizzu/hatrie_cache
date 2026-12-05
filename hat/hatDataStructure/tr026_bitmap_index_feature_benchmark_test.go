package hatDataStructure

import "testing"

var tr026BitmapIndexVisitSink uint64
var tr026BitmapIndexBuildSink *BitmapIndex[uint8]
var tr026BitmapIndexIntersectSink uint64

func BenchmarkTR026BitmapVisit(b *testing.B) {
	values := tr026BitmapIndexBenchmarkValues()
	index := NewBitmapIndex[uint8]()
	for row, value := range values {
		if !index.Add(value, uint32(row)) {
			b.Fatalf("duplicate benchmark membership at row %d", row)
		}
	}
	needle := uint8(7)
	b.SetBytes(int64(len(values)))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var matches uint64
		if !index.Visit(needle, func(uint32) bool {
			matches++
			return true
		}) {
			b.Fatal("bitmap visit stopped unexpectedly")
		}
		tr026BitmapIndexVisitSink = matches
	}
}

func BenchmarkTR026BitmapBuild(b *testing.B) {
	values := tr026BitmapIndexBenchmarkValues()
	probe := NewBitmapIndex[uint8]()
	for row, value := range values {
		probe.Add(value, uint32(row))
	}
	b.SetBytes(int64(len(values)))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		index := NewBitmapIndex[uint8]()
		for row, value := range values {
			index.Add(value, uint32(row))
		}
		tr026BitmapIndexBuildSink = index
	}
	b.StopTimer()
	b.ReportMetric(float64(probe.Info().EncodedBytes), "bitmap-bytes")
}

func BenchmarkTR026BitmapIndexIntersect(b *testing.B) {
	index := NewBitmapIndex[uint8]()
	for row := uint32(0); row < tr026BitmapIndexBenchmarkRows; row++ {
		index.Add(0, row)
		if row%2 == 0 {
			index.Add(1, row)
		}
		if row%10 == 0 {
			index.Add(2, row)
		}
		if row%100 == 0 {
			index.Add(3, row)
		}
	}
	cases := []struct {
		name     string
		keys     []uint8
		wantRows uint64
	}{
		{name: "single_key", keys: []uint8{3}, wantRows: 1_000},
		{name: "two_keys", keys: []uint8{0, 3}, wantRows: 1_000},
		{name: "four_dense_first", keys: []uint8{0, 1, 2, 3}, wantRows: 1_000},
		{name: "four_rare_first", keys: []uint8{3, 2, 1, 0}, wantRows: 1_000},
	}
	for _, test := range cases {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				matches := index.Intersect(test.keys...).Count()
				if uint64(matches) != test.wantRows {
					b.Fatalf("Intersect(%v) matched %d rows, want %d", test.keys, matches, test.wantRows)
				}
				tr026BitmapIndexIntersectSink = uint64(matches)
			}
		})
	}
}
