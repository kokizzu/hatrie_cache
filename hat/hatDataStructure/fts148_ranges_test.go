package hatDataStructure

import (
	"math"
	"testing"
)

func TestFTS148Ranges(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i < 5000; i++ {
		idx.Upsert(i, "left left")
		idx.Upsert(math.MaxUint32-i, "right")
	}
	idx.Upsert(1<<16, "left")
	idx.Upsert(2<<16, "right")
	check := func() {
		for _, q := range []string{"left right", "right left left absent"} {
			for _, k := range []float64{0, math.MaxFloat64} {
				checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: 13, K1: k, B: 1})
			}
		}
	}
	check()
	// Equal high keys, then a shared row, then interleaved key ranges.
	idx.Upsert(1<<16|1, "right")
	check()
	idx.Upsert(1<<16, "left right")
	check()
	idx.Upsert(3<<16, "left")
	idx.Delete(1<<16 | 1)
	idx.Delete(1 << 16)
	check()
	idx.Delete(3 << 16)
	check()
}

var rankedRangeShapes = []string{"tiny", "mixed", "many"}

func rankedRangeFixture(t testing.TB, shape string) (*TokenPostingsIndex, string) {
	idx := NewRankedTokenPostingsIndex()
	switch shape {
	case "tiny":
		idx.Upsert(0, "left")
		idx.Upsert(math.MaxUint32, "right")
	case "mixed":
		for i := uint32(0); i < 5000; i++ {
			idx.Upsert(i, "left")
			idx.Upsert(math.MaxUint32-i, "right")
		}
		idx.Upsert(1<<16, "left")
		idx.Upsert(2<<16, "right")
	case "many":
		for i := uint32(0); i < 128; i++ {
			idx.Upsert(i<<16, "left")
			idx.Upsert(math.MaxUint32-i<<16, "right")
		}
	default:
		t.Fatal(shape)
	}
	return idx, "right left"
}

func TestFTS148Shapes(t *testing.T) {
	for _, shape := range rankedRangeShapes {
		t.Run(shape, func(t *testing.T) {
			idx, q := rankedRangeFixture(t, shape)
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, q, opts)
			n := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(q, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS148 %s allocs=%.0f", shape, n)
		})
	}
}

// Reuse the two established suites under the same selector as the timing plan.
func TestFTS148Plan(t *testing.T) {
	TestFTS148Sparse(t)
	TestFTS148Shapes(t)
}

func BenchmarkFTS148Plan(b *testing.B) {
	BenchmarkFTS148Sparse(b)
	for _, shape := range rankedRangeShapes {
		b.Run(shape, func(b *testing.B) {
			idx, q := rankedRangeFixture(b, shape)
			opts := TokenPostingsRankOptions{Limit: 10}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.MatchRanked(q, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRangesQueryMemory(t *testing.T) {
	for _, shape := range rankedRangeShapes {
		profileRankedFixture(t, "ranges", shape, TokenPostingsRankOptions{Limit: 10}, func(t *testing.T) (*TokenPostingsIndex, string) {
			return rankedRangeFixture(t, shape)
		})
	}
	for _, tc := range fts148Cases {
		profileRankedFixture(t, "ranges", tc.name, TokenPostingsRankOptions{Limit: 10}, func(*testing.T) (*TokenPostingsIndex, string) {
			return fts148Index(), tc.query
		})
	}
}
