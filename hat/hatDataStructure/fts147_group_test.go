package hatDataStructure

import (
	"math"
	"testing"
)

func TestFTS147Group(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	const base = uint32(0xffff0000)
	for i := uint32(0); i < 5000; i++ {
		idx.Upsert(base|i, "dense")
	}
	// Seven disjoint sparse tails, plus a hit shared by every term.
	idx.Upsert(base|1, "dense a b c d e f g")
	for i, row := range []uint32{8191, 8192, 8193, 16383, 16384, 65534, 65535} {
		idx.Upsert(base|row, string(rune('a'+i)))
	}
	for _, q := range []string{"dense a b c d e f g", "g f e d c b a dense", "b a dense g e f d c c"} {
		opts := TokenPostingsRankOptions{Limit: 5100}
		rows, err := idx.MatchRanked(q, opts)
		if err != nil || len(rows) != 5007 {
			t.Fatalf("expected 5007 distinct rows, got %d, %v", len(rows), err)
		}
		checkFTS112(t, idx, q, opts)
		opts.K1, opts.B = math.MaxFloat64, 1
		checkRankedDestination(t, idx, q, opts)
	}
	// Exercise the last sparse offset and promotion to a second dense input.
	for i := uint32(1); i <= RoaringBitmapArrayMaxSize; i++ {
		idx.Upsert(base|(20000+i), "tail")
	}
	for _, row := range []uint32{0, 25000, 25001} {
		if row != 0 {
			idx.Upsert(base|row, "tail")
		}
		checkFTS112(t, idx, "a tail dense g", TokenPostingsRankOptions{Limit: 10000})
	}
}
