package hatDataStructure

import (
	"math"
	"strings"
	"testing"
)

// Vary the order of initial hits independently of insertion order. A long
// matching document can overflow the BM25 numerator, the denominator, or
// both depending on the other four lengths.
func TestFTS205InsertionOrder(t *testing.T) {
	texts := [...]string{"x", strings.Repeat("x ", 16), "x " + strings.Repeat("y ", 31)}
	rows := [...]uint32{0, 1, 65535, 65536, math.MaxUint32}
	var sawMixedNaN, sawInf, sawFiltered bool
	for pattern := range 243 { // All 3^5 assignments in ascending posting order.
		idx := NewRankedTokenPostingsIndex()
		code := pattern
		for i := len(rows) - 1; i >= 0; i-- {
			idx.Upsert(rows[i], texts[code%len(texts)])
			code /= len(texts)
		}
		for _, k1 := range []float64{0, 2, math.MaxFloat64} {
			opts := TokenPostingsRankOptions{K1: k1, B: 1}
			for limit := 1; limit <= len(rows)+1; limit++ {
				opts.Limit = limit
				checkFTS112(t, idx, "x", opts)
			}
			if k1 != math.MaxFloat64 {
				continue
			}
			hits, err := idx.MatchRanked("x", opts)
			if err != nil {
				t.Fatal(err)
			}
			sawFiltered = sawFiltered || len(hits) < len(rows)
			nans := 0
			for _, hit := range hits {
				if math.IsNaN(hit.Score) {
					nans++
				}
				sawInf = sawInf || math.IsInf(hit.Score, 1)
			}
			sawMixedNaN = sawMixedNaN || (nans >= 2 && nans < len(hits))
		}
	}
	if !sawMixedNaN || !sawInf || !sawFiltered {
		t.Fatalf("missing score coverage: multiple NaNs=%t +Inf=%t filtered=%t", sawMixedNaN, sawInf, sawFiltered)
	}
}
