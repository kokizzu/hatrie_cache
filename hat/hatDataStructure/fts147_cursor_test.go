package hatDataStructure

import (
	"math"
	"testing"
)

func TestFTS147Cursor(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	const high = uint32(0xffff0000)
	for i := uint32(0); i < 5000; i++ {
		idx.Upsert(high|i, "a b c d e f g h")
	}
	for _, low := range []uint32{0, 63, 64, 4999, 5000, 8191, 8192, 65534, 65535} {
		text := "rare"
		if low < 5000 {
			text += " a b c d e f g h"
		}
		idx.Upsert(high|low, text)
	}
	idx.Upsert(high|9000, "other")
	idx.Upsert(0, "low")
	for _, q := range []string{"rare a", "a rare rare", "a rare b", "rare a b c d e f g",
		"rare a b c d e f g h", "a rare other", "a low", "rare other"} {
		for _, k := range []float64{0, math.MaxFloat64} {
			checkRankedDestination(t, idx, q, TokenPostingsRankOptions{Limit: 5100, K1: k, B: 1})
		}
	}
	idx.Delete(math.MaxUint32)
	idx.Upsert(1, "rare")
	checkFTS112(t, idx, "a rare", TokenPostingsRankOptions{Limit: 5100})
}

func TestFTS147CursorConcurrent(t *testing.T) {
	idx := rankedWordFixture("mixed")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 50 {
			idx.Upsert(65535, "rare")
			idx.Delete(65535)
		}
	}()
	for range 20 {
		got, err := idx.MatchRanked("a rare", TokenPostingsRankOptions{Limit: 10000})
		if err != nil || len(got) < 8193 || len(got) > 8194 {
			<-done
			t.Fatalf("mixed result count %d, error %v", len(got), err)
		}
	}
	<-done
	checkFTS112(t, idx, "a rare", TokenPostingsRankOptions{Limit: 10000})
}
