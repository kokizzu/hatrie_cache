package hatDataStructure

import (
	"math"
	"testing"
)

func TestFTS207RankCoverage(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for row, text := range map[uint32]string{
		1: "a common z", 65536: "common z", math.MaxUint32: "common common",
	} {
		idx.Upsert(row, text)
	}
	check := func() {
		for _, query := range []string{"a common", "common z", "a common common z", "a z", "common absent"} {
			for _, k1 := range []float64{0, 2, math.MaxFloat64} {
				checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: 2, K1: k1, B: 1})
			}
		}
	}
	check()
	// Break coverage with a row that must still be scored, then restore it.
	idx.Upsert(0, "a a z")
	check()
	idx.Upsert(0, "common a")
	check()
	idx.Delete(1)
	check()
	idx.Clear()
	idx.Upsert(2, "z a")
	idx.Upsert(7, "z a common")
	check()
}

func TestFTS207RankConcurrent(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	idx.Upsert(1, "common rare")
	idx.Upsert(2, "common")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 500 {
			idx.Upsert(2, "rare")
			idx.Upsert(2, "common")
		}
	}()
	for range 500 {
		rows, err := idx.MatchRanked("common rare", TokenPostingsRankOptions{})
		if err != nil || len(rows) != 2 || rows[0].Row == rows[1].Row || rows[0].Row+rows[1].Row != 3 {
			<-done
			t.Fatalf("lost ranked union: %v, %v", rows, err)
		}
	}
	<-done
}
