package hatDataStructure

import (
	"container/heap"
	"math"
	"sort"
	"strings"
	"testing"
)

// Isolate the final ordering step by reconstructing the same underfilled
// heap from public scores in ascending posting order. No scores are evicted.
func TestFTS201QueueOrder(t *testing.T) {
	t.Run("customK1", func(t *testing.T) {
		idx := NewRankedTokenPostingsIndex()
		for i := 128; i >= 0; i-- {
			idx.Upsert(uint32(65500+i), strings.Repeat("x ", 1+i%7)+strings.Repeat("y ", i%5))
		}
		idx.Upsert(math.MaxUint32, "x x x x x x x y")
		const bound = float64(math.MaxUint32)
		for _, k1 := range []float64{
			math.SmallestNonzeroFloat64, 2, math.Nextafter(bound, 0),
			bound, math.Nextafter(bound, math.Inf(1)), math.MaxFloat64,
		} {
			for _, b := range []float64{math.SmallestNonzeroFloat64, 0.5, 1} {
				for _, limit := range []int{1, 13, 129, 130, 131} {
					opts := TokenPostingsRankOptions{Limit: limit, K1: k1, B: b}
					for _, query := range []string{"x", "y y x", "missing"} {
						checkFTS112(t, idx, query, opts)
					}
				}
			}
		}
	})
	idx := NewRankedTokenPostingsIndex()
	for row, text := range []string{"x", "x", strings.Repeat("x ", 16), "x"} {
		idx.Upsert(uint32(row+1), text)
	}
	for _, k1 := range []float64{0, math.MaxFloat64} {
		opts := TokenPostingsRankOptions{Limit: 5, K1: k1, B: 1}
		want, err := idx.MatchRanked("x", opts)
		if err != nil || len(want) != 4 {
			t.Fatalf("unexpected public result %v, %v", want, err)
		}
		input := append([]TokenPostingsRankedRow(nil), want...)
		sort.Slice(input, func(i, j int) bool { return input[i].Row < input[j].Row })
		top := rankedTokenPostingsHeap{}
		for _, hit := range input {
			heap.Push(&top, hit)
		}
		drained := make([]TokenPostingsRankedRow, len(top))
		for i := len(drained) - 1; i >= 0; i-- {
			drained[i] = heap.Pop(&top).(TokenPostingsRankedRow)
		}
		frozen, err := chu48RankedExhaustiveReference(idx, nil, "x", opts)
		if err != nil || !sameCHU48RankedRows(want, frozen) {
			t.Fatalf("public %v, frozen %v, %v", want, frozen, err)
		}
		// Both shortcuts work for the default fixture. A finite, valid
		// extreme K1 produces an unordered score and breaks both.
		extreme := k1 == math.MaxFloat64
		if math.IsNaN(input[2].Score) != extreme || sameCHU48RankedRows(drained, want) == extreme {
			t.Errorf("K1 %g: drain %v, public %v", k1, drained, want)
		}
		// A prefilled queue must admit every real hit over its worst marker.
		for _, hit := range input {
			admitted := rankedTokenPostingsBetter(hit, TokenPostingsRankedRow{Score: math.Inf(-1)})
			if admitted != !(extreme && hit.Row == 3) {
				t.Errorf("K1 %g: sentinel admission %t for %v", k1, admitted, hit)
			}
		}
	}
}
