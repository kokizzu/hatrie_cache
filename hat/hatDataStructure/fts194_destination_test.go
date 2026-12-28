package hatDataStructure

import (
	"math"
	"testing"
)

func TestFTS194Destination(t *testing.T) {
	t.Run("growth", checkRankedGrowth)
	idx := fts112Index()
	for _, tc := range fts113Queries {
		opts := TokenPostingsRankOptions{Limit: tc.limit, K1: tc.k1}
		checkRankedDestination(t, idx, tc.query, opts)
	}
	checkRankedDestination(t, idx, "common", TokenPostingsRankOptions{Limit: -1})
	checkRankedDestination(t, idx, "common", TokenPostingsRankOptions{Limit: 100, K1: math.MaxFloat64, B: 1})
	checkRankedDestination(t, NewTokenPostingsIndex(), "common", TokenPostingsRankOptions{})
	checkRankedDestination(t, nil, "common", TokenPostingsRankOptions{})
}

func checkRankedGrowth(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i := range 300 {
		idx.Upsert(uint32(i), "rank")
	}
	for _, limit := range []int{1, 253, 254, 255, 256, 257, 300, 301} {
		opts := TokenPostingsRankOptions{Limit: limit}
		checkRankedDestination(t, idx, "rank", opts)
		want, _ := chu48RankedExhaustiveReference(idx, nil, "rank", opts)
		got, err := idx.MatchRanked("rank", opts)
		if err != nil || cap(got) != cap(want) || !sameCHU48RankedRows(got, want) {
			t.Fatalf("fresh limit=%d cap=%d want=%d err=%v", limit, cap(got), cap(want), err)
		}
	}
	// Exercise the scorer's defensive zero-frequency skip. The posting
	// count now overstates the output, including when the real hits fit.
	for i := range 300 {
		idx.ranking.documents[uint32(i)].frequencies[0] = 0
		if i == 0 || i == 298 || i == 299 {
			checkRankedDestination(t, idx, "rank", TokenPostingsRankOptions{Limit: 300})
		}
	}
}

func checkRankedDestination(t *testing.T, idx *TokenPostingsIndex, query string, opts TokenPostingsRankOptions) {
	t.Helper()
	rows, _ := chu48RankedExhaustiveReference(idx, nil, query, opts)
	for _, spare := range []int{0, max(0, len(rows)-1), len(rows), len(rows) + 7} {
		backing := make([]TokenPostingsRankedRow, 2+spare+3)
		for i := range backing {
			backing[i] = TokenPostingsRankedRow{Row: uint32(i), Score: math.Float64frombits(0x7ff8000000000001 + uint64(i))}
		}
		ref := append([]TokenPostingsRankedRow(nil), backing...)
		want, wantErr := chu48RankedExhaustiveReference(idx, ref[:2:2+spare], query, opts)
		got, err := idx.MatchRankedInto(backing[:2:2+spare], query, opts)
		if err != wantErr || cap(got) != cap(want) || !sameCHU48RankedRows(got, want) ||
			!sameCHU48RankedRows(backing, ref) || (&got[0] == &backing[0]) != (&want[0] == &ref[0]) {
			t.Fatalf("query=%q limit=%d spare=%d destination or result mismatch", query, opts.Limit, spare)
		}
	}
}

func TestFTS194SuffixOrder(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i := range 257 {
		text := "blue"
		if i%3 == 0 {
			text += " green green"
		}
		if i%5 == 0 {
			text += " red"
		}
		idx.Upsert(math.MaxUint32-uint32(i*65537), text)
	}
	for _, limit := range []int{1, 2, 11, 12, 13, 63, 64, 65, 256, 257, 258} {
		for _, b := range []float64{0, math.SmallestNonzeroFloat64, 1} {
			opts := TokenPostingsRankOptions{Limit: limit, K1: DefaultTokenPostingsRankK1, B: b}
			checkRankedDestination(t, idx, "blue green green red", opts)
		}
	}
}

func TestFTS194LocalBuffer(t *testing.T) {
	idx := fts112Index()
	opts := TokenPostingsRankOptions{Limit: 10}
	for _, q := range []string{"rare", "missing"} {
		var reusable [128]TokenPostingsRankedRow
		warm := testing.AllocsPerRun(5, func() {
			if _, err := idx.MatchRankedInto(reusable[:0], q, opts); err != nil {
				t.Fatal(err)
			}
		})
		local := testing.AllocsPerRun(5, func() {
			var buf [128]TokenPostingsRankedRow
			if _, err := idx.MatchRankedInto(buf[:0], q, opts); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("FTS113 %s reusable=%.0f local allocs=%.0f", q, warm, local)
		if local > warm {
			t.Errorf("%s caller-local destination allocated more: %.0f vs %.0f", q, local, warm)
		}
	}
}
