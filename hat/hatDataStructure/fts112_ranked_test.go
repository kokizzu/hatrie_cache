package hatDataStructure

import (
	"math"
	"testing"
)

var fts112Queries = []struct {
	name, query string
	limit       int
}{
	{"dense", "common", 10},
	{"repeated", "Common common COMMON", 50},
	{"partial", "missing common absent", 1},
	{"sparse", "rare", 10},
	{"unicode", "CAFÉ", 20},
	{"multi", "common rare", 10},
	{"miss", "absent", 10},
	{"empty", "", 10},
	// FTS-207 ranked coverage controls. The original FTS-112 timing
	// schedule still selects only its eight named cases.
	{"lateCover", "café common", 10},
	{"uncovered", "rare café", 10},
}

func fts112Index() *TokenPostingsIndex {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i < 8192; i++ {
		text := "common"
		if i%3 == 0 {
			text += " common"
		}
		if i%128 == 0 {
			text += " rare café"
		}
		idx.Upsert(i, text)
	}
	idx.Upsert(1<<16, "common rare")
	idx.Upsert(math.MaxUint32, "common café")
	return idx
}

func checkFTS112(t *testing.T, idx *TokenPostingsIndex, q string, options TokenPostingsRankOptions) {
	t.Helper()
	for _, dst := range [][]TokenPostingsRankedRow{nil, make([]TokenPostingsRankedRow, 1, 64)} {
		if dst != nil {
			dst[0] = TokenPostingsRankedRow{Row: 37, Score: -1}
		}
		want, expected := chu48RankedExhaustiveReference(idx, cloneCHU48RankedDestination(dst), q, options)
		got, err := idx.MatchRankedInto(dst, q, options)
		if err != expected || (got == nil) != (want == nil) || !sameCHU48RankedRows(got, want) {
			t.Fatalf("%q limit %d: rows %d/%d errors %v/%v", q, options.Limit, len(got), len(want), err, expected)
		}
		if len(dst) > 0 && len(got) <= cap(dst) && &got[0] != &dst[0] {
			t.Fatal("lost reusable destination")
		}
	}
}

func TestFTS112Ranked(t *testing.T) {
	idx := fts112Index()
	for _, tc := range fts112Queries {
		t.Run(tc.name, func(t *testing.T) {
			opts := TokenPostingsRankOptions{Limit: tc.limit}
			checkFTS112(t, idx, tc.query, opts)
			allocs := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS112 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestFTS112Lifecycle(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	opts := TokenPostingsRankOptions{Limit: 2, K1: 2, B: 1}
	checkFTS112(t, nil, "common", opts)
	checkFTS112(t, NewTokenPostingsIndex(), "common", opts)
	checkFTS112(t, idx, "common", TokenPostingsRankOptions{Limit: -1})
	for _, text := range []string{"common", "rare", "common rare", "common common", ""} {
		idx.Upsert(1, text)
		idx.Upsert(2, "common")
		idx.Upsert(3, "common")
		for _, query := range []string{"rare common", "rare rare", "common"} {
			checkFTS112(t, idx, query, opts)
		}
		idx.Delete(1)
		checkFTS112(t, idx, "rare common", opts)
	}
	idx.Clear()
	checkFTS112(t, idx, "common", opts)
}

func TestFTS112Concurrent(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	idx.Upsert(1, "common")
	start := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		<-start
		for i := uint32(2); i < 502; i++ {
			idx.Upsert(i, "common common")
			idx.Delete(i)
		}
	}()
	close(start)
	for i := 0; i < 500; i++ {
		rows, err := idx.MatchRanked("common missing", TokenPostingsRankOptions{})
		if err != nil || len(rows) < 1 || len(rows) > 2 || (rows[0].Row != 1 && rows[len(rows)-1].Row != 1) {
			t.Errorf("unexpected concurrent result %v, %v", rows, err)
			break
		}
	}
	<-done
	checkFTS112(t, idx, "common", TokenPostingsRankOptions{})
}

func BenchmarkFTS112Ranked(b *testing.B) {
	idx := fts112Index()
	for _, tc := range fts112Queries {
		b.Run(tc.name, func(b *testing.B) {
			opts := TokenPostingsRankOptions{Limit: tc.limit}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
