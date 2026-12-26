package hatDataStructure

import (
	"math"
	"sort"
	"strings"
	"testing"
)

// A finite K1 can still produce Inf/Inf. With an unordered score,
// changing the order before sort can change the returned row IDs.
func TestFTS113Nonfinite(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for row, text := range []string{"x", "x", strings.Repeat("x ", 16), "x"} {
		idx.Upsert(uint32(row+1), text)
	}
	opts := TokenPostingsRankOptions{Limit: 5, K1: math.MaxFloat64, B: 1}
	checkFTS112(t, idx, "x", opts)
	want, err := chu48RankedExhaustiveReference(idx, nil, "x", opts)
	if err != nil || len(want) != 4 {
		t.Fatalf("expected four ranked rows, got %v, %v", want, err)
	}
	// Model filling an incomplete heap in ascending posting order.
	bulk := append([]TokenPostingsRankedRow(nil), want...)
	sort.Slice(bulk, func(i, j int) bool { return bulk[i].Row < bulk[j].Row })
	if !math.IsNaN(bulk[2].Score) {
		t.Fatal("fixture no longer generates an unordered score")
	}
	sort.Slice(bulk, func(i, j int) bool { return rankedTokenPostingsBetter(bulk[i], bulk[j]) })
	if sameCHU48RankedRows(bulk, want) {
		t.Fatal("fixture no longer distinguishes unguarded bulk initialization")
	}
	t.Logf("original %v, unguarded %v", want, bulk)
	for _, limit := range []int{1, 2, 3, 4, 5} {
		opts.Limit = limit
		checkFTS112(t, idx, "x", opts)
	}
}

var fts113Queries = []struct {
	name, query string
	limit       int
	k1          float64
}{
	{"large", "common", 4096, 0},
	{"all", "common rare", 10000, 0},
	{"exact", "rare", 65, 0},
	{"replace", "common", 100, 0},
	{"one", "common", 1, 0},
	{"repeated", "common common rare", 10, 0},
	{"custom", "common", 100, 2},
	{"miss", "missing", 100, 0},
}

func TestFTS113Heap(t *testing.T) {
	idx := fts112Index()
	for _, tc := range fts113Queries {
		t.Run(tc.name, func(t *testing.T) {
			opts := TokenPostingsRankOptions{Limit: tc.limit, K1: tc.k1}
			checkFTS112(t, idx, tc.query, opts)
			allocs := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS113 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkFTS113Heap(b *testing.B) {
	idx := fts112Index()
	for _, tc := range fts113Queries {
		b.Run(tc.name, func(b *testing.B) {
			opts := TokenPostingsRankOptions{Limit: tc.limit, K1: tc.k1}
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
