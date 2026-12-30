package hatDataStructure

import (
	"math"
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

// Select one subtest per fresh process. The allocation stack filter excludes
// fixture setup and the profile reader. Only the index stays live across GC.
func TestRankedQueryMemory(t *testing.T) {
	for _, tc := range fts113Queries {
		profileRankedQuery(t, "ranked", tc.name, tc.query, TokenPostingsRankOptions{Limit: tc.limit, K1: tc.k1})
	}
}

func TestReuseQueryMemory(t *testing.T) {
	profileRankedDestination(t, "reuse")
}

func TestShortQueryMemory(t *testing.T) {
	profileRankedDestination(t, "short")
}

// Profile only MatchRankedInto stacks while keeping caller storage live.
func profileRankedDestination(t *testing.T, kind string) {
	if os.Getenv(strings.ToUpper(kind)+"_PROFILE") != "query" {
		t.Skip("requires isolated query profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	name := runtime.FuncForPC(reflect.ValueOf((*TokenPostingsIndex).MatchRankedInto).Pointer()).Name()
	for _, tc := range fts113Queries {
		t.Run(tc.name, func(t *testing.T) {
			idx := fts112Index()
			opts := TokenPostingsRankOptions{Limit: tc.limit, K1: tc.k1}
			prefix := TokenPostingsRankedRow{Row: 37, Score: -1}
			want, err := chu48RankedExhaustiveReference(idx, []TokenPostingsRankedRow{prefix}, tc.query, opts)
			if err != nil {
				t.Fatal(err)
			}
			size := len(want)
			if kind == "short" && size > 1 {
				size--
			}
			backing := make([]TokenPostingsRankedRow, size+1)
			backing[0] = prefix
			backing[size].Score = math.Float64frombits(0x7ff8000000000001)
			ref := append([]TokenPostingsRankedRow(nil), backing...)
			want, err = chu48RankedExhaustiveReference(idx, ref[:1:size], tc.query, opts)
			if err != nil {
				t.Fatal(err)
			}
			dst := backing[:1:size]
			if before, _ := chU13UpdateBytes(t, name); before != 0 {
				t.Fatal("query already profiled", before)
			}
			for range 8 {
				got, err := idx.MatchRankedInto(dst, tc.query, opts)
				if err != nil || !sameCHU48RankedRows(got, want) || cap(got) != cap(want) ||
					(&got[0] == &dst[0]) != (&want[0] == &ref[0]) || !sameCHU48RankedRows(backing, ref) {
					t.Fatal("destination differs from reference", err)
				}
			}
			allocated, live := chU13UpdateBytes(t, name)
			runtime.KeepAlive(idx)
			runtime.KeepAlive(dst)
			t.Logf("%s-memory %s calls=8 allocated=%d live=%d", kind, tc.name, allocated, live)
		})
	}
}

func TestSingleQueryMemory(t *testing.T) {
	for _, tc := range fts112Queries {
		profileRankedQuery(t, "single", tc.name, tc.query, TokenPostingsRankOptions{Limit: tc.limit})
	}
}

func TestPositionsQueryMemory(t *testing.T) {
	for i, tc := range fts150Cases {
		profileRankedFixture(t, "positions", tc.name, TokenPostingsRankOptions{Limit: 10}, func(t *testing.T) (*TokenPostingsIndex, string) {
			return fts150Fixture(t, i)
		})
	}
}

func profileRankedQuery(t *testing.T, kind, cell, query string, opts TokenPostingsRankOptions) {
	profileRankedFixture(t, kind, cell, opts, func(*testing.T) (*TokenPostingsIndex, string) {
		return fts112Index(), query
	})
}

func profileRankedFixture(t *testing.T, kind, cell string, opts TokenPostingsRankOptions, fixture func(*testing.T) (*TokenPostingsIndex, string)) {
	if os.Getenv(strings.ToUpper(kind)+"_PROFILE") != "query" {
		t.Skip("requires isolated query profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	name := runtime.FuncForPC(reflect.ValueOf((*TokenPostingsIndex).MatchRankedInto).Pointer()).Name()
	t.Run(cell, func(t *testing.T) {
		idx, query := fixture(t)
		for range 8 {
			if _, err := idx.MatchRanked(query, opts); err != nil {
				t.Fatal(err)
			}
		}
		allocated, live := chU13UpdateBytes(t, name)
		if kind == "positions" {
			fts109AllocationSites(t, name, allocated)
		}
		runtime.KeepAlive(idx)
		t.Logf("%s-memory %s calls=8 allocated=%d live=%d", kind, cell, allocated, live)
	})
}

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
	t.Run("fullHeap", checkFullRankedHeap)
	t.Run("singleWinner", checkSingleRankedWinner)
	t.Run("levelBoundaries", checkRankedLevelBoundaries)
}

// The first 65 scores decrease, so each initial insertion rises to the
// root. The next 130 increase above every initial score, forcing repeated
// root repairs even when the last level has just one child.
func checkRankedLevelBoundaries(t *testing.T) {
	const width = 65
	const boundary = 1 << 16
	idx := NewRankedTokenPostingsIndex()
	for i := 3*width - 1; i >= 0; i-- {
		frequency := i + 1
		if i < width {
			frequency = width - i
		}
		idx.Upsert(uint32(boundary-width+i), strings.Repeat("x ", frequency)+strings.Repeat("y ", 3*width-frequency))
	}
	for _, k1 := range []float64{0, 2} {
		opts := TokenPostingsRankOptions{Limit: 3 * width, K1: k1}
		all, err := idx.MatchRanked("x", opts)
		if err != nil || len(all) != opts.Limit {
			t.Fatalf("K1=%g hits=%d error=%v", k1, len(all), err)
		}
		for rank, hit := range all {
			row := boundary + 2*width - 1 - rank
			if rank >= 2*width {
				row = boundary - width + rank - 2*width
			}
			if hit.Row != uint32(row) || !(hit.Score > 0) || (rank > 0 && !(hit.Score < all[rank-1].Score)) {
				t.Fatalf("K1=%g rank=%d expected row %d in strict order, got %v", k1, rank, row, hit)
			}
		}
		for _, limit := range []int{31, 32, 33, 63, 64, 65} {
			opts.Limit = limit
			got, err := idx.MatchRanked("x", opts)
			if err != nil || !sameCHU48RankedRows(got, all[:limit]) {
				t.Fatalf("K1=%g limit=%d incorrect winners, error=%v", k1, limit, err)
			}
			checkRankedDestination(t, idx, "x", opts)
		}
	}
}

// Keep lengths constant while each successive document beats the previous
// winner. The last document ties across a posting container boundary.
func checkSingleRankedWinner(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i := 256; i > 0; i-- {
		idx.Upsert(uint32(i), strings.Repeat("x ", i)+strings.Repeat("z ", 256-i))
	}
	idx.Upsert(math.MaxUint32, strings.Repeat("x ", 256))
	opts := TokenPostingsRankOptions{Limit: 1}
	all, err := idx.MatchRanked("x", TokenPostingsRankOptions{Limit: 257})
	if err != nil || len(all) != 257 || all[0].Row != 256 || all[1].Row != math.MaxUint32 ||
		all[0].Score != all[1].Score {
		t.Fatalf("expected tied leaders, got %d hits, error %v", len(all), err)
	}
	for i := 2; i < len(all); i++ {
		if all[i].Row != uint32(257-i) || all[i].Score >= all[i-1].Score {
			t.Fatalf("missing strict replacement at rank %d", i)
		}
	}
	for _, k1 := range []float64{0, 2, math.MaxFloat64} {
		opts.K1 = k1
		for _, q := range []string{"x", "x x z", "missing"} {
			checkFTS112(t, idx, q, opts)
			checkRankedDestination(t, idx, q, opts)
		}
		allocs := testing.AllocsPerRun(5, func() {
			if _, err := idx.MatchRanked("x", opts); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("FTS113 improving K1=%g allocs=%.0f", k1, allocs)
	}
}

// Exercise many levels of upward repair, then replace the root after the
// heap reaches its public limit. The five-row matrix never reaches the
// partitioning sort used for large results with unordered scores.
func checkFullRankedHeap(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	long := strings.Repeat("x ", 32)
	for i := uint32(0); i < MaxTokenPostingsRankLimit; i++ {
		text := "x"
		if i%4 == 3 {
			text = long
		}
		idx.Upsert(i, text)
		// Keep IDF between 0.5 and 1 so only repeated terms overflow.
		idx.Upsert(1<<16|i, "z")
	}
	idx.Upsert(math.MaxUint32, "x x")
	for _, k1 := range []float64{0, math.MaxFloat64} {
		opts := TokenPostingsRankOptions{Limit: MaxTokenPostingsRankLimit, K1: k1, B: 0.75}
		checkFTS112(t, idx, "x", opts)
		hits, err := idx.MatchRanked("x", opts)
		if err != nil || len(hits) != opts.Limit {
			t.Fatalf("K1=%g hits=%d error=%v", k1, len(hits), err)
		}
		var late, unordered bool
		for _, hit := range hits {
			if hit.Row == math.MaxUint32 {
				late = true
				if k1 == math.MaxFloat64 && !math.IsInf(hit.Score, 1) {
					t.Fatal("expected positive infinity for the final posting")
				}
			}
			unordered = unordered || math.IsNaN(hit.Score)
		}
		if !late || unordered != (k1 == math.MaxFloat64) {
			t.Fatalf("K1=%g late replacement=%t unordered=%t", k1, late, unordered)
		}
	}
}
