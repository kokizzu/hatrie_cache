package hatDataStructure

import (
	"math"
	"reflect"
	"testing"
)

var sparseGrowthCases = []struct {
	name         string
	first, total int
}{
	{"below", 31, 48}, {"fit", 32, 48}, {"over", 32, 49},
	{"double", 32, 64}, {"skew", 32, 2048}, {"odd", 65, 98},
	{"middleFit", 512, 768}, {"middleOver", 512, 769},
	{"largeFit", 2049, 3073}, {"largeOver", 2049, 3074},
	{"lastSparse", 2048, 4096}, {"promote", 2048, 4097},
	{"capped", 3072, 4097}, {"denseFirst", 4097, 4098},
}

func sparseGrowthFixture(first, total int) (*TokenPostingsIndex, string) {
	idx := NewRankedTokenPostingsIndex()
	for row := range total {
		word := "beta"
		if row < first {
			word = "alpha"
		}
		idx.Upsert(uint32(row), word)
	}
	return idx, "alpha beta"
}

var sparseOverlapCases = []struct {
	name string
	rows int
}{
	{"overlap", 32}, {"paddingFit", 48}, {"paddingOver", 49},
	{"highKeys", 40}, {"replaced", 48}, {"deleted", 48},
}

func sparseOverlapFixture(t testing.TB, name string) (*TokenPostingsIndex, string) {
	idx := NewRankedTokenPostingsIndex()
	for row := range uint32(32) {
		word := "alpha"
		if row >= 16 {
			word = "alpha beta"
		}
		idx.Upsert(row, word)
	}
	if name == "overlap" {
		return idx, "alpha beta"
	}
	for row := range uint32(8) {
		switch name {
		case "highKeys":
			idx.Upsert(math.MaxUint32-row<<16, "beta")
		case "replaced":
			idx.Upsert(32+row, "alpha")
			idx.Upsert(32+row, "beta")
		default:
			idx.Upsert(32+row, "beta")
		}
	}
	if name != "highKeys" {
		for row := uint32(40); row < 48; row++ {
			idx.Upsert(row, "unrelated")
		}
	}
	if name == "paddingOver" {
		idx.Upsert(48, "unrelated")
	}
	if name == "deleted" {
		idx.Upsert(48, "alpha beta")
		if !idx.Delete(48) {
			t.Fatal("failed to delete extra row")
		}
	}
	return idx, "alpha beta"
}

func TestFTS150SparseGrowth(t *testing.T) {
	for _, tc := range sparseOverlapCases {
		t.Run(tc.name, func(t *testing.T) {
			idx, query := sparseOverlapFixture(t, tc.name)
			a, b := idx.postings[idx.termIDs["alpha"]], idx.postings[idx.termIDs["beta"]]
			left, right := a.Snapshot(), b.Snapshot()
			if len(idx.rows) != tc.rows || left.Cardinality != 32 || right.Cardinality != uint64(min(tc.rows, 40)-16) {
				t.Fatal("unexpected overlap fixture")
			}
			if tc.name == "highKeys" && len(b.containers) != 9 {
				t.Fatal("expected eight additional high keys")
			}
			for _, limit := range []int{10, tc.rows} {
				checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: limit})
			}
			if !reflect.DeepEqual(left, a.Snapshot()) || !reflect.DeepEqual(right, b.Snapshot()) {
				t.Fatal("query changed an overlapping posting")
			}
		})
	}
	for _, tc := range sparseGrowthCases {
		t.Run(tc.name, func(t *testing.T) {
			idx, query := sparseGrowthFixture(tc.first, tc.total)
			a, b := idx.termIDs["alpha"], idx.termIDs["beta"]
			left, right := idx.postings[a].Snapshot(), idx.postings[b].Snapshot()
			if left.Cardinality != uint64(tc.first) || right.Cardinality != uint64(tc.total-tc.first) {
				t.Fatal("unexpected disjoint posting sizes")
			}
			for _, limit := range []int{10, tc.total} {
				checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: limit})
			}
			if !reflect.DeepEqual(left, idx.postings[a].Snapshot()) || !reflect.DeepEqual(right, idx.postings[b].Snapshot()) {
				t.Fatal("query changed a source posting")
			}
		})
	}
}

type sparseBenchmarkCase struct {
	name    string
	fixture func(testing.TB) (*TokenPostingsIndex, string)
}

func sparseSchedule() []sparseBenchmarkCase {
	var cases []sparseBenchmarkCase
	for _, tc := range sparseGrowthCases {
		cases = append(cases, sparseBenchmarkCase{tc.name, func(testing.TB) (*TokenPostingsIndex, string) {
			return sparseGrowthFixture(tc.first, tc.total)
		}})
	}
	for _, tc := range sparseOverlapCases {
		cases = append(cases, sparseBenchmarkCase{tc.name, func(t testing.TB) (*TokenPostingsIndex, string) {
			return sparseOverlapFixture(t, tc.name)
		}})
	}
	for i, tc := range fts150Cases {
		cases = append(cases, sparseBenchmarkCase{tc.name, func(t testing.TB) (*TokenPostingsIndex, string) {
			return fts150Fixture(t, i)
		}})
	}
	return cases
}

func BenchmarkFTS150SparseSchedule(b *testing.B) {
	for _, tc := range sparseSchedule() {
		b.Run(tc.name, func(b *testing.B) {
			idx, query := tc.fixture(b)
			opts := TokenPostingsRankOptions{Limit: 10}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.MatchRanked(query, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestFTS150SparseSchedule(t *testing.T) {
	want := []string{
		"below", "fit", "over", "double", "skew", "odd", "middleFit", "middleOver",
		"largeFit", "largeOver", "lastSparse", "promote", "capped", "denseFirst",
		"overlap", "paddingFit", "paddingOver", "highKeys", "replaced", "deleted",
		"wide", "repeated", "boundary", "above", "large", "tiny", "single", "missing", "spread", "collision",
	}
	var got []string
	for _, tc := range sparseSchedule() {
		got = append(got, tc.name)
		t.Run(tc.name, func(t *testing.T) {
			idx, query := tc.fixture(t)
			checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: 10})
		})
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected sparse schedule %v", got)
	}
}

func TestGrowthQueryMemory(t *testing.T) {
	for _, tc := range sparseOverlapCases {
		profileRankedFixture(t, "growth", tc.name, TokenPostingsRankOptions{Limit: 10}, func(t *testing.T) (*TokenPostingsIndex, string) {
			return sparseOverlapFixture(t, tc.name)
		})
	}
	for _, tc := range sparseGrowthCases {
		profileRankedFixture(t, "growth", tc.name, TokenPostingsRankOptions{Limit: 10}, func(*testing.T) (*TokenPostingsIndex, string) {
			return sparseGrowthFixture(tc.first, tc.total)
		})
	}
}

func TestFTS150SparseSeedOwnership(t *testing.T) {
	for _, size := range []int{31, 32, 2049, 4095, 4096, 4097} {
		idx := NewRankedTokenPostingsIndex()
		for row := 1; row <= size; row++ {
			idx.Upsert(uint32(row), "alpha common")
		}
		// Inserting a smaller value shifts the original array. At 4096
		// values the union also promotes and clears its private slice.
		idx.Upsert(0, "beta common")
		idx.Upsert(65536, "gamma")
		idx.Upsert(math.MaxUint32, "gamma")
		seed := idx.postings[idx.termIDs["alpha"]]
		if len(seed.containers) != 1 || seed.containers[0].isBitmap() != (size > RoaringBitmapArrayMaxSize) {
			t.Fatalf("unexpected seed layout at size %d", size)
		}
		before := make([]RoaringBitmapSnapshot, len(idx.postings))
		for id, posting := range idx.postings {
			before[id] = posting.Snapshot()
		}
		for _, query := range []string{"alpha beta", "alpha beta gamma", "alpha common", "alpha", "gamma"} {
			checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: 10})
			checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: size + 4, K1: 2})
			for id, posting := range idx.postings {
				if !reflect.DeepEqual(posting.Snapshot(), before[id]) {
					t.Fatalf("%q mutated posting %d at size %d", query, id, size)
				}
			}
		}
	}
}

func TestFTS147SeedAfterSparse(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i <= RoaringBitmapArrayMaxSize; i++ {
		idx.Upsert(i, "middle")
	}
	idx.Upsert(0, "alpha middle omega")
	idx.Upsert(65535, "alpha")
	idx.Upsert(1<<16, "beta")
	idx.Upsert(math.MaxUint32, "omega")
	check := func(count int, dense bool) {
		t.Helper()
		posting := idx.postings[idx.termIDs["middle"]]
		if posting.Count() != uint64(count) || len(posting.containers) != 1 || (posting.containers[0].bits != nil) != dense {
			t.Fatal("unexpected posting at", count)
		}
		before := posting.Snapshot()
		for _, query := range []string{"alpha middle", "omega middle middle alpha", "missing middle omega", "beta middle", "alpha beta middle"} {
			checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: count + 2})
			checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: 10, K1: math.MaxFloat64, B: 1})
		}
		if !reflect.DeepEqual(before, idx.postings[idx.termIDs["middle"]].Snapshot()) {
			t.Fatal("query changed the dense or demoted posting")
		}
	}
	check(RoaringBitmapArrayMaxSize+1, true)
	for i := RoaringBitmapArrayMaxSize; i > RoaringBitmapArrayShrinkSize; i-- {
		idx.Delete(uint32(i))
	}
	check(RoaringBitmapArrayShrinkSize+1, true)
	idx.Delete(RoaringBitmapArrayShrinkSize)
	check(RoaringBitmapArrayShrinkSize, false)
}

func TestFTS147SeedOwnership(t *testing.T) {
	idx := rankedWordFixture("multi")
	snapshot := func() []RoaringBitmapSnapshot {
		out := make([]RoaringBitmapSnapshot, len(idx.postings))
		for id, posting := range idx.postings {
			out[id] = posting.Snapshot()
		}
		return out
	}
	seed := idx.postings[idx.termIDs["a"]]
	if len(seed.containers) != 1 || seed.containers[0].bits == nil {
		t.Fatal("expected one dense seed container")
	}
	before := snapshot()
	for _, query := range []string{"a b", "a b split", "a b c d e f g h", "a", "rare few"} {
		checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: 10})
		if !reflect.DeepEqual(snapshot(), before) {
			t.Fatalf("query %q mutated a posting", query)
		}
	}
}
