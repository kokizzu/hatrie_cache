package hatDataStructure

import (
	"math"
	"reflect"
	"runtime"
	"testing"
)

// TestSparseCapacity compares only the first container's uint16 payload.
// Full overlap minimizes ordinary growth. Smaller legal reservations
// cannot cost more than the largest one in the same size class table.
func TestSparseCapacity(t *testing.T) {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	classBytes := func(slots int) int {
		for _, class := range stats.BySize {
			if int(class.Size) >= slots*2 {
				return int(class.Size)
			}
		}
		t.Fatalf("missing allocation class for %d slots", slots)
		return 0
	}
	var c roaringBitmapContainer
	var grown, checked, worst, smallest, ties, regressions int
	for n := 1; n <= roaringBitmapArrayMaxSize; n++ {
		old := cap(c.values)
		if !c.add(uint16(n-1)) || len(c.values) != n {
			t.Fatal("unexpected growth at", n)
		}
		if slots := cap(c.values); slots != old {
			grown += classBytes(slots)
		}
		if n < 32 {
			continue
		}
		bound := min(n+n/2, roaringBitmapArrayMaxSize+1)
		reserved := classBytes(bound)
		delta := grown - reserved
		if checked == 0 || delta < smallest {
			worst, smallest = n, delta
		}
		if delta == 0 {
			ties++
		} else if delta < 0 {
			regressions++
		}
		if n == 32 || n == 512 || n == 2049 || n == roaringBitmapArrayMaxSize {
			t.Logf("capacity n=%d grown=%d bound=%d reserved=%d", n, grown, bound, reserved)
		}
		checked++
	}
	t.Logf("capacity checked=%d worst=%d margin=%d ties=%d regressions=%d", checked, worst, smallest, ties, regressions)
}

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

type sparsePairCase struct {
	name                  string
	first, second, shared int
}

var sparsePairCases = []sparsePairCase{
	{"small", 32, 16, 0}, {"oneOver", 32, 17, 0},
	{"shared", 32, 16, 16}, {"partial", 32, 16, 8},
	{"remote", 32, 16, 0}, {"middle", 512, 256, 0},
	{"big", 2049, 1024, 0}, {"denseTail", 32, 4097, 0},
}

func (tc sparsePairCase) fixture(t testing.TB) (*TokenPostingsIndex, string) {
	idx := NewRankedTokenPostingsIndex()
	for row := range 8192 {
		id := uint32(row)
		word := "unrelated"
		switch {
		case row < tc.shared:
			word = "alpha beta"
		case row < tc.first:
			word = "alpha"
		case row < tc.first+tc.second-tc.shared:
			word = "beta"
			if tc.name == "remote" {
				id = math.MaxUint32 - uint32(row-tc.first)
			}
		}
		idx.Upsert(id, word)
	}
	if len(idx.rows) != 8192 || idx.postings[idx.termIDs["alpha"]].Count() != uint64(tc.first) ||
		idx.postings[idx.termIDs["beta"]].Count() != uint64(tc.second) {
		t.Fatal("unexpected sparse pair fixture")
	}
	return idx, "alpha beta"
}

func TestFTS150SparsePair(t *testing.T) {
	for _, tc := range sparsePairCases {
		t.Run(tc.name, func(t *testing.T) {
			idx, query := tc.fixture(t)
			a, b := idx.postings[idx.termIDs["alpha"]], idx.postings[idx.termIDs["beta"]]
			left, right := a.Snapshot(), b.Snapshot()
			for _, q := range []string{query, "beta alpha", "alpha beta alpha missing"} {
				checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: 10})
				checkFTS112(t, idx, q, TokenPostingsRankOptions{Limit: len(idx.rows)})
			}
			if !reflect.DeepEqual(left, a.Snapshot()) || !reflect.DeepEqual(right, b.Snapshot()) {
				t.Fatal("pair query mutated source postings")
			}
		})
	}
}

func TestPairQueryMemory(t *testing.T) {
	for _, tc := range sparsePairCases {
		profileRankedFixture(t, "pair", tc.name, TokenPostingsRankOptions{Limit: 10}, func(t *testing.T) (*TokenPostingsIndex, string) {
			return tc.fixture(t)
		})
	}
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

func pairSchedule() []sparseBenchmarkCase {
	var cases []sparseBenchmarkCase
	for _, tc := range sparsePairCases {
		cases = append(cases, sparseBenchmarkCase{tc.name, tc.fixture})
	}
	return append(cases, sparseSchedule()...)
}

func BenchmarkFTS150PairSchedule(b *testing.B) {
	benchmarkSparseCases(b, pairSchedule())
}

func BenchmarkFTS150SparseSchedule(b *testing.B) {
	benchmarkSparseCases(b, sparseSchedule())
}

func benchmarkSparseCases(b *testing.B, cases []sparseBenchmarkCase) {
	for _, tc := range cases {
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

func TestFTS150PairSchedule(t *testing.T) {
	want := []string{"small", "oneOver", "shared", "partial", "remote", "middle", "big", "denseTail"}
	for _, tc := range sparseSchedule() {
		want = append(want, tc.name)
	}
	var got []string
	for _, tc := range pairSchedule() {
		got = append(got, tc.name)
		t.Run(tc.name, func(t *testing.T) {
			idx, query := tc.fixture(t)
			checkFTS112(t, idx, query, TokenPostingsRankOptions{Limit: 10})
		})
	}
	if len(got) != 38 || !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected pair schedule %v", got)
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
