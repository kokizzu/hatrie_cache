package hatDataStructure

import "testing"

var rankedGroupCases = []struct {
	name, query string
	rows        int
}{
	{"distinctPair", "a dense b", 7168},
	{"seven", "dense a b c d e f g", 9728},
	{"sevenLate", "g f e d c b a dense", 9728},
}

func rankedGroupFixture() *TokenPostingsIndex {
	idx := NewRankedTokenPostingsIndex()
	const base = uint32(0xffff0000)
	for i := uint32(0); i < 6144; i++ {
		idx.Upsert(base|i, "dense")
	}
	idx.Upsert(base|1, "dense a b c d e f g")
	// Each sparse posting supplies one distinct row in each of 512
	// consecutive words. The last word includes the maximum row ID.
	for i := uint32(0); i < 512; i++ {
		for j, term := range []string{"a", "b", "c", "d", "e", "f", "g"} {
			idx.Upsert(base|((512+i)<<6)|uint32(57+j), term)
		}
	}
	return idx
}

func TestFTS147GroupPlan(t *testing.T) {
	TestFTS147CursorPlan(t)
	for _, tc := range rankedGroupCases {
		t.Run(tc.name, func(t *testing.T) {
			idx := rankedGroupFixture()
			full := TokenPostingsRankOptions{Limit: 10000}
			rows, err := idx.MatchRanked(tc.query, full)
			if err != nil || len(rows) != tc.rows {
				t.Fatalf("expected %d rows, got %d, %v", tc.rows, len(rows), err)
			}
			checkFTS112(t, idx, tc.query, full)
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, tc.query, opts)
			n := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS147 %s allocs=%.0f", tc.name, n)
		})
	}
}

func TestGroupQueryMemory(t *testing.T) {
	for _, tc := range rankedGroupCases {
		profileRankedFixture(t, "group", tc.name, TokenPostingsRankOptions{Limit: 10}, func(*testing.T) (*TokenPostingsIndex, string) {
			return rankedGroupFixture(), tc.query
		})
	}
}

func BenchmarkFTS147GroupPlan(b *testing.B) {
	BenchmarkFTS147CursorPlan(b)
	for _, tc := range rankedGroupCases {
		b.Run(tc.name, func(b *testing.B) {
			idx := rankedGroupFixture()
			opts := TokenPostingsRankOptions{Limit: 10}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
