package hatDataStructure

import "testing"

var rankedCursorCases = []struct{ name, query string }{
	{"sparseFirst", "rare a"},
	{"sparseLast", "a rare"},
	{"twoSparse", "a rare few"},
}

func rankedCursorFixture() *TokenPostingsIndex {
	idx := rankedWordFixture("mixed")
	// Row 1 already matches only rare in the two-term queries. Add
	// sparse hits at a word boundary and at the last bit of the key.
	idx.Upsert(63, "rare")
	idx.Upsert(64, "a rare")
	idx.Upsert(65535, "rare")
	return idx
}

func TestFTS147CursorPlan(t *testing.T) {
	TestFTS147Ranked(t)
	for _, tc := range rankedCursorCases {
		t.Run(tc.name, func(t *testing.T) {
			idx := rankedCursorFixture()
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, tc.query, opts)
			all, err := idx.MatchRanked(tc.query, TokenPostingsRankOptions{Limit: 10000})
			if err != nil || len(all) != 8195 {
				t.Fatalf("expected 8192 dense hits plus three sparse-only hits, got %d, %v", len(all), err)
			}
			checkFTS112(t, idx, tc.query, TokenPostingsRankOptions{Limit: 10000})
			n := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS147 %s allocs=%.0f", tc.name, n)
		})
	}
}

func TestCursorQueryMemory(t *testing.T) {
	for _, tc := range rankedCursorCases {
		profileRankedFixture(t, "cursor", tc.name, TokenPostingsRankOptions{Limit: 10}, func(*testing.T) (*TokenPostingsIndex, string) {
			return rankedCursorFixture(), tc.query
		})
	}
}

func BenchmarkFTS147CursorPlan(b *testing.B) {
	BenchmarkFTS147Ranked(b)
	for _, tc := range rankedCursorCases {
		b.Run(tc.name, func(b *testing.B) {
			idx := rankedCursorFixture()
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
