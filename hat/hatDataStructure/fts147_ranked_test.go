package hatDataStructure

import (
	"math"
	"testing"
)

func rankedWordFixture(name string) *TokenPostingsIndex {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i < 16384; i++ {
		row := i
		text := [...]string{"a b d e", "b c f g", "a c h d", "e f g h"}[i%4]
		if name == "overlap" {
			row = math.MaxUint32 - i
			text = "a b c"
		}
		if i < 3 {
			text += " rare few tiny"
		}
		if i == 0 {
			text += " split"
		}
		idx.Upsert(row, text)
	}
	if name == "multi" {
		idx.Upsert(1<<16, "split")
	}
	return idx
}

func TestFTS147Ranked(t *testing.T) {
	for _, tc := range fts147Cases {
		t.Run(tc.name, func(t *testing.T) {
			idx := rankedWordFixture(tc.name)
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, tc.query, opts)
			allocs := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS147 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func TestFTS147RankTransitions(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i <= RoaringBitmapArrayMaxSize; i++ {
		idx.Upsert(i, "a b c d e f g h i")
		idx.Upsert(math.MaxUint32-i, "z")
	}
	for _, q := range []string{"a b", "b a a", "a z", "a b c d e f g h i"} {
		checkRankedDestination(t, idx, q, TokenPostingsRankOptions{Limit: 13, K1: math.MaxFloat64, B: 1})
	}
	for i := uint32(RoaringBitmapArrayMaxSize); i >= RoaringBitmapArrayShrinkSize; i-- {
		idx.Delete(i)
		if i == RoaringBitmapArrayMaxSize || i <= RoaringBitmapArrayShrinkSize+1 {
			checkFTS112(t, idx, "a b", TokenPostingsRankOptions{Limit: 17})
		}
	}
}

func TestWordsQueryMemory(t *testing.T) {
	for _, tc := range fts147Cases {
		profileRankedFixture(t, "words", tc.name, TokenPostingsRankOptions{Limit: 10}, func(*testing.T) (*TokenPostingsIndex, string) {
			return rankedWordFixture(tc.name), tc.query
		})
	}
}

func BenchmarkFTS147Ranked(b *testing.B) {
	for _, tc := range fts147Cases {
		b.Run(tc.name, func(b *testing.B) {
			idx := rankedWordFixture(tc.name)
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
