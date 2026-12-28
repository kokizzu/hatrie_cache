package hatDataStructure

import (
	"math"
	"reflect"
	"testing"
)

var rankedBlockCases = []struct {
	name, query string
	hits        int
}{
	{"overlap", "a b", 8196},
	{"insert", "a b c a", 8197},
	{"retained", "a b", 6148},
	{"mixed", "a b", 8197},
	{"single", "a missing", 8194},
	{"oneBlock", "a b", 4099},
}

func rankedBlockFixture(name string) *TokenPostingsIndex {
	idx := NewRankedTokenPostingsIndex()
	for i := uint32(0); i <= RoaringBitmapArrayMaxSize; i++ {
		idx.Upsert(i, "a")
		if name != "oneBlock" {
			idx.Upsert(0xffff0000|i, "a")
		}
	}
	idx.Upsert(0, "a b")
	idx.Upsert(65535, "b")
	idx.Upsert(math.MaxUint32, "b")
	idx.Upsert(1<<16, "c")
	if name == "retained" {
		for i := uint32(RoaringBitmapArrayMaxSize); i > RoaringBitmapArrayShrinkSize; i-- {
			idx.Delete(0xffff0000 | i)
		}
	}
	if name == "mixed" {
		idx.Upsert(2<<16, "a")
	}
	return idx
}

func TestFTS147Blocks(t *testing.T) {
	for _, tc := range rankedBlockCases {
		t.Run(tc.name, func(t *testing.T) {
			idx := rankedBlockFixture(tc.name)
			id := idx.termIDs["a"]
			before := idx.postings[id].Snapshot()
			if tc.name == "retained" && (before.Containers[1].Kind != roaringBitmapContainerKindBits ||
				before.Containers[1].Cardinality != RoaringBitmapArrayShrinkSize+1) {
				t.Fatal("expected retained dense container")
			}
			full := TokenPostingsRankOptions{Limit: MaxTokenPostingsRankLimit}
			checkFTS112(t, idx, tc.query, full)
			got, err := idx.MatchRanked(tc.query, full)
			if err != nil || len(got) != tc.hits {
				t.Fatalf("hits=%d want=%d error=%v", len(got), tc.hits, err)
			}
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, tc.query, opts)
			n := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(tc.query, opts); err != nil {
					t.Fatal(err)
				}
			})
			if !reflect.DeepEqual(before, idx.postings[id].Snapshot()) {
				t.Fatal("query changed the original posting")
			}
			t.Logf("FTS147 %s allocs=%.0f", tc.name, n)
		})
	}
}

func TestBlocksQueryMemory(t *testing.T) {
	for _, tc := range rankedBlockCases {
		profileRankedFixture(t, "blocks", tc.name, TokenPostingsRankOptions{Limit: 10}, func(*testing.T) (*TokenPostingsIndex, string) {
			return rankedBlockFixture(tc.name), tc.query
		})
	}
}

func BenchmarkFTS147Blocks(b *testing.B) {
	for _, tc := range rankedBlockCases {
		b.Run(tc.name, func(b *testing.B) {
			idx := rankedBlockFixture(tc.name)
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
