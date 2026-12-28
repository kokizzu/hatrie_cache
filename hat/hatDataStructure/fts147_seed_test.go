package hatDataStructure

import (
	"reflect"
	"testing"
)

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
