package hatDataStructure

import (
	"math"
	"reflect"
	"testing"
)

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
