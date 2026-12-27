package hatDataStructure

import (
	"slices"
	"testing"
)

func TestCHU13ResultStorage(t *testing.T) {
	idx, want := edgeCorpus(t)
	const query = "quick brown fox"
	fresh := idx.MatchPhrase(query)
	if !slices.Equal(fresh, want) || cap(fresh) != 12000 {
		t.Fatalf("fresh len=%d cap=%d", len(fresh), cap(fresh))
	}
	// Each adjacent pair has 12000 rows, but only 8000 match in order.
	// Reserving only matches would overwrite the caller's spare slots.
	for _, capacity := range []int{1, 8001, 12000, 12001, 12002} {
		backing := make([]uint32, capacity)
		for i := range backing {
			backing[i] = ^uint32(0)
		}
		dst := backing[:1]
		got := idx.MatchPhraseInto(dst, query)
		if len(got) != 8001 || got[0] != ^uint32(0) || !slices.Equal(got[1:], want) ||
			cap(got) != max(capacity, 12001) || (&got[0] == &dst[0]) != (capacity >= 12001) {
			t.Fatalf("input cap=%d result len=%d cap=%d", capacity, len(got), cap(got))
		}
		start := 1
		if capacity >= 12001 {
			start = len(got)
		}
		for _, row := range backing[start:] {
			if row != ^uint32(0) {
				t.Fatalf("overwrote spare storage at capacity %d", capacity)
			}
		}
	}
	fresh[0] = 0
	if !slices.Equal(idx.MatchPhrase(query), want) {
		t.Fatal("caller mutation changed subsequent results")
	}
	// All pairs present but no matching sequence differs from a missing pair.
	idx = NewTokenPostingsIndexWithPhrases()
	idx.Upsert(0, "a b x b c")
	if got := idx.MatchPhrase("a b c"); got == nil || len(got) != 0 || cap(got) != 1 {
		t.Fatalf("filtered result %#v cap=%d", got, cap(got))
	}
	if got := idx.MatchPhrase("a c"); got != nil {
		t.Fatalf("missing pair result %#v", got)
	}
}
