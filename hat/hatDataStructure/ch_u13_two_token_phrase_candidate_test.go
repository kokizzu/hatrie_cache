package hatDataStructure

import (
	"reflect"
	"strconv"
	"testing"
)

// chU13TwoTokenPhraseDirectPairCandidate models the preregistered query path
// without changing production. Pair postings contain exactly the rows where
// the two normalized terms occur contiguously.
func chU13TwoTokenPhraseDirectPairCandidate(index *TokenPostingsIndex, query string) []uint32 {
	return chU13TwoTokenPhraseDirectPairCandidateInto(index, nil, query)
}

func chU13TwoTokenPhraseDirectPairCandidateInto(index *TokenPostingsIndex, dst []uint32, query string) []uint32 {
	if index == nil || index.phrase == nil {
		return dst
	}
	tokens := tokenPostingsOrderedTokens(query)
	if len(tokens) != 2 {
		return index.MatchPhraseInto(dst, query)
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs, ok := index.lookupPhraseTermIDsLocked(tokens)
	if !ok {
		return dst
	}
	posting := index.phrase.postings[tokenPhrasePairKey(termIDs[0], termIDs[1])]
	return appendTokenPostingRows(dst, posting)
}

func chU13TwoTokenPhraseDirectPairCandidateVisit(index *TokenPostingsIndex, query string, visit func(uint32) bool) bool {
	if index == nil || visit == nil || index.phrase == nil {
		return true
	}
	tokens := tokenPostingsOrderedTokens(query)
	if len(tokens) != 2 {
		return index.VisitPhrase(query, visit)
	}

	index.mu.RLock()
	defer index.mu.RUnlock()
	termIDs, ok := index.lookupPhraseTermIDsLocked(tokens)
	if !ok {
		return true
	}
	posting := index.phrase.postings[tokenPhrasePairKey(termIDs[0], termIDs[1])]
	return visitTokenPostingRows(posting, visit)
}

func TestCHU13TwoTokenPhrasePostingCandidateParity(t *testing.T) {
	index := NewTokenPostingsIndexWithPhrases()
	for filler := 0; filler < 200; filler++ {
		index.Upsert(uint32(800_000+filler), "filler"+strconv.Itoa(filler))
	}

	const maxRow = ^uint32(0)
	index.Upsert(1, "Alpha, beta alpha beta")
	index.Upsert(0, "beta beta")
	index.Upsert(65_535, "alpha between beta")
	index.Upsert(65_536, "beta alpha")
	index.Upsert(70_000, "alpha beta beta")
	index.Upsert(maxRow, "prefix alpha beta suffix")

	queries := []string{
		"ALPHA, beta",
		"alpha beta",
		"beta alpha",
		"beta beta",
		"alpha between",
		"missing beta",
	}
	assertParity := func(stage string) {
		t.Helper()
		for _, query := range queries {
			want := index.MatchPhrase(query)
			got := chU13TwoTokenPhraseDirectPairCandidate(index, query)
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s direct rows for %q = %v, want %v", stage, query, got, want)
			}

			wantInto := index.MatchPhraseInto([]uint32{99}, query)
			gotInto := chU13TwoTokenPhraseDirectPairCandidateInto(index, []uint32{99}, query)
			if !reflect.DeepEqual(gotInto, wantInto) {
				t.Fatalf("%s direct rows into destination for %q = %v, want %v", stage, query, gotInto, wantInto)
			}

			var wantVisited, gotVisited []uint32
			wantCompleted := index.VisitPhrase(query, func(row uint32) bool {
				wantVisited = append(wantVisited, row)
				return len(wantVisited) < 2
			})
			gotCompleted := chU13TwoTokenPhraseDirectPairCandidateVisit(index, query, func(row uint32) bool {
				gotVisited = append(gotVisited, row)
				return len(gotVisited) < 2
			})
			if gotCompleted != wantCompleted || !reflect.DeepEqual(gotVisited, wantVisited) {
				t.Fatalf("%s direct visit for %q = (%v, %v), want (%v, %v)", stage, query, gotVisited, gotCompleted, wantVisited, wantCompleted)
			}
		}
	}

	assertParity("initial")
	if got, want := index.MatchPhrase("alpha beta"), []uint32{1, 70_000, maxRow}; !reflect.DeepEqual(got, want) {
		t.Fatalf("initial alpha beta rows = %v, want %v", got, want)
	}
	if got, want := index.MatchPhrase("beta beta"), []uint32{0, 70_000}; !reflect.DeepEqual(got, want) {
		t.Fatalf("initial beta beta rows = %v, want %v", got, want)
	}

	owned := chU13TwoTokenPhraseDirectPairCandidate(index, "alpha beta")
	owned[0] = 123
	if got, want := index.MatchPhrase("alpha beta"), []uint32{1, 70_000, maxRow}; !reflect.DeepEqual(got, want) {
		t.Fatalf("mutating returned rows changed index result: got %v, want %v", got, want)
	}

	index.Upsert(65_536, "alpha beta")
	index.Upsert(70_000, "beta alpha")
	assertParity("after updates")
	if !index.Delete(1) {
		t.Fatal("Delete(1) = false, want true")
	}
	index.Upsert(1, "alpha alpha")
	assertParity("after delete and term reuse")

	index.Clear()
	index.Upsert(42, "alpha beta")
	assertParity("after clear")
	if got, want := index.MatchPhrase("alpha beta"), []uint32{42}; !reflect.DeepEqual(got, want) {
		t.Fatalf("rows after Clear = %v, want %v", got, want)
	}
}
