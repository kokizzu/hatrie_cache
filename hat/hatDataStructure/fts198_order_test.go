package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestFTS198PhraseOrder(t *testing.T) {
	index := NewTokenPostingsIndexWithPhrases()
	// Seed a different ID order, then make a slot available for reuse.
	index.Upsert(1, "猫")
	index.Upsert(2, "old")
	index.Delete(2)
	vocabulary := []string{"a", "b", "猫"}
	var documents, reusable, lengthOnly int
	for length, count := 1, 3; length <= 5; length, count = length+1, count*3 {
		for code := range count {
			words := make([]string, length)
			for n, i := code, 0; i < length; i, n = i+1, n/3 {
				words[i] = vocabulary[n%3]
			}
			text := strings.Join(words, " ")
			index.Upsert(3, text)
			unique := slices.Clone(words)
			slices.Sort(unique)
			unique = slices.Compact(unique)
			ids := index.rows[3]
			ordered := make([]uint32, length)
			for i, word := range words {
				id, ok := index.termIDs[word]
				if !ok {
					t.Fatalf("missing %q after %q", word, text)
				}
				ordered[i] = id
			}
			documents++
			if len(ids) == len(ordered) {
				lengthOnly++
			}
			if slices.Equal(ids, ordered) {
				reusable++
			}
			if slices.Equal(ids, ordered) != slices.Equal(words, unique) {
				t.Fatalf("unexpected ID reuse for %q: %v vs %v", text, ids, ordered)
			}
			if !slices.Equal(index.phrase.sequences[3], encodeTokenPhrase(ordered)) {
				t.Fatalf("stored phrase changed order for %q", text)
			}
			for _, first := range vocabulary {
				for _, second := range vocabulary {
					pair := first + " " + second
					want := strings.Contains(" "+text+" ", " "+pair+" ")
					if got := slices.Contains(index.MatchPhrase(pair), uint32(3)); got != want {
						t.Fatalf("MatchPhrase(%q) in %q = %t, want %t", pair, text, got, want)
					}
				}
			}
		}
	}
	if documents != 363 || reusable != 7 || lengthOnly != 15 {
		t.Fatalf("documents %d, reusable %d, equal lengths %d", documents, reusable, lengthOnly)
	}
}
