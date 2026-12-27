package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

// Compare the phrase update path with the ordinary ordered tokenizer.
// Phrase order and multiplicity must survive sorting the distinct terms.
func TestCHU13PackedBoundaries(t *testing.T) {
	index := NewTokenPostingsIndexWithPhrases()
	for id := range uint32(150) {
		index.Upsert(id+1, string(rune('一'+id)))
	}
	check := func(text string) {
		t.Helper()
		words := tokenPostingsOrderedTokens(text)
		index.Upsert(0, text)
		got, present := index.phrase.sequences[0]
		if len(words) == 0 {
			if _, exists := index.rows[0]; exists || present {
				t.Fatalf("retained empty row for %q", text)
			}
			return
		}
		if !present {
			t.Fatalf("missing sequence for %q", text)
		}
		ids := make([]uint32, len(words))
		for i, w := range words {
			var ok bool
			ids[i], ok = index.termIDs[w]
			if !ok {
				t.Fatalf("lost token %q", w)
			}
		}
		if !slices.Equal(got, encodeTokenPhrase(ids)) {
			t.Fatalf("wrong phrase bytes for %q", text)
		}
		distinct := slices.Clone(words)
		slices.Sort(distinct)
		distinct = slices.Compact(distinct)
		if len(index.rows[0]) != len(distinct) {
			t.Fatal("wrong membership count")
		}
		for i, w := range distinct {
			if index.rows[0][i] != index.termIDs[w] {
				t.Fatalf("misordered membership for %q", text)
			}
		}
	}
	for _, n := range []int{1, 4, 7, 8, 9, 15, 16, 17, 63, 128, 1025} {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = []string{"猫", "ÉTÉ", "K", "a", "٣", "A"}[i%6]
		}
		check(strings.Join(parts, "\xff_²\u0301"))
		check(strings.Repeat("FOX ", n))
		check("!!!\xff")
		check("")
	}
}
