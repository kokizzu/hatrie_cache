package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestCHU13ReadTokens(t *testing.T) {
	idx := NewTokenPostingsIndexWithPhrases()
	for _, n := range []int{1, 2, 7, 8, 9, 16, 17, 129, 1025} {
		terms := make([]string, n)
		for i := range terms {
			terms[i] = []string{"k", "猫", "٣", "école", "a1"}[i%5]
		}
		idx.Upsert(0, strings.Join(terms, " "))
		terms[0] = "K"
		query := strings.Join(terms, "\xff-\u0301")
		for _, q := range []string{query, "!!" + query + "\xff", strings.ToUpper(query)} {
			if got := idx.MatchPhraseInto([]uint32{42}, q); !slices.Equal(got, []uint32{42, 0}) {
				t.Fatalf("%d terms returned %v", n, got)
			}
			count := 0
			if idx.VisitPhrase(q, func(row uint32) bool {
				count++
				return row != 0
			}) || count != 1 {
				t.Fatalf("%d terms failed early stop", n)
			}
		}
	}
	for _, q := range []string{"", "\xff", " \u0301--", strings.Repeat("!", 8192)} {
		if idx.MatchPhrase(q) != nil || !idx.VisitPhrase(q, func(uint32) bool { return false }) {
			t.Fatal("tokenless query matched")
		}
	}
}
