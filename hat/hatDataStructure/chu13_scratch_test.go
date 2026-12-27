package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestCHU13ScratchCorpus(t *testing.T) {
	docs := chU13BenchmarkDocuments()
	var equalLength, equalOrder int
	for _, doc := range docs {
		ordered := tokenPostingsOrderedTokens(doc.text)
		unique := tokenPostingsUniqueTokens(slices.Clone(ordered))
		if len(ordered) == len(unique) {
			equalLength++
		}
		if slices.Equal(ordered, unique) {
			equalOrder++
		}
	}
	if len(docs) != 20000 || equalLength != 12000 || equalOrder != 0 {
		t.Fatalf("review corpus: %d documents, %d equal lengths, %d equal sequences", len(docs), equalLength, equalOrder)
	}
}

var chU13ScratchCases = []struct {
	name, left, right string
}{
	{"eight", "quick brown fox jumps over the lazy dog", "quick red fox jumps over the lazy dog"},
	{"nine", "the quick brown fox jumps over the lazy dog", "quick brown brown fox jumps over the lazy dog"},
	{"sixteen", strings.Repeat("a b ", 7) + "a a", strings.Repeat("a b ", 8)},
	{"seventeen", strings.Repeat("a b ", 8) + "a", strings.Repeat("a b ", 8) + "b"},
	{"unchanged", "猫 猫 犬", "猫 猫 犬"},
	{"long", strings.Repeat("b a ", 64), strings.Repeat("a b ", 64)},
	{"base", "quick brown fox", "quick red fox"},
	{"ranked", "red red fox", "brown fox"},
}

func chU13ScratchRunner(tc int) (*TokenPostingsIndex, func()) {
	c := chU13ScratchCases[tc]
	var index *TokenPostingsIndex
	switch c.name {
	case "base":
		index = NewTokenPostingsIndex()
	case "ranked":
		index = NewRankedTokenPostingsIndex()
	default:
		index = NewTokenPostingsIndexWithPhrases()
	}
	index.Upsert(1, c.left)
	return index, func() {
		index.Upsert(1, c.right)
		index.Upsert(1, c.left)
	}
}

func TestCHU13Scratch(t *testing.T) {
	for i, c := range chU13ScratchCases {
		t.Run(c.name, func(t *testing.T) {
			index, run := chU13ScratchRunner(i)
			check := func(text string) {
				t.Helper()
				if !slices.Equal(index.MatchAll(text), []uint32{1}) {
					t.Fatal("missing token membership")
				}
				if index.phrase != nil && !slices.Equal(index.MatchPhrase(text), []uint32{1}) {
					t.Fatal("lost phrase order")
				}
			}
			index.Upsert(1, c.right)
			check(c.right)
			run()
			check(c.left)
			t.Logf("CHU13S %s allocs=%.0f", c.name, testing.AllocsPerRun(100, run))
			check(c.left)
		})
	}
}

func BenchmarkCHU13Scratch(b *testing.B) {
	for i, c := range chU13ScratchCases {
		b.Run(c.name, func(b *testing.B) {
			index, run := chU13ScratchRunner(i)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
			if !slices.Equal(index.MatchAll(c.left), []uint32{1}) {
				b.Fatal("missing updated row")
			}
		})
	}
}
