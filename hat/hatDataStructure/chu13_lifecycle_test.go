package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestCHU13Lifecycle(t *testing.T) {
	docs := chU13BenchmarkDocuments()
	var index *TokenPostingsIndex
	fill := func(offset int) {
		for i, doc := range docs {
			index.Upsert(doc.row, docs[(i+offset)%len(docs)].text)
		}
	}
	// The corpus uses lowercase words separated by single spaces. Compare
	// complete words directly so the oracle never calls either tokenizer.
	check := func(offset int, deleted bool) {
		t.Helper()
		for _, query := range []string{"quick brown fox", "brown quick", "brown brown", "quick red", "lazy dog", "red brown"} {
			var want []uint32
			for i, doc := range docs {
				if deleted && i%3 == 0 {
					continue
				}
				text := docs[(i+offset)%len(docs)].text
				if strings.Contains(" "+text+" ", " "+query+" ") {
					want = append(want, doc.row)
				}
			}
			if got := index.MatchPhrase(query); !slices.Equal(got, want) {
				t.Fatalf("offset=%d deleted=%t query=%q: wrong row IDs (got %d, want %d)", offset, deleted, query, len(got), len(want))
			}
		}
	}
	insert := testing.AllocsPerRun(2, func() {
		index = NewTokenPostingsIndexWithPhrases()
		fill(0)
	})
	check(0, false)
	replace := testing.AllocsPerRun(2, func() {
		fill(1)
		fill(0)
	})
	check(0, false)
	fill(1)
	check(1, false)
	for i := 0; i < len(docs); i += 3 {
		if !index.Delete(docs[i].row) {
			t.Fatalf("missing row %d", docs[i].row)
		}
	}
	check(1, true)
	for i := 0; i < len(docs); i += 3 {
		index.Upsert(docs[i].row, docs[(i+1)%len(docs)].text)
	}
	check(1, false)
	t.Logf("CHU13S rows=%d insert allocs=%.0f replacement cycle allocs=%.0f", len(docs), insert, replace)
}
