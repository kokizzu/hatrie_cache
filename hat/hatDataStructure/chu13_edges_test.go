package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
)

func TestCHU13Edges(t *testing.T) {
	idx := NewTokenPostingsIndexWithPhrases()
	for _, size := range []int{63, 64, 65} {
		for _, tail := range []string{"a", "猫", "K", "7!", "a\xff", "一\u0301", "a-b", "a猫2"} {
			text := strings.Repeat("-", size-len(tail)) + tail
			idx.Upsert(1, tail)
			if got := idx.MatchPhrase(text); !slices.Equal(got, []uint32{1}) {
				t.Fatalf("%d bytes ending in %q returned %v", size, tail, got)
			}
		}
	}
	// All 64 transition bits, including the separator at byte 63.
	text := strings.Repeat("a ", 32)
	idx.Upsert(1, text)
	for _, q := range []string{text, text[:63], " " + text[:63], text + "!"} {
		if got := idx.MatchPhrase(q); !slices.Equal(got, []uint32{1}) {
			t.Fatalf("dense boundaries %q returned %v", q, got)
		}
		if idx.MatchPhrase(q+" b") != nil {
			t.Fatal("unexpected longer phrase")
		}
	}
}

func TestCHU13ReadCorpus(t *testing.T) {
	docs := chU13BenchmarkDocuments()
	idx := buildCHU13PhraseIndex(docs)
	var want []uint32
	for _, doc := range docs {
		if strings.Contains(doc.text, "quick brown fox") {
			want = append(want, doc.row)
		}
	}
	if len(want) != 8000 {
		t.Fatalf("review CH-U13 corpus, %d matches", len(want))
	}
	for _, q := range []string{"quick brown fox", "QUICK—Brown\xffFox"} {
		if got := idx.MatchPhrase(q); !slices.Equal(got, want) {
			t.Fatalf("unexpected corpus results for %q", q)
		}
		n := 0
		done := idx.VisitPhrase(q, func(row uint32) bool {
			if n >= len(want) || row != want[n] {
				t.Fatalf("unexpected visit %d at %d", row, n)
			}
			n++
			return true
		})
		if !done || n != len(want) {
			t.Fatalf("incomplete visit %d", n)
		}
	}
}
