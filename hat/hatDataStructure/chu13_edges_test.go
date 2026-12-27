package hatDataStructure

import (
	"os"
	"reflect"
	"runtime"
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

func edgeCorpus(t testing.TB) (*TokenPostingsIndex, []uint32) {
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
	return idx, want
}

func TestCHU13ReadCorpus(t *testing.T) {
	idx, want := edgeCorpus(t)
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

var edgeQueries = []struct{ name, query string }{
	{"cut63", strings.Repeat("a ", 31) + "a"},
	{"cut64", strings.Repeat("a ", 32)},
	{"cut65", strings.Repeat("a ", 32) + "!"},
	{"corpus", "quick brown fox"},
	{"normalized", "QUICK—Brown\xffFox"},
}

func edgeReader(t testing.TB, api, name, query string) func() bool {
	var idx *TokenPostingsIndex
	var want []uint32
	if strings.HasPrefix(name, "cut") {
		idx = NewTokenPostingsIndexWithPhrases()
		idx.Upsert(42, strings.Repeat("a ", 32))
		want = []uint32{42}
	} else {
		idx, want = edgeCorpus(t)
	}
	switch api {
	case "fresh":
		return func() bool { return slices.Equal(idx.MatchPhrase(query), want) }
	case "append":
		dst := make([]uint32, 0, len(idx.rows))
		return func() bool {
			got := idx.MatchPhraseInto(dst, query)
			return slices.Equal(got, want) && &got[0] == &dst[:1][0]
		}
	default:
		return func() bool {
			n := 0
			return idx.VisitPhrase(query, func(row uint32) bool {
				n++
				return n <= len(want) && row == want[n-1]
			}) && n == len(want)
		}
	}
}

func TestCHU13EdgePlan(t *testing.T) {
	checkPhraseMissReaders(t, false)
	checkEdgeReaders(t, false)
}

func TestEdgeQueryMemory(t *testing.T) {
	if os.Getenv("EDGE_PROFILE") != "query" {
		t.Skip("requires isolated query profiling")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full allocation profiling and one P")
	}
	checkEdgeReaders(t, true)
}

func checkEdgeReaders(t *testing.T, profile bool) {
	for _, api := range []string{"append", "visit", "fresh"} {
		method := reflect.ValueOf((*TokenPostingsIndex).MatchPhraseInto)
		if api == "visit" {
			method = reflect.ValueOf((*TokenPostingsIndex).VisitPhrase)
		}
		for _, tc := range edgeQueries {
			cell := api + tc.name
			t.Run(cell, func(t *testing.T) {
				run := edgeReader(t, api, tc.name, tc.query)
				for range 8 {
					if !run() {
						t.Fatal("unexpected ordered phrase results")
					}
				}
				if profile {
					allocated, live := chU13UpdateBytes(t, runtime.FuncForPC(method.Pointer()).Name())
					runtime.KeepAlive(run)
					t.Logf("edge-memory %s calls=8 allocated=%d live=%d", cell, allocated, live)
				}
			})
		}
	}
}

func BenchmarkCHU13EdgePlan(b *testing.B) {
	BenchmarkCHU13MissPlan(b)
	for _, api := range []string{"append", "visit", "fresh"} {
		for _, tc := range edgeQueries {
			b.Run(api+tc.name, func(b *testing.B) {
				run := edgeReader(b, api, tc.name, tc.query)
				b.ReportAllocs()
				for b.Loop() {
					if !run() {
						b.Fatal("unexpected ordered phrase results")
					}
				}
			})
		}
	}
}
