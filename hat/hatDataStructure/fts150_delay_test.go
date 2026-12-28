package hatDataStructure

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

func rankedDelayCases(visit func(string, func(testing.TB) (*TokenPostingsIndex, string))) {
	for i, tc := range fts150Cases {
		visit(tc.name, func(t testing.TB) (*TokenPostingsIndex, string) {
			return fts150Fixture(t, i)
		})
	}
	for _, name := range []string{"absent128", "last128", "lastPair", "first128", "lateRepeat"} {
		visit(name, func(t testing.TB) (*TokenPostingsIndex, string) {
			idx := NewRankedTokenPostingsIndex()
			idx.Upsert(0, "blue blue green")
			idx.Upsert(math.MaxUint32, "green")
			words := make([]string, 128)
			for i := range words {
				// Unique query tokens are sorted before resolution.
				prefix := "aunknown"
				if name == "first128" {
					prefix = "zunknown"
				}
				words[i] = fmt.Sprintf("%s%d", prefix, i)
			}
			switch name {
			case "last128":
				words[127] = "blue"
			case "lastPair":
				words[126], words[127] = "green", "blue"
			case "first128":
				words[0] = "blue"
			case "lateRepeat":
				words[125], words[126], words[127] = "blue", "green", "BLUE"
			}
			if name == "lastPair" || name == "lateRepeat" {
				vocabulary := make([]string, 256)
				for i := range vocabulary {
					vocabulary[i] = fmt.Sprintf("extra%d", i)
				}
				idx.Upsert(65536, strings.Join(vocabulary, " "))
			}
			tokens, _ := tokenPostingsUniqueTokenFrequencies(tokenPostingsOrderedTokens(strings.Join(words, " ")))
			first := -1
			for i, token := range tokens {
				if _, ok := idx.termIDs[token]; ok {
					first = i
					break
				}
			}
			if first != map[string]int{"absent128": -1, "last128": 127, "lastPair": 126, "first128": 0, "lateRepeat": 125}[name] {
				t.Fatalf("unexpected first resolved position %d", first)
			}
			return idx, strings.Join(words, " ")
		})
	}
}

func TestFTS150Delay(t *testing.T) {
	rankedDelayCases(func(name string, fixture func(testing.TB) (*TokenPostingsIndex, string)) {
		t.Run(name, func(t *testing.T) {
			idx, query := fixture(t)
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, query, opts)
			allocs := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(query, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS150 %s allocs=%.0f", name, allocs)
			if strings.Contains(query, "unknown") {
				idx.Delete(0)
				idx.Upsert(1, "replacement")
				checkFTS112(t, idx, query, opts)
				idx.Upsert(2, "blue blue")
				checkFTS112(t, idx, query, opts)
			}
		})
	})
}

func TestDelayQueryMemory(t *testing.T) {
	rankedDelayCases(func(name string, fixture func(testing.TB) (*TokenPostingsIndex, string)) {
		profileRankedFixture(t, "delay", name, TokenPostingsRankOptions{Limit: 10}, func(t *testing.T) (*TokenPostingsIndex, string) {
			return fixture(t)
		})
	})
}

func BenchmarkFTS150Delay(b *testing.B) {
	rankedDelayCases(func(name string, fixture func(testing.TB) (*TokenPostingsIndex, string)) {
		b.Run(name, func(b *testing.B) {
			idx, query := fixture(b)
			opts := TokenPostingsRankOptions{Limit: 10}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.MatchRanked(query, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	})
}
