package hatDataStructure

import (
	"fmt"
	"strings"
	"testing"
)

var fts150Cases = []struct {
	name                         string
	vocabulary, rows, width, hit int
}{
	{"wide", 128, 2048, 64, 16},
	{"repeated", 64, 2048, 32, 12},
	{"boundary", 256, 2048, 64, 24},
	{"above", 257, 2048, 64, 24},
	{"large", 2048, 2048, 32, 16},
	{"tiny", 4, 4, 2, 1},
	{"single", 64, 2048, 8, 1},
	{"missing", 128, 128, 16, 0},
	{"spread", 256, 2048, 16, 16},
	{"collision", 256, 2048, 16, 16},
}

func fts150Fixture(t testing.TB, i int) (*TokenPostingsIndex, string) {
	tc := fts150Cases[i]
	idx := NewRankedTokenPostingsIndex()
	words := make([]string, tc.vocabulary)
	for j := range words {
		words[j] = fmt.Sprintf("word%d", j)
	}
	if tc.name == "spread" || tc.name == "collision" {
		// Seed the same dictionary in ID order. Every selected term
		// occurs in one seed row and every subsequent document.
		for id := range words {
			word := fmt.Sprintf("word%03d", id)
			words[id] = word
			idx.Upsert(uint32(id), word)
			if idx.termIDs[word] != uint32(id) {
				t.Fatalf("unexpected term ID for %s", word)
			}
		}
		step := 1
		if tc.name == "collision" {
			step = tc.hit
		}
		selected := make([]string, tc.hit)
		for j := range selected {
			selected[j] = words[j*step]
		}
		query := strings.Join(selected, " ")
		for row := range tc.rows {
			idx.Upsert(uint32(tc.vocabulary+row), query)
		}
		return idx, query
	}
	double := append(words, words...)
	for row := range tc.rows {
		start := row % tc.vocabulary
		idx.Upsert(uint32(row), strings.Join(double[start:start+tc.width], " "))
	}
	if len(idx.termRefRows) != tc.vocabulary {
		t.Fatalf("term slots %d, want %d", len(idx.termRefRows), tc.vocabulary)
	}
	query := strings.Join(words[:tc.hit], " ") + " absent"
	if tc.name == "repeated" {
		query += " word1 word1 word2"
	}
	return idx, query
}

func TestFTS150Positions(t *testing.T) {
	for i, tc := range fts150Cases {
		t.Run(tc.name, func(t *testing.T) {
			idx, q := fts150Fixture(t, i)
			opts := TokenPostingsRankOptions{Limit: 10}
			checkFTS112(t, idx, q, opts)
			n := testing.AllocsPerRun(5, func() {
				if _, err := idx.MatchRanked(q, opts); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("FTS150 %s allocs=%.0f", tc.name, n)
		})
	}
}

func TestFTS150LastSlot(t *testing.T) {
	idx := NewRankedTokenPostingsIndex()
	words := make([]string, 256)
	for i := range words {
		words[i] = fmt.Sprintf("w%03d", i)
		idx.Upsert(uint32(i), words[i])
	}
	if idx.termIDs["w255"] != 255 {
		t.Fatal("expected last table slot")
	}
	opts := TokenPostingsRankOptions{Limit: 300}
	checkFTS112(t, idx, strings.Join(words, " "), opts)
	idx.Delete(255)
	idx.Upsert(255, "replacement")
	checkFTS112(t, idx, "replacement w255 w000", opts)
	idx.Upsert(256, "overflow")
	checkFTS112(t, idx, "overflow replacement w000", opts)
}

func BenchmarkFTS150Positions(b *testing.B) {
	for i, tc := range fts150Cases {
		b.Run(tc.name, func(b *testing.B) {
			idx, q := fts150Fixture(b, i)
			opts := TokenPostingsRankOptions{Limit: 10}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := idx.MatchRanked(q, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
