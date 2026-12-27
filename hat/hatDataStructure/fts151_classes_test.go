package hatDataStructure

import (
	"slices"
	"strings"
	"testing"
	"unicode"
)

var fts151Cases = []struct{ name, query string }{
	{"numeric", strings.Repeat("12345678901234567890 ", 24)},
	{"identifiers", strings.Repeat("a45b72c19-d34e28f54 ", 24)},
	{"punctuation", strings.Repeat("one...///::two---___ ", 24)},
	{"short", "Go"},
	{"letters", strings.Repeat("alphabet language ", 24)},
	{"latin", strings.Repeat("Été µ ß × ² ½ ", 24)},
	{"unicode", strings.Repeat("東京 猫 العربية १२ ", 24)},
	{"broken", strings.Repeat("a\xffb\xc3 x\u0301y ", 24)},
}

func fts151Word(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

func TestFTS151Runes(t *testing.T) {
	for r := rune(-1); r <= unicode.MaxRune+1; r++ {
		if isTokenPostingsRune(r) != fts151Word(r) {
			t.Fatalf("wrong class for %U", r)
		}
	}
}

func TestFTS151Classes(t *testing.T) {
	for _, tc := range fts151Cases {
		t.Run(tc.name, func(t *testing.T) {
			want := strings.FieldsFunc(tc.query, func(r rune) bool { return !fts151Word(r) })
			for i := range want {
				want[i] = strings.ToLower(want[i])
			}
			if got := tokenPostingsOrderedTokens(tc.query); !slices.Equal(got, want) {
				t.Fatalf("tokens %q, want %q", got, want)
			}
			word, ok := tokenPostingsSingleToken(tc.query)
			if ok != (len(want) == 1) || ok && word != want[0] || !ok && word != "" {
				t.Fatalf("single token %q, %v", word, ok)
			}
			idx := NewTokenPostingsIndex()
			idx.Upsert(7, strings.Join(want, " "))
			idx.Upsert(8, "unrelated")
			n := testing.AllocsPerRun(5, func() {
				if got := idx.MatchAll(tc.query); len(got) != 1 || got[0] != 7 {
					t.Fatalf("rows %v", got)
				}
			})
			t.Logf("FTS151 %s allocs=%.0f", tc.name, n)
		})
	}
}

func BenchmarkFTS151Classes(b *testing.B) {
	for _, tc := range fts151Cases {
		b.Run(tc.name, func(b *testing.B) {
			idx := NewTokenPostingsIndex()
			idx.Upsert(7, tc.query)
			idx.Upsert(8, "unrelated")
			b.ReportAllocs()
			for b.Loop() {
				if got := idx.MatchAll(tc.query); len(got) != 1 || got[0] != 7 {
					b.Fatal(got)
				}
			}
		})
	}
}
