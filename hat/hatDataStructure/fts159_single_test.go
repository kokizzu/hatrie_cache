package hatDataStructure

import (
	"strings"
	"testing"
	"unicode"
)

var fts159Cases = []struct {
	name, input string
	hit         bool
}{
	{"pair", "FAST cache", false},
	{"long", "cache-" + strings.Repeat("word", 256), false},
	{"broken", "CAFÉ\xff" + strings.Repeat("猫", 64), false},
	{"plain", "cache", true},
	{"upper", "FAST", true},
	{"wrapped", " ..CAFÉ!!", true},
	{"unicode", "猫१२", true},
	{"missing", "unindexed", false},
}

func TestFTS159Boundaries(t *testing.T) {
	parts := []string{"", " ", "-", "abc", "FAST", "İ", "猫", "१२", "\u0301", "\xff", "\x00"}
	for _, a := range parts {
		for _, b := range parts {
			for _, c := range parts {
				input := a + b + c
				fields := strings.FieldsFunc(input, func(r rune) bool {
					return !unicode.IsLetter(r) && !unicode.IsDigit(r)
				})
				want := ""
				if len(fields) == 1 {
					want = strings.ToLower(fields[0])
				}
				if got, ok := tokenPostingsSingleToken(input); got != want || ok != (len(fields) == 1) {
					t.Fatalf("%q: got %q %v, fields %q", input, got, ok, fields)
				}
			}
		}
	}
}

func fts159Index() *TokenPostingsIndex {
	idx := NewTokenPostingsIndex()
	idx.Upsert(7, "fast cache café 猫१२")
	idx.Upsert(9, "fast cache café 猫१२")
	return idx
}

func TestFTS159Single(t *testing.T) {
	idx := fts159Index()
	for _, tc := range fts159Cases {
		t.Run(tc.name, func(t *testing.T) {
			visits := 0
			complete := idx.VisitToken(tc.input, func(row uint32) bool {
				visits++
				if row != 7 {
					t.Fatal(row)
				}
				return false
			})
			if complete == tc.hit || visits != 0 && !tc.hit || visits != 1 && tc.hit {
				t.Fatalf("complete=%v visits=%d", complete, visits)
			}
			dst := []uint32{42, 0, 0}
			n := testing.AllocsPerRun(5, func() {
				got := idx.RowsForTokenInto(dst[:1], tc.input)
				if len(got) == 0 || &got[0] != &dst[0] || got[0] != 42 ||
					tc.hit && (len(got) != 3 || got[1] != 7 || got[2] != 9) ||
					!tc.hit && len(got) != 1 {
					t.Fatal(got)
				}
			})
			t.Logf("FTS159 %s allocs=%.0f", tc.name, n)
		})
	}
}

func BenchmarkFTS159Single(b *testing.B) {
	idx := fts159Index()
	for _, tc := range fts159Cases {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]uint32, 1, 3)
			want := 1
			if tc.hit {
				want = 3
			}
			b.ReportAllocs()
			for b.Loop() {
				if len(idx.RowsForTokenInto(dst, tc.input)) != want {
					b.Fatal(tc.input)
				}
			}
		})
	}
}
