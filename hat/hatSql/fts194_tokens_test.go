package hatSql

import (
	"reflect"
	"strings"
	"testing"
	"unicode"
)

// Preserve the original two-slice result, including the spare slots
// observable by reslicing after deduplication.
func fts194Reference(value string) []string {
	parts := strings.FieldsFunc(strings.ToLower(value), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
	if len(parts) == 0 {
		return nil
	}
	result := make([]string, 0, len(parts))
	seen := make(map[string]bool)
	for _, part := range parts {
		if !seen[part] {
			result = append(result, part)
			seen[part] = true
		}
	}
	return result
}

func TestFTS194Ownership(t *testing.T) {
	fields := []string{"", "!", "a", "A", "K", "K", "猫²", "e\u0301", "\xff", "ß"}
	for _, first := range fields {
		for _, second := range fields {
			for _, third := range fields {
				value := first + "-" + second + " " + third + "_" + first
				want := fts194Reference(value)
				got, other := TextTokens(value), TextTokens(value)
				if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(got[:cap(got)], want[:cap(want)]) {
					t.Fatalf("%q got %#v, want %#v", value, got[:cap(got)], want[:cap(want)])
				}
				if len(got) > 0 {
					got[0] = "changed"
					if !reflect.DeepEqual(other, want) {
						t.Fatalf("shared token storage for %q", value)
					}
				}
			}
		}
	}
}

var fts194Inputs = []struct{ name, value string }{
	{"one", "token"},
	{"short", "one two three four"},
	{"duplicates", strings.Repeat("ONE two two one ", 32)},
	{"distinct", fts135Cases()[1].value},
	{"unicode", "Été-k 猫² K 猫² e\u0301"},
	{"empty", "!\xff_"},
}

func fts194Cases(visit func(string, func(testing.TB) func())) {
	for _, tc := range fts194Inputs {
		visit(tc.name, func(tb testing.TB) func() {
			want := fts194Reference(tc.value)
			return func() {
				got := TextTokens(tc.value)
				if len(got) != len(want) || cap(got) != cap(want) || (got == nil) != (want == nil) {
					tb.Fatalf("shape changed for %s", tc.name)
				}
				for i, token := range got[:cap(got)] {
					if token != want[:cap(want)][i] {
						tb.Fatalf("%s token %d changed", tc.name, i)
					}
				}
			}
		})
	}
	cases := fts135Cases()
	visit("sqlLate", cases[1].runner)
	visit("sqlSingle", cases[6].runner)
}

func TestFTS194Tokens(t *testing.T) {
	fts194Cases(func(name string, setup func(testing.TB) func()) {
		t.Run(name, func(t *testing.T) {
			run := setup(t)
			run()
			t.Logf("FTS194 %s allocs=%.0f", name, testing.AllocsPerRun(5, run))
		})
	})
}

func BenchmarkFTS194Tokens(b *testing.B) {
	fts194Cases(func(name string, setup func(testing.TB) func()) {
		b.Run(name, func(b *testing.B) {
			run := setup(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	})
}
