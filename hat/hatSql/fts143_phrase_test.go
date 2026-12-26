package hatSql

import (
	"strings"
	"testing"
)

// Compare with a direct window scan independent of any prefix table.
func TestFTS143Overlap(t *testing.T) {
	terms := func(bits, n int) string {
		words := make([]string, n)
		for i := range words {
			words[i] = []string{"É", "猫"}[(bits>>i)&1]
		}
		return strings.Join(words, "\xff")
	}
	for n := 3; n <= 6; n++ {
		for q := 0; q < 1<<n; q++ {
			query := strings.ToLower(terms(q, n))
			for d := 0; d < 256; d++ {
				want := false
				for i := 0; i+n <= 8; i++ {
					if (d>>i)&((1<<n)-1) == q {
						want = true
					}
				}
				if textContainsPhrase(terms(d, 8), query) != want {
					t.Fatalf("document %08b query %q want %t", d, query, want)
				}
			}
		}
	}
}

func TestFTS143GapRules(t *testing.T) {
	for _, tc := range []fts127Case{
		{"perStep", "a x b y c", "a b c", 1, true},
		{"sameWidth", "a x y b c", "a b c", 1, false},
		{"ordered", "c b a", "a b c", 2, false},
		{"greedy", "a b b x c", "a b c", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.runner(t)() })
	}
}

var fts143Cases = []fts127Case{
	{"early", "a b c " + strings.Repeat("tail ", 256), "a b c", 0, true},
	{"late", strings.Repeat("a b ", 128) + "a b a c", "a b a c", 0, true},
	{"absent", strings.Repeat("a ", 256), strings.Repeat("a ", 31) + "b", 0, false},
	{"overlap", "a b a b a b c", "a b a b c", 0, true},
	{"unicode", "K-猫\xff²", "k 猫 ²", 0, true},
	{"long", strings.Repeat("a ", 32) + "b", strings.Repeat("a ", 32) + "b", 0, true},
	{"pair", "a a b", "a b", 0, true},
	{"bounded", "a x b x c", "a b c", 1, true},
}

func TestFTS143SQL(t *testing.T) {
	for _, tc := range fts143Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS143 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS143SQL(b *testing.B) {
	for _, tc := range fts143Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
