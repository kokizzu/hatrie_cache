package hatSql

import (
	"strings"
	"testing"
)

// The SQL evaluator takes the first available successor, even when a
// later occurrence would permit a match. Use the exported position list
// as an independent reference for the unindexed SQL scan.
func TestFTS128Ordinals(t *testing.T) {
	values := []string{"", "!!!", "K-猫\xff²", "a b b x c", "a x b x c", "a a a a", "A\u0301b.²", strings.Repeat("a b ", 128) + "c"}
	for n, count := 1, 3; n <= 5; n, count = n+1, count*3 {
		for code := 0; code < count; code++ {
			var terms []string
			for i, c := 0, code; i < n; i, c = i+1, c/3 {
				terms = append(terms, []string{"a", "b", "c"}[c%3])
			}
			values = append(values, strings.Join(terms, "/"))
		}
	}
	for _, value := range values {
		doc := TextTokenPositions(value)
		for i, term := range doc {
			if term.Position != i {
				t.Fatalf("nonconsecutive positions in %q at %d", value, i)
			}
		}
		for _, query := range []string{"", "---", "a", "a a", "a b c", "a a a", "b a b a", "a b b c", "k 猫 ²", "b ²"} {
			terms := TextTokenPositions(query)
			for _, gap := range []int{-1, 0, 1, 2, maxSQLTextProximityGap} {
				want := false
				if gap >= 0 && len(terms) > 0 {
					for i, first := range doc {
						if first.Token != terms[0].Token {
							continue
						}
						next, prev := 1, first.Position
						for _, token := range doc[i+1:] {
							if next == len(terms) || token.Position-prev-1 > gap {
								break
							}
							if token.Token == terms[next].Token {
								prev = token.Position
								next++
							}
						}
						if next == len(terms) {
							want = true
							break
						}
					}
				}
				if textContainsProximity(value, query, gap) != want {
					t.Fatalf("%q %q gap %d want %t", value, query, gap, want)
				}
			}
		}
	}
}

var fts128Cases = []fts127Case{
	{"triple", strings.Repeat("tail ", 128) + "a b c", "a b c", 0, true},
	{"absent", strings.Repeat("a b ", 64), "a b c", 0, false},
	{"bounded", strings.Repeat("tail ", 128) + "a x b x c x d", "a b c d", 1, true},
	{"greedy", "a b b x c", "a b c", 1, false},
	{"overlap", "a a a a b", "a a a b", 0, true},
	{"unicode", "K-猫\xff²", "k 猫 ²", 0, true},
	{"single", "a b", "b", 0, true},
	{"pair", "a x b", "a b", 1, true},
}

func TestFTS128SQL(t *testing.T) {
	for _, tc := range fts128Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS128 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS128SQL(b *testing.B) {
	for _, tc := range fts128Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
