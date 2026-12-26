package hatSql

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestFTS127Pairs(t *testing.T) {
	// Enumerate every document of length zero through six. Keep the
	// oracle independent of the matcher's choice of starting position.
	for n, count := 0, 1; n <= 6; n, count = n+1, count*3 {
		for code := 0; code < count; code++ {
			var words []string
			for i, c := 0, code; i < n; i, c = i+1, c/3 {
				words = append(words, []string{"A", "猫", "²"}[c%3])
			}
			value := strings.Join(words, "\xff-\u0301")
			for _, first := range []string{"A", "猫", "²"} {
				for _, second := range []string{"A", "猫", "²"} {
					query := strings.ToLower(first + "/" + second)
					for _, gap := range []int{-1, 0, 1, 2, maxSQLTextProximityGap} {
						want := false
						for i, left := range words {
							for j := i + 1; j < n && j-i-1 <= gap; j++ {
								if left == first && words[j] == second {
									want = true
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
	}
}

type fts127Case struct {
	name, body, query string
	gap               int
	match             bool
}

var fts127Cases = []fts127Case{
	{"early", "alpha beta " + strings.Repeat("tail ", 128), "alpha beta", 0, true},
	{"late", strings.Repeat("alpha ", 128) + "beta", "alpha beta", 0, true},
	{"miss", strings.Repeat("alpha x ", 64) + "beta", "alpha beta", 0, false},
	{"repeat", "go x go", "go go", 1, true},
	{"unicode", "K-猫 x ²", "k ²", 1, false},
	{"short", "a b", "a b", 0, true},
	{"single", "a b", "b", 0, true},
	{"third", "a x b x c", "a b c", 1, true},
}

func (tc fts127Case) runner(tb testing.TB) func() {
	rows := make([]SQLRow, 64)
	for i := range rows {
		rows[i] = SQLRow{"id": int64(i), "text": tc.body}
	}
	resolver := SQLSourceResolverFunc(func(name, key string) ([]SQLRow, error) {
		return rows, nil
	})
	sql := fmt.Sprintf("FROM CACHE('docs') SELECT id WHERE CONTAINS_PROXIMITY(text, '%s', %d)", tc.query, tc.gap)
	if tc.gap == 0 {
		sql = fmt.Sprintf("FROM CACHE('docs') SELECT id WHERE CONTAINS_PHRASE(text, '%s')", tc.query)
	}
	want := 0
	if tc.match {
		want = len(rows)
	}
	return func() {
		result, err := ExecuteSQLQueryContext(context.Background(), sql, resolver, SQLQueryOptions{})
		if err != nil || len(result.Rows) != want {
			tb.Fatalf("query %s failed or unexpected row count, want %d, err %v", sql, want, err)
		}
		for i, row := range result.Rows {
			if len(row) != 1 || row["id"] != int64(i) {
				tb.Fatalf("unexpected row %d: %v", i, row)
			}
		}
	}
}

func TestFTS127SQL(t *testing.T) {
	for _, tc := range fts127Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS127 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS127SQL(b *testing.B) {
	for _, tc := range fts127Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
