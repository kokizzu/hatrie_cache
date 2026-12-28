package hatSql_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

// TestSQLCorrelatedProjectionMatrix covers serial and parallel fallback shapes.
// Only collect allocation deltas in an isolated, single-CPU test process.
func TestSQLCorrelatedProjectionMatrix(t *testing.T) {
	measure := os.Getenv("SQL76_SCREEN") == "heap"
	if measure && runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("SQL76_SCREEN=heap requires one logical processor")
	}
	for _, n := range []int{1, 2, 16, 256, 1024} {
		from := "FROM VALUES " + strings.Repeat("(7),", n-1) + "(7) AS src(id) SELECT "
		for _, tc := range []struct {
			name, expression string
			want             interface{}
		}{
			{"direct", "src.id", int64(7)},
			{"literal", "(FROM VALUES (40) AS v(n) SELECT 42)", int64(42)},
			{"field", "(FROM VALUES (40) AS v(n) SELECT v.n)", int64(40)},
			{"add", "(FROM VALUES (40) AS v(n) SELECT v.n + 2)", int64(42)},
			{"correlated", "(FROM VALUES (40) AS v(n) SELECT v.n + src.id)", int64(47)},
			{"null", "(FROM VALUES (NULL) AS v(n) SELECT v.n)", nil},
			{"empty", "(FROM VALUES (40) AS v(n) WHERE v.n = 0 SELECT v.n)", nil},
		} {
			query := from + tc.expression + " AS answer"
			for _, workers := range []int{0, 4} {
				opts := hatSql.SQLQueryOptions{Workers: workers}
				run := func() {
					result, err := hatSql.ExecuteSQLQueryContext(context.Background(), query, nil, opts)
					if err != nil || len(result.Rows) != n || len(result.Columns) != 1 || result.Columns[0] != "answer" {
						t.Fatalf("%s/%d/%d rows=%d err=%v", tc.name, n, workers, len(result.Rows), err)
					}
					for _, row := range result.Rows {
						if value, ok := row["answer"]; !ok || value != tc.want {
							t.Fatalf("%s/%d/%d row=%v", tc.name, n, workers, row)
						}
					}
				}
				run()
				if measure {
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					for range 4 {
						run()
					}
					runtime.ReadMemStats(&after)
					fmt.Printf("sql76 %s %d %d %d %d\n", tc.name, n, workers,
						after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
				}
			}
		}
	}
}
