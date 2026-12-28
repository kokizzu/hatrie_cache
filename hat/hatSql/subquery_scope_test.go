package hatSql

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
)

func sqlScopeCases(visit func(label, name, sql string, n, workers int, want int64)) {
	const seed = "WITH seed AS (FROM VALUES (40) AS v(n) SELECT v.n AS n) "
	for _, tc := range []struct {
		name, prefix, projection string
		want                     int64
	}{
		{"plain", "", "src.id", 7},
		{"field", "", "(FROM VALUES (40) AS v(n) SELECT v.n)", 40},
		{"correlated", seed, "(FROM VALUES (40) AS v(n) SELECT v.n + src.id)", 47},
		{"lookup", seed, "(FROM seed SELECT n)", 40},
		{"exists", seed, "src.id", 7},
	} {
		for _, n := range []int{1, 256} {
			sql := tc.prefix + "FROM VALUES " + strings.Repeat("(7),", n-1) + "(7) AS src(id) "
			if tc.name == "exists" {
				sql += "WHERE EXISTS (FROM VALUES (7) AS v(n) WHERE v.n = src.id SELECT v.n) "
			}
			sql += "SELECT " + tc.projection + " AS answer"
			for _, workers := range []int{0, 4} {
				visit(fmt.Sprintf("%s_%d_%d", tc.name, n, workers), tc.name, sql, n, workers, tc.want)
			}
		}
	}
}

func TestSQLCorrelatedScopeQueries(t *testing.T) {
	measure := os.Getenv("SQL_SCOPE_HEAP") == "1"
	if measure {
		if runtime.GOMAXPROCS(0) != 1 {
			t.Fatal("scope counters require one P")
		}
		fts135IsolateTimer(t)
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
	}
	sqlScopeCases(func(label, name, sql string, n, workers int, want int64) {
		opts := SQLQueryOptions{Workers: workers}
		run := func(t *testing.T) {
			got, err := ExecuteSQLQueryContext(context.Background(), sql, nil, opts)
			if err != nil || len(got.Rows) != n || len(got.Columns) != 1 || got.Columns[0] != "answer" {
				t.Fatalf("%s rows=%d workers=%d: got %d rows, %v", name, n, workers, len(got.Rows), err)
			}
			for _, row := range got.Rows {
				if len(row) != 1 || row["answer"] != want {
					t.Fatalf("%s unexpected row %v", name, row)
				}
			}
		}
		if !measure {
			t.Run(label, func(t *testing.T) { run(t) })
			return
		}
		run(t)
		runtime.GC()
		for range 8 {
			run(t)
		}
		var samples [5][2]uint64
		for i := range samples {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			run(t)
			runtime.ReadMemStats(&after)
			if before.NumGC != after.NumGC {
				t.Fatal("collection during query")
			}
			samples[i] = [2]uint64{after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}
		}
		t.Logf("scope-query %s %d %d %v", name, n, workers, samples)
	})
}

func BenchmarkSQLScope(b *testing.B) {
	sqlScopeCases(func(label, _, sql string, n, workers int, _ int64) {
		b.Run(label, func(b *testing.B) {
			opts := SQLQueryOptions{Workers: workers}
			b.ReportAllocs()
			for b.Loop() {
				got, err := ExecuteSQLQueryContext(context.Background(), sql, nil, opts)
				if err != nil || len(got.Rows) != n {
					b.Fatalf("rows=%d err=%v", len(got.Rows), err)
				}
			}
		})
	})
}

// Run the expression worker directly so scheduling and parsing do not
// obscure the cost of copying the surrounding CTE scope.
func TestSQLCorrelatedScope(t *testing.T) {
	for _, size := range []int{0, 1, 64} {
		scope := make(map[string][]SQLRow, size)
		for i := range size {
			scope[fmt.Sprintf("seed%d", i)] = []SQLRow{{"n": int64(i)}}
		}
		for _, shadow := range []bool{false, true} {
			q, err := parseSQLQuery("FROM VALUES (40) AS v(n) SELECT v.n + 2 AS answer")
			if err != nil {
				t.Fatal(err)
			}
			if shadow {
				q.ctes = []sqlCTE{{name: "seed0", columns: []string{"n"}, values: [][]interface{}{{int64(-1)}}}}
			}
			for _, workers := range []int{0, 4} {
				control, cancel, err := newSQLExecutionControl(context.Background(), SQLQueryOptions{Workers: workers})
				if err != nil {
					t.Fatal(err)
				}
				row := sqlExecRow{environment: &sqlEvalEnvironment{ctes: scope, control: control}}
				run := func() {
					if got := evalSQLScalarSubquery(sqlExpr{query: q}, row); got != int64(42) {
						t.Fatalf("unexpected result %v", got)
					}
				}
				count := testing.AllocsPerRun(20, run)
				cancel()
				if len(scope) != size || (size > 0 && scope["seed0"][0]["n"] != int64(0)) {
					t.Fatal("inner declaration escaped to outer scope")
				}
				t.Logf("scope size=%d shadow=%t workers=%d allocs=%.0f", size, shadow, workers, count)
			}
		}
	}
}
