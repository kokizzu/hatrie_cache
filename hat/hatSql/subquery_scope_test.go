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

// Prove that a nested declaration actually writes to its incoming scope
// before checking that the expression boundary isolates the caller.
func TestSQLCorrelatedScopeWriters(t *testing.T) {
	checkScopeWriters(t, false)
}

func TestSQLLateralScopeWriters(t *testing.T) {
	checkScopeWriters(t, true)
}

func checkScopeWriters(t *testing.T, lateral bool) {
	const inner = "WITH seed AS (FROM VALUES (42) AS v(n) SELECT v.n AS n) FROM seed SELECT n AS answer"
	const outer = "FROM VALUES (7) AS src(id) "
	for _, tc := range []struct {
		name, sql string
	}{
		{"local", inner},
		{"derived", "FROM (" + inner + ") AS d SELECT d.answer AS answer"},
		{"join", outer + "CROSS JOIN (" + inner + ") AS d SELECT d.answer AS answer"},
		{"union", outer + "WHERE src.id = 0 SELECT src.id AS answer UNION ALL " + inner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := parseSQLQuery(tc.sql)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name != "local" && len(q.ctes) != 0 {
				t.Fatal("expected a nested declaration only")
			}
			for _, direct := range []bool{true, false} {
				// The parser canonicalizes CTE names to uppercase.
				scope := map[string][]SQLRow{"SEED": {{"n": int64(7)}}}
				control, cancel, err := newSQLExecutionControl(context.Background(), SQLQueryOptions{})
				if err != nil {
					t.Fatal(err)
				}
				row := sqlExecRow{environment: &sqlEvalEnvironment{ctes: scope, control: control}}
				var got SQLQueryResult
				want := int64(7)
				if direct {
					got, err = executeSQLQueryWithMetricsOuter(q, nil, scope, nil, control, &row)
					want = 42
				} else if lateral {
					source := sqlSource{kind: "SUBQUERY", query: q, lateral: true}
					got.Rows, err = executeSQLLateralSource(source, row, nil, scope, nil, control)
				} else {
					got, err = executeSQLExpressionSubquery(sqlExpr{query: q}, row)
				}
				cancel()
				if err != nil || len(got.Rows) != 1 || got.Rows[0]["answer"] != int64(42) {
					t.Fatalf("direct=%t rows=%v err=%v", direct, got.Rows, err)
				}
				if len(scope) != 1 || len(scope["SEED"]) != 1 || scope["SEED"][0]["n"] != want {
					t.Fatalf("direct=%t expected seed=%d, got %v", direct, want, scope)
				}
			}
		})
	}
}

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
	checkScopeQueries(t, sqlScopeCases)
}

func sqlLateralCases(visit func(label, name, sql string, n, workers int, want int64)) {
	const seed = "WITH seed AS (FROM VALUES (40) AS v(n) SELECT v.n AS n) "
	for _, tc := range []struct {
		name, prefix, inner string
		want                int64
	}{
		{"empty", "", "FROM VALUES (40) AS v(n) SELECT v.n + src.id AS x", 47},
		{"values", seed, "FROM VALUES (40) AS v(n) SELECT v.n + src.id AS x", 47},
		{"lookup", seed, "FROM seed SELECT n + src.id AS x", 47},
		{"shadow", seed, "WITH seed AS (FROM VALUES (42) AS v(n) SELECT v.n AS n) FROM seed SELECT n AS x", 42},
	} {
		for _, n := range []int{1, 256} {
			sql := tc.prefix + "FROM VALUES " + strings.Repeat("(7),", n-1) + "(7) AS src(id) " +
				"CROSS JOIN LATERAL (" + tc.inner + ") AS d SELECT d.x AS answer"
			for _, workers := range []int{0, 4} {
				visit(fmt.Sprintf("%s_%d_%d", tc.name, n, workers), tc.name, sql, n, workers, tc.want)
			}
		}
	}
}

func TestSQLLateralScopeQueries(t *testing.T) {
	checkScopeQueries(t, sqlLateralCases)
}

type scopeCases func(func(label, name, sql string, n, workers int, want int64))

func checkScopeQueries(t *testing.T, cases scopeCases) {
	checkScopeExecution(t, cases, nil)
}

func checkScopeExecution(t *testing.T, cases scopeCases, compiledResolver func(int) SQLSourceResolver) {
	measure := os.Getenv("SQL_SCOPE_HEAP") == "1"
	if measure {
		if runtime.GOMAXPROCS(0) != 1 {
			t.Fatal("scope counters require one P")
		}
		fts135IsolateTimer(t)
		defer debug.SetGCPercent(debug.SetGCPercent(-1))
	}
	cases(func(label, name, sql string, n, workers int, want int64) {
		opts := SQLQueryOptions{Workers: workers}
		var src SQLSourceResolver
		var compiled *CompiledSQLQuery
		if compiledResolver != nil {
			var err error
			compiled, err = CompileSQLQuery(sql)
			if err != nil {
				t.Fatal(err)
			}
			src = compiledResolver(n)
		}
		run := func(t *testing.T) {
			var got SQLQueryResult
			var err error
			if compiled != nil {
				got, err = compiled.Execute(context.Background(), src, nil, opts)
			} else {
				got, err = ExecuteSQLQueryContext(context.Background(), sql, nil, opts)
			}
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
	benchmarkScopeQueries(b, sqlScopeCases)
}

func BenchmarkSQLLateralScope(b *testing.B) {
	benchmarkScopeQueries(b, sqlLateralCases)
}

func benchmarkScopeQueries(b *testing.B, cases scopeCases) {
	cases(func(label, _, sql string, n, workers int, _ int64) {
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
