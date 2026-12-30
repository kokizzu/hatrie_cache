package hatSql_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

// TestSQLCorrelatedProjectionMatrix covers serial and parallel fallback shapes.
// Only collect allocation deltas in an isolated, single-CPU test process.
func TestSQLCorrelatedProjectionMatrix(t *testing.T) {
	measure := os.Getenv("SQL76_SCREEN") == "heap"
	sites := os.Getenv("SQL76_SCREEN") == "sites"
	serial, _ := strconv.Atoi(os.Getenv("SQL76_SERIAL"))
	worker, _ := strconv.Atoi(os.Getenv("SQL76_WORKER"))
	if sites && (runtime.GOMAXPROCS(0) != 1 || runtime.MemProfileRate != 1 || serial <= 0 || worker <= 0 || worker == serial) {
		t.Fatal("use inspect-sql-projection-sites for isolated full profiling")
	}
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
				if sites {
					route := serial
					if workers > 1 && n > 1 {
						route = worker
					}
					before := projectionScalarCost(t, route)
					var samples [2][2]int64
					for i := range samples {
						run()
						after := projectionScalarCost(t, route)
						if after[2] != before[2] {
							t.Errorf("unexpected or missing caller %s/%d/%d: %d objects", tc.name, n, workers, after[2]-before[2])
						}
						for j := range samples[i] {
							samples[i][j] = after[j] - before[j]
						}
						before = after
					}
					fmt.Printf("sites %s %d %d %v\n", tc.name, n, workers, samples)
					if samples[0] != samples[1] || (tc.name == "direct" && samples[0] != [2]int64{}) ||
						((tc.name == "field" || tc.name == "add") && samples[0][1] < int64(n)) {
						t.Errorf("unexpected scalar profile %s/%d/%d %v", tc.name, n, workers, samples)
					}
				}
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

// Count cumulative bytes and objects below the scalar evaluator. Reject
// ambiguous stacks instead of treating a missing caller as a worker.
func projectionScalarCost(t *testing.T, route int) [3]int64 {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+128)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete allocation profile")
	}
	var cost [3]int64
	for _, record := range records[:n] {
		frames := runtime.CallersFrames(record.Stack())
		scalar := false
		for {
			frame, more := frames.Next()
			if strings.HasSuffix(frame.Function, ".evalSQLScalarSubquery") {
				scalar = true
			}
			if scalar && strings.HasSuffix(frame.File, "/query.go") && frame.Line == route {
				cost[0] += record.AllocBytes
				cost[1] += record.AllocObjects
				break
			}
			if !more {
				if scalar {
					cost[2] += record.AllocObjects
				}
				break
			}
		}
	}
	return cost
}
