package hatSql_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestSQLCorrelatedSingleValueField(t *testing.T) {
	const outer = "FROM VALUES (7), (9) AS v(n) SELECT ("
	const inner = "FROM VALUES (40) AS v(n) SELECT v.n"
	const suffix = ") AS answer"
	for _, workers := range []int{0, 4} {
		for _, tc := range []struct {
			sql  string
			a, b interface{}
		}{
			{inner, int64(40), int64(40)},
			{"FROM VALUES (40) AS w(n) SELECT v.n", int64(7), int64(9)},
			{"FROM VALUES (40) AS v(other) SELECT v.n", nil, nil},
			{inner + " LIMIT 0", nil, nil},
		} {
			result, err := hatSql.ExecuteSQLQueryContext(context.Background(), outer+tc.sql+suffix, nil, hatSql.SQLQueryOptions{Workers: workers})
			want := []hatSql.SQLRow{{"answer": tc.a}, {"answer": tc.b}}
			if err != nil || !reflect.DeepEqual(result.Rows, want) {
				t.Errorf("workers=%d %s rows=%#v err=%v", workers, tc.sql, result.Rows, err)
			}
		}
	}
	checkScalarProjectionControls(t, outer+inner+suffix)
}

func TestSQLCorrelatedSingleValueAdd(t *testing.T) {
	const outer = "FROM VALUES (7), (9) AS v(n) SELECT ("
	const inner = "FROM VALUES (40) AS v(n) SELECT v.n + 2"
	const suffix = ") AS answer"
	for _, workers := range []int{0, 4} {
		for _, tc := range []struct {
			sql  string
			a, b interface{}
		}{
			{inner, int64(42), int64(42)},
			{"FROM VALUES (9007199254740993) AS v(n) SELECT v.n + 2", int64(9007199254740995), int64(9007199254740995)},
			{"FROM VALUES (9223372036854775807) AS v(n) SELECT v.n + 1", int64(-1 << 63), int64(-1 << 63)},
			{"FROM VALUES (40) AS v(n) SELECT v.n + 2.5", 42.5, 42.5},
			{"FROM VALUES (40.5) AS v(n) SELECT v.n + 2", 42.5, 42.5},
			{"FROM VALUES (NULL) AS v(n) SELECT v.n + 2", nil, nil},
			{"FROM VALUES (40) AS v(n) SELECT v.n + NULL", nil, nil},
			{"FROM VALUES (40) AS w(n) SELECT v.n + 2", int64(9), int64(11)},
			{"FROM VALUES (40) AS w(n) SELECT w.n + v.n", int64(47), int64(49)},
			{"FROM VALUES (40) AS v(other) SELECT v.n + 2", nil, nil},
			{inner + " LIMIT 0", nil, nil},
		} {
			result, err := hatSql.ExecuteSQLQueryContext(context.Background(), outer+tc.sql+suffix, nil, hatSql.SQLQueryOptions{Workers: workers})
			want := []hatSql.SQLRow{{"answer": tc.a}, {"answer": tc.b}}
			if err != nil || !reflect.DeepEqual(result.Rows, want) {
				t.Errorf("workers=%d %s rows=%#v err=%v", workers, tc.sql, result.Rows, err)
			}
		}
	}
	checkScalarProjectionControls(t, outer+inner+suffix)
}

func checkScalarProjectionControls(t *testing.T, query string) {
	t.Helper()
	var projects []int
	options := hatSql.SQLQueryOptions{Observer: hatSql.SQLQueryObserverFunc(func(event hatSql.SQLQueryEvent) {
		for _, op := range event.Operators {
			if op.Node == "PROJECT" {
				projects = append(projects, op.OutputRows)
			}
		}
	})}
	if _, err := hatSql.ExecuteSQLQueryContext(context.Background(), query, nil, options); err != nil || !reflect.DeepEqual(projects, []int{1, 1, 2}) {
		t.Errorf("projects=%v err=%v", projects, err)
	}
	// The outer check wraps the sentinel. Errors during scalar evaluation
	// currently preserve the text only. Each inner query costs one check.
	for limit := 1; limit <= 4; limit++ {
		result, err := hatSql.ExecuteSQLQueryContext(context.Background(), query, nil, hatSql.SQLQueryOptions{MaxExecutionSteps: limit})
		if limit == 4 {
			if err != nil || len(result.Rows) != 2 {
				t.Fatalf("budget %d: rows=%v err=%v", limit, result.Rows, err)
			}
			continue
		}
		want := fmt.Sprintf("SQL execution step budget exceeded: %d checks, maximum %d", limit+1, limit)
		if err == nil || err.Error() != want || errors.Is(err, hatSql.ErrSQLExecutionStepsExceeded) != (limit == 1) {
			t.Errorf("budget %d: %T %v", limit, err, err)
		}
	}
}

// TestSQLCorrelatedProjectionMatrix covers serial and parallel fallback shapes.
// Only collect allocation deltas in an isolated, single-CPU test process.
func TestSQLCorrelatedProjectionMatrix(t *testing.T) {
	measure := os.Getenv("SQL76_SCREEN") == "heap"
	addTrial := os.Getenv("SQL76_SCREEN") == "add-sites"
	fieldTrial := addTrial || os.Getenv("SQL76_SCREEN") == "field-sites"
	sites := fieldTrial || os.Getenv("SQL76_SCREEN") == "sites"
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
						((tc.name == "field" && !fieldTrial || tc.name == "add" && !addTrial) && samples[0][1] < int64(n)) {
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
