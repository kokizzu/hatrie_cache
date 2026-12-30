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

func TestSQLCorrelatedSingleValueFallback(t *testing.T) {
	checkSingleValueFallback(t, "", 0)
	checkSingleValueFallback(t, " + 2", 2)
}

func checkSingleValueFallback(t *testing.T, operation string, increment int64) {
	t.Helper()
	ctx := context.Background()
	const outer = "FROM VALUES (7), (9) AS src(id) SELECT "
	inner := "(FROM VALUES (40) AS v(n) SELECT v.n" + operation + ") AS answer"
	bound := outer + "(FROM VALUES ($1) AS v(n) SELECT v.n" + operation + ") AS answer"
	const cte = "WITH seed AS (FROM VALUES (7), (9) AS s(id) SELECT s.id AS id) FROM seed SELECT "
	compile := func(sql string) *hatSql.CompiledSQLQuery {
		t.Helper()
		q, err := hatSql.CompileSQLQuery(sql)
		if err != nil {
			t.Fatal(err)
		}
		return q
	}
	fixed, parameterized := compile(outer+inner), compile(bound)
	for _, workers := range []int{0, 4} {
		opts := hatSql.SQLQueryOptions{Workers: workers}
		check := func(label string, result hatSql.SQLQueryResult, err error, count int, want int64) {
			t.Helper()
			if err != nil || !reflect.DeepEqual(result.Columns, []string{"answer"}) || len(result.Rows) != count {
				t.Fatalf("%s workers=%d result=%v err=%v", label, workers, result, err)
			}
			for _, row := range result.Rows {
				if row["answer"] != want {
					t.Fatalf("%s workers=%d row=%v want=%d", label, workers, row, want)
				}
				row["answer"] = nil // Detect sharing between rows or later calls.
			}
		}
		for _, value := range []int64{40, 91, 40} {
			args := []interface{}{value}
			result, err := hatSql.ExecuteSQLQueryParameters(ctx, bound, nil, args, opts)
			check("bound", result, err, 2, value+increment)
			result, err = parameterized.Execute(ctx, nil, args, opts)
			check("compiled bound", result, err, 2, value+increment)
			if args[0] != value {
				t.Fatal("query modified its binding")
			}
		}
		result, err := fixed.Execute(ctx, nil, nil, opts)
		check("compiled fixed", result, err, 2, 40+increment)
		result, err = hatSql.ExecuteSQLQueryContext(ctx, cte+inner, nil, opts)
		check("CTE", result, err, 2, 40+increment)
		src := &scalarProjectionSource{value: 7}
		result, err = hatSql.ExecuteSQLQueryContext(ctx, "FROM CACHE('seed') SELECT "+inner, src, opts)
		check("resolver", result, err, 1, 40+increment)
		if src.calls != 1 {
			t.Fatalf("resolver called %d times", src.calls)
		}
		child, cancel := context.WithCancel(ctx)
		result, err = hatSql.ExecuteSQLQueryContext(child, outer+inner, nil, opts)
		cancel()
		check("live child", result, err, 2, 40+increment)
		if _, err := hatSql.ExecuteSQLQueryContext(child, outer+inner, nil, opts); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled child: %v", err)
		}
	}
}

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

type projectionCase struct {
	name, query string
	n, workers  int
	want        interface{}
}

func (tc projectionCase) label() string {
	return fmt.Sprintf("%s_%d_%d", tc.name, tc.n, tc.workers)
}

func projectionCases(yield func(projectionCase) bool) {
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
				if !yield(projectionCase{tc.name, query, n, workers, tc.want}) {
					return
				}
			}
		}
	}
}

// Construct SQL outside the loop. Include parsing and execution in every call.
func BenchmarkSQLScalarProjection(b *testing.B) {
	for tc := range projectionCases {
		b.Run(tc.label(), func(b *testing.B) {
			opts := hatSql.SQLQueryOptions{Workers: tc.workers}
			b.ReportAllocs()
			for b.Loop() {
				result, err := hatSql.ExecuteSQLQueryContext(context.Background(), tc.query, nil, opts)
				if err != nil || len(result.Rows) != tc.n {
					b.Fatalf("rows=%d err=%v", len(result.Rows), err)
				}
			}
		})
	}
}

// TestSQLCorrelatedProjectionMatrix covers serial and parallel fallback shapes.
// Only collect allocation deltas in an isolated, single-CPU test process.
func TestSQLCorrelatedProjectionMatrix(t *testing.T) {
	isolate := os.Getenv("SQL76_SCREEN") == "literal-profile"
	measure := os.Getenv("SQL76_SCREEN") == "heap"
	addTrial := os.Getenv("SQL76_SCREEN") == "add-sites"
	fieldTrial := addTrial || os.Getenv("SQL76_SCREEN") == "field-sites"
	sites := fieldTrial || os.Getenv("SQL76_SCREEN") == "sites"
	if (isolate || measure || sites) && os.Getenv("SQL76_TIMER_ISOLATION") == "1" {
		hatSql.IsolateProjectionTimer(t)
		t.Log("SQL76 timer isolated")
	}
	serial, _ := strconv.Atoi(os.Getenv("SQL76_SERIAL"))
	worker, _ := strconv.Atoi(os.Getenv("SQL76_WORKER"))
	if sites && (runtime.GOMAXPROCS(0) != 1 || runtime.MemProfileRate != 1 || serial <= 0 || worker <= 0 || worker == serial) {
		t.Fatal("use inspect-sql-projection-sites for isolated full profiling")
	}
	if measure && runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("SQL76_SCREEN=heap requires one logical processor")
	}
	seen := make(map[string]bool)
	for tc := range projectionCases {
		n, workers, query := tc.n, tc.workers, tc.query
		label := tc.label()
		if seen[label] {
			t.Fatalf("duplicate projection %s", label)
		}
		seen[label] = true
		if isolate && (n != 1024 || workers != 4 || tc.name != "literal") {
			continue
		}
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
		if isolate {
			profileLiteralFallback(t, run)
		}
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
	if len(seen) != 70 {
		t.Fatalf("got %d projection cases, want 70", len(seen))
	}
}

// Resolve frames only after both snapshots so profile processing cannot
// contribute to the measured interval. Keep process counters independent.
func profileLiteralFallback(t *testing.T, run func()) {
	if runtime.GOMAXPROCS(0) != 1 || runtime.MemProfileRate != 1 {
		t.Fatal("use inspect-sql-literal-profile for isolated profiling")
	}
	n, _ := runtime.MemProfile(nil, true)
	before := make([]runtime.MemProfileRecord, n+512)
	after := make([]runtime.MemProfileRecord, len(before))
	snapshot := func(records []runtime.MemProfileRecord) []runtime.MemProfileRecord {
		for range 3 {
			runtime.GC()
		}
		count, ok := runtime.MemProfile(records, true)
		if !ok {
			t.Fatal("incomplete literal profile")
		}
		return records[:count]
	}
	before = snapshot(before)
	var start, end runtime.MemStats
	runtime.ReadMemStats(&start)
	for range 4 {
		run()
	}
	runtime.ReadMemStats(&end)
	after = snapshot(after)
	type totals struct{ bytes, objects int64 }
	deltas := make(map[[32]uintptr]totals)
	for i, records := range [][]runtime.MemProfileRecord{before, after} {
		sign := int64(2*i - 1)
		for _, r := range records {
			d := deltas[r.Stack0]
			d.bytes += sign * r.AllocBytes
			d.objects += sign * r.AllocObjects
			deltas[r.Stack0] = d
		}
	}
	var query, worker, other totals
	for stack, d := range deltas {
		if d == (totals{}) {
			continue
		}
		if d.bytes <= 0 || d.objects <= 0 {
			t.Fatalf("invalid allocation delta %+v", d)
		}
		record := runtime.MemProfileRecord{Stack0: stack}
		frames := runtime.CallersFrames(record.Stack())
		bucket := &other
		var sqlRoot string
		for {
			frame, more := frames.Next()
			if strings.HasPrefix(frame.Function, "hatrie_cache/hat/hatSql.") {
				sqlRoot = frame.Function
			}
			if !more {
				break
			}
		}
		switch {
		case strings.HasSuffix(sqlRoot, ".ExecuteSQLQueryContext"), strings.HasSuffix(sqlRoot, ".ExecuteSQLQueryParameters"):
			bucket = &query
		case strings.Contains(sqlRoot, ".executeSQLQueryWithMetricsOuter.func"), strings.Contains(sqlRoot, ".wrapSQLSourceWorkers.func"):
			bucket = &worker
		case sqlRoot != "":
			t.Fatalf("unclassified SQL stack %s", sqlRoot)
		}
		bucket.bytes += d.bytes
		bucket.objects += d.objects
	}
	if query.objects == 0 || worker.objects == 0 {
		t.Fatal("missing SQL caller or worker")
	}
	fmt.Printf("literal-profile %d %d %d %d %d %d %d %d\n", query.bytes, query.objects, worker.bytes, worker.objects,
		other.bytes, other.objects, end.TotalAlloc-start.TotalAlloc, end.Mallocs-start.Mallocs)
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
