package hatSql

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
)

func TestSQLParallelProjection(t *testing.T) {
	projectionCases(func(label, sql string, src SQLSourceResolver, workers, count int) {
		t.Run(label, func(t *testing.T) {
			compiled, err := CompileSQLQuery(sql)
			if err != nil {
				t.Fatal(err)
			}
			run := func(w int) SQLQueryResult {
				got, err := compiled.Execute(context.Background(), src, nil, SQLQueryOptions{Workers: w})
				if err != nil || len(got.Rows) != count {
					t.Fatalf("workers=%d rows=%d want=%d err=%v", w, len(got.Rows), count, err)
				}
				return got
			}
			want := run(0)
			got := run(workers)
			if !reflect.DeepEqual(got.Columns, want.Columns) || !reflect.DeepEqual(got.Rows, want.Rows) {
				t.Fatal("projection differs from serial output")
			}
			if strings.Contains(sql, " HAVING ") {
				if !reflect.DeepEqual(got.Columns, []string{"bucket", "total"}) {
					t.Fatalf("unexpected grouped columns %v", got.Columns)
				}
				seen := make(map[int64]bool)
				for _, row := range got.Rows {
					id, ok := row["bucket"].(int64)
					if !ok || id < 0 || id >= 256 || seen[id] || (count == 128 && id%2 != 0) ||
						row["total"] != int64(2-id%2) {
						t.Fatalf("invalid group %v", row)
					}
					seen[id] = true
				}
			}
		})
	})
	const source = "FROM VALUES (5), (2), (1), (2), (7), (4), (4), (4), (6) AS v(n) "
	const grouped = "SELECT n, COUNT(*) AS total GROUP BY n "
	for _, tc := range []struct {
		name, suffix string
		count        int
	}{
		{"all", "SELECT n", 9},
		{"none", grouped + "HAVING COUNT(*) > 3", 0},
		{"gaps", grouped + "HAVING COUNT(*) >= 2", 2},
		{"ordered", grouped + "HAVING COUNT(*) >= 2 ORDER BY total DESC LIMIT 1 OFFSET 1", 1},
		{"distinct", "SELECT DISTINCT n ORDER BY n", 6},
		{"window", "SELECT n, ROW_NUMBER() OVER () AS seq", 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, err := CompileSQLQuery(source + tc.suffix)
			if err != nil {
				t.Fatal(err)
			}
			run := func(workers int) SQLQueryResult {
				got, err := query.Execute(context.Background(), nil, nil, SQLQueryOptions{Workers: workers})
				if err != nil || len(got.Rows) != tc.count {
					t.Fatalf("workers=%d rows=%v err=%v", workers, got.Rows, err)
				}
				return got
			}
			want := run(0)
			for _, workers := range []int{1, 2, 4, 16} {
				got := run(workers)
				if !reflect.DeepEqual(got.Rows, want.Rows) || !reflect.DeepEqual(got.Columns, want.Columns) {
					t.Fatalf("workers=%d got=%v want=%v", workers, got, want)
				}
				if len(got.Rows) > 0 {
					got.Rows[0]["n"] = int64(-1)
					got.Rows[0] = nil
				}
			}
		})
	}
}

func projectionCases(visit func(string, string, SQLSourceResolver, int, int)) {
	typedHitCases(func(label, _, sql string, n, workers int, _ int64) {
		visit(label, sql, typedHitResolver(n), workers, n)
	})
	var rows []SQLRow
	for i := range 256 {
		rows = append(rows, SQLRow{"id": int64(i)})
		if i%2 == 0 {
			rows = append(rows, SQLRow{"id": int64(i)})
		}
	}
	src := SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) { return rows, nil })
	const grouped = "FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS total GROUP BY s.id HAVING COUNT(*) >= "
	for i, name := range []string{"keep", "half", "drop"} {
		for _, workers := range []int{0, 4} {
			visit(fmt.Sprintf("%s_256_%d", name, workers), fmt.Sprintf("%s%d", grouped, i+1), src, workers, 256-i*128)
		}
	}
}

type projectionSite struct{ bytes, objects int64 }

func projectionSites(t *testing.T, lines [2]int) [2]projectionSite {
	for range 3 {
		runtime.GC()
	}
	n, _ := runtime.MemProfile(nil, true)
	records := make([]runtime.MemProfileRecord, n+256)
	n, ok := runtime.MemProfile(records, true)
	if !ok {
		t.Fatal("incomplete projection profile")
	}
	var sites [2]projectionSite
	for _, r := range records[:n] {
		frames := runtime.CallersFrames(r.Stack())
		slot := -1
		for {
			f, more := frames.Next()
			if strings.HasSuffix(f.Function, ".executeSQLQueryWithMetricsOuter") {
				for i, line := range lines {
					if f.Line == line {
						slot = i
					}
				}
			}
			if slot >= 0 && strings.HasSuffix(f.Function, ".fts135ProfileQueries") {
				sites[slot].bytes += r.AllocBytes
				sites[slot].objects += r.AllocObjects
				break
			}
			if !more {
				break
			}
		}
	}
	return sites
}

func TestSQLGroupedProjectionSites(t *testing.T) {
	arm := os.Getenv("SQL_PROJECTION_ARM")
	if arm == "" {
		t.Skip("use make profile-sql-projection-groups")
	}
	if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("requires full profiling on one P")
	}
	var lines [2]int
	for i, key := range []string{"OUTPUT", "SCRATCH"} {
		line, err := strconv.Atoi(os.Getenv("SQL_PROJECTION_" + key))
		if err != nil || line <= 0 {
			t.Fatal("missing allocation site", key)
		}
		lines[i] = line
	}
	fts135IsolateTimer(t)
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	projectionCases(func(label, sql string, src SQLSourceResolver, workers, count int) {
		if !strings.Contains(sql, " HAVING ") {
			return
		}
		query, err := CompileSQLQuery(sql)
		if err != nil {
			t.Fatal(err)
		}
		run := func() {
			got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{Workers: workers})
			if err != nil || len(got.Rows) != count {
				t.Fatalf("%s rows=%d err=%v", label, len(got.Rows), err)
			}
		}
		for batch := range 5 {
			for range 8 {
				run()
			}
			base := projectionSites(t, lines)
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			fts135ProfileQueries(run, 16)
			runtime.ReadMemStats(&after)
			sites := projectionSites(t, lines)
			for i := range sites {
				sites[i].bytes -= base[i].bytes
				sites[i].objects -= base[i].objects
			}
			t.Logf("projection %s %d sites=%d/%d raw=%d/%d", label, batch, sites[0].bytes, sites[1].bytes,
				after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
			var scratch projectionSite
			if workers > 1 && arm != "compact" {
				scratch = sites[0]
			}
			if after.NumGC != before.NumGC || sites[0].objects != 16 || sites[0].bytes <= 0 || sites[1] != scratch {
				t.Fatalf("%s invalid projection batch %v", label, sites)
			}
		}
	})
}

func BenchmarkSQLParallelProjection(b *testing.B) {
	projectionCases(func(label, sql string, src SQLSourceResolver, workers, count int) {
		b.Run(label, func(b *testing.B) {
			compiled, err := CompileSQLQuery(sql)
			if err != nil {
				b.Fatal(err)
			}
			opts := SQLQueryOptions{Workers: workers}
			b.ReportAllocs()
			for b.Loop() {
				got, err := compiled.Execute(context.Background(), src, nil, opts)
				if err != nil || len(got.Rows) != count {
					b.Fatalf("rows=%d err=%v", len(got.Rows), err)
				}
			}
		})
	})
}
