package hatSql

import (
	"context"
	"fmt"
	"reflect"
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
