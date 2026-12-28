package hatSql

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"testing"
)

func TestSQLGroupFieldParity(t *testing.T) {
	field := sqlExpr{kind: "field", qualifier: "src", name: "region", collation: SQLCollationUnicodeCI}
	var rows []sqlExecRow
	for i, v := range []any{"West", nil, "WEST", "East", nil} {
		rows = append(rows, newSQLSingleSourceExecRowAt("src", SQLRow{"region": v}, i))
	}
	for _, by := range [][]sqlExpr{{field}, {field, {kind: "literal", value: int64(1)}}} {
		got, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 3)
		want := [][]sqlExecRow{{rows[0], rows[2]}, {rows[1], rows[4]}, {rows[3]}}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("unexpected groups %v err=%v", got, err)
		}
		if _, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 2); err == nil ||
			err.Error() != "SQL group key limit exceeded: query produced more than 2 groups" {
			t.Fatalf("limit error %v", err)
		}
	}
	failure := sqlEvalError{err: fmt.Errorf("bad group field")}
	rows[1].singleRow["region"] = failure
	if _, err := groupSQLRowsWithLimit(rows, []sqlExpr{field}, &sqlQuery{}, 1); !reflect.DeepEqual(err, failure) {
		t.Fatalf("field error %v", err)
	}
}

func TestSQLGroupKeyParts(t *testing.T) {
	by := []sqlExpr{
		{kind: "field", qualifier: "s", name: "a"},
		{kind: "field", qualifier: "s", name: "b", collation: SQLCollationUnicodeCI},
	}
	var rows []sqlExecRow
	for i, pair := range [][2]any{{1, "West"}, {2, "West"}, {1, nil}, {1, "WEST"}, {1, ""}, {1, nil}} {
		rows = append(rows, newSQLSingleSourceExecRowAt("s", SQLRow{"a": pair[0], "b": pair[1]}, i))
	}
	if got, err := groupSQLRowsWithLimit(nil, by, &sqlQuery{}, 0); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty input %v err=%v", got, err)
	}
	want := [][]sqlExecRow{{rows[0], rows[3]}, {rows[1]}, {rows[2], rows[5]}, {rows[4]}}
	got, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 4)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("composite groups %v err=%v", got, err)
	}
	failure := sqlEvalError{err: fmt.Errorf("second key failed")}
	rows[1].singleRow["b"] = failure
	if _, err := groupSQLRowsWithLimit(rows, by, &sqlQuery{}, 1); !reflect.DeepEqual(err, failure) {
		t.Fatalf("expected second key failure before limit, got %v", err)
	}
}

type groupOrderSource struct {
	rows      []SQLRow
	available bool
	ordered   int
	scans     int
}

func (s *groupOrderSource) ResolveSQLSource(string, string) ([]SQLRow, error) {
	s.scans++
	return s.rows, nil
}

func (s *groupOrderSource) ResolveSQLOrderedSource(name, key, field string, desc, first, last bool) ([]SQLRow, bool, error) {
	s.ordered++
	if name != "CACHE" || key != "items" || field != "id" || desc || first || last {
		return nil, false, fmt.Errorf("unexpected order request")
	}
	if !s.available {
		return nil, false, nil
	}
	return s.rows, true, nil
}

func TestSQLOrderedGroupField(t *testing.T) {
	profile := groupFieldProfile(t)
	orderedGroupCases(t, func(label string, query *CompiledSQLQuery, src *groupOrderSource, workers, distinct int) {
		run := func(t *testing.T) {
			src.ordered, src.scans = 0, 0
			got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{Workers: workers})
			if err != nil || len(got.Rows) != distinct || len(got.Columns) != 2 || got.Columns[0] != "bucket" || got.Columns[1] != "total" {
				t.Fatalf("rows=%d columns=%v err=%v", len(got.Rows), got.Columns, err)
			}
			if src.ordered != 1 || (src.available && src.scans != 0) || (!src.available && src.scans != 1) {
				t.Fatalf("ordered=%d scans=%d", src.ordered, src.scans)
			}
			for i, row := range got.Rows {
				if len(row) != 2 || row["bucket"] != int64(i) || row["total"] != int64(256/distinct) {
					t.Fatalf("group %d: %v", i, row)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLOrderedGroupField(b *testing.B) {
	orderedGroupCases(b, func(label string, query *CompiledSQLQuery, src *groupOrderSource, workers, distinct int) {
		b.Run(label, func(b *testing.B) {
			opts := SQLQueryOptions{Workers: workers}
			src.ordered, src.scans = 0, 0
			b.ReportAllocs()
			for b.Loop() {
				got, err := query.Execute(context.Background(), src, nil, opts)
				if err != nil || len(got.Rows) != distinct {
					b.Fatalf("groups=%d err=%v", len(got.Rows), err)
				}
			}
			if src.ordered != b.N || (src.available && src.scans != 0) || (!src.available && src.scans != b.N) {
				b.Fatalf("ordered=%d scans=%d iterations=%d", src.ordered, src.scans, b.N)
			}
		})
	})
}

func orderedGroupCases(t testing.TB, visit func(string, *CompiledSQLQuery, *groupOrderSource, int, int)) {
	query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS total GROUP BY s.id HAVING COUNT(*) >= 1 ORDER BY s.id")
	if err != nil {
		t.Fatal(err)
	}
	for _, distinct := range []int{4, 256} {
		rows := make([]SQLRow, 256)
		for i := range rows {
			rows[i] = SQLRow{"id": int64(i * distinct / len(rows))}
		}
		for _, path := range []string{"indexed", "fallback"} {
			for _, workers := range []int{0, 4} {
				label := fmt.Sprintf("%s_%d_%d", path, distinct, workers)
				src := &groupOrderSource{rows: rows, available: path == "indexed"}
				visit(label, query, src, workers, distinct)
			}
		}
	}
}

func groupFieldProfile(t *testing.T) bool {
	profile := os.Getenv("SQL_GROUP_QUERY_PROFILE") == "1"
	if profile {
		if runtime.MemProfileRate != 1 || runtime.GOMAXPROCS(0) != 1 {
			t.Fatal("requires full profiling on one P")
		}
		fts135IsolateTimer(t)
		old := debug.SetGCPercent(-1)
		t.Cleanup(func() { debug.SetGCPercent(old) })
	}
	return profile
}

func TestSQLGroupFieldQueries(t *testing.T) {
	profile := groupFieldProfile(t)
	groupFieldCases(t, func(label string, query *CompiledSQLQuery, src SQLSourceResolver, workers, distinct int) {
		run := func(t *testing.T) {
			got, err := query.Execute(context.Background(), src, nil, SQLQueryOptions{Workers: workers})
			if err != nil || len(got.Rows) != distinct || len(got.Columns) != 2 || got.Columns[0] != "bucket" || got.Columns[1] != "total" {
				t.Fatalf("rows=%d columns=%v err=%v", len(got.Rows), got.Columns, err)
			}
			for i, row := range got.Rows {
				if len(row) != 2 || row["bucket"] != int64(i) || row["total"] != int64(256/distinct) {
					t.Fatalf("group %d: %v", i, row)
				}
			}
		}
		if profile {
			profileSQLQueryBatches(t, label, true, func() { run(t) })
		} else {
			t.Run(label, run)
		}
	})
}

func BenchmarkSQLGroupField(b *testing.B) {
	groupFieldCases(b, func(label string, query *CompiledSQLQuery, src SQLSourceResolver, workers, distinct int) {
		b.Run(label, func(b *testing.B) {
			opts := SQLQueryOptions{Workers: workers}
			b.ReportAllocs()
			for b.Loop() {
				got, err := query.Execute(context.Background(), src, nil, opts)
				if err != nil || len(got.Rows) != distinct {
					b.Fatalf("groups=%d err=%v", len(got.Rows), err)
				}
			}
		})
	})
}

func groupFieldCases(t testing.TB, visit func(string, *CompiledSQLQuery, SQLSourceResolver, int, int)) {
	for _, distinct := range []int{4, 256} {
		rows := make([]SQLRow, 256)
		for i := range rows {
			rows[i] = SQLRow{"id": int64(i % distinct)}
		}
		src := SQLSourceResolverFunc(func(string, string) ([]SQLRow, error) { return rows, nil })
		for _, tc := range []struct{ name, key string }{
			{"field", "s.id"}, {"mixed", "s.id, 1"}, {"expr", "s.id + 0"},
		} {
			query, err := CompileSQLQuery("FROM CACHE('items') AS s SELECT s.id AS bucket, COUNT(*) AS total GROUP BY " + tc.key + " HAVING COUNT(*) >= 1")
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			for _, workers := range []int{0, 4} {
				label := fmt.Sprintf("%s_%d_%d", tc.name, distinct, workers)
				visit(label, query, src, workers, distinct)
			}
		}
	}
}

func TestSQLGroupFieldHeap(t *testing.T) {
	if os.Getenv("SQL_GROUP_FIELD_HEAP") != "1" {
		t.Skip("use make inspect-sql-group-field")
	}
	fts135IsolateTimer(t)
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	rows, fields, query := maxGroupKeysBenchmarkInput()
	for _, n := range []int{1, 256} {
		for _, name := range []string{"field", "literal", "mixed"} {
			literal := sqlExpr{kind: "literal", value: int64(1)}
			by := []sqlExpr{literal}
			if name != "literal" {
				by = []sqlExpr{fields[0]}
				if name == "mixed" {
					by = append(by, literal)
				}
			}
			run := func() {
				groups, err := groupSQLRowsWithLimit(rows[:n], by, query, 256)
				if err != nil || len(groups) == 0 {
					t.Fatal(err)
				}
			}
			runtime.GC()
			for range 8 {
				run()
			}
			for range 5 {
				var a, b runtime.MemStats
				runtime.ReadMemStats(&a)
				run()
				runtime.ReadMemStats(&b)
				t.Logf("group-field %s %d %d %d", name, n, b.TotalAlloc-a.TotalAlloc, b.Mallocs-a.Mallocs)
			}
		}
	}
}
