package hatSql

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

const recursiveSeed = "WITH RECURSIVE walk(n) AS (FROM VALUES (1) AS v(n) SELECT n "

func TestSQLRecursiveScopeOwnership(t *testing.T) {
	for _, depth := range []int{1, 4} {
		sql := recursiveSeed + fmt.Sprintf("UNION ALL FROM walk WHERE n < %d SELECT n + 1 AS n) FROM walk SELECT n", depth)
		q, err := parseSQLQuery(sql)
		if err != nil {
			t.Fatal(err)
		}
		control, cancel, err := newSQLExecutionControl(context.Background(), SQLQueryOptions{})
		if err != nil {
			t.Fatal(err)
		}
		scope := map[string][]SQLRow{}
		rows, err := executeSQLRecursiveCTE(q.ctes[0], nil, scope, nil, control, 10)
		cancel()
		last := scope[q.ctes[0].name]
		if err != nil || len(rows) != depth || len(last) != 1 || last[0]["n"] != int64(depth) {
			t.Fatalf("depth %d rows=%v scope=%v err=%v", depth, rows, scope, err)
		}
		last[0]["n"] = int64(-1)
		for i, row := range rows {
			if row["n"] != int64(i+1) {
				t.Fatalf("working table aliases result at %d: %v", i, row)
			}
		}
	}
}

func TestSQLRecursiveScopeSemantics(t *testing.T) {
	const repeat = "UNION ALL FROM walk SELECT n) "
	const step = "UNION ALL FROM walk WHERE n < 3 SELECT n + 1 AS n) "
	const read = "FROM walk SELECT n"
	for _, tc := range []struct {
		sql  string
		opts SQLQueryOptions
		want string
	}{
		{repeat + read, SQLQueryOptions{DetectRecursiveCycles: true}, "detected a cycle at depth 1"},
		{step + read, SQLQueryOptions{MaxRecursionDepth: 1}, "recursion depth 2 exceeds maximum 1"},
		{step + read, SQLQueryOptions{MaxRows: 2}, "exceeds the 2 row limit"},
	} {
		_, err := ExecuteSQLQueryContext(context.Background(), recursiveSeed+tc.sql, nil, tc.opts)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("expected %q, got %v", tc.want, err)
		}
	}
	got, err := ExecuteSQLQuery(recursiveSeed+"UNION FROM walk SELECT n) "+read, nil)
	if err != nil || !reflect.DeepEqual(got.Rows, []SQLRow{{"n": int64(1)}}) {
		t.Fatalf("distinct union: %v %v", got.Rows, err)
	}
	got, err = ExecuteSQLQuery(recursiveSeed+repeat+"SEARCH BREADTH FIRST BY n SET seq CYCLE n SET cy FROM walk SELECT n, seq, cy ORDER BY seq", nil)
	want := []SQLRow{{"n": int64(1), "seq": int64(1), "cy": false}, {"n": int64(1), "seq": int64(2), "cy": true}}
	if err != nil || !reflect.DeepEqual(got.Rows, want) {
		t.Fatalf("search and cycle: %v %v", got.Rows, err)
	}
}

func sqlRecursiveCases(visit func(label, name, sql string, n, workers int, want int64)) {
	for _, n := range []int{1, 256} {
		values := "FROM VALUES " + strings.Repeat("(7),", n-1) + "(7) AS v(n) SELECT n"
		for _, tc := range []struct{ name, sql string }{
			{"plain", values + " AS answer"},
			{"wide", "WITH RECURSIVE walk(n) AS (" + values + " UNION ALL FROM walk WHERE n < 0 SELECT n) FROM walk SELECT n AS answer"},
			{"deep", recursiveSeed + fmt.Sprintf("UNION ALL FROM walk WHERE n < %d SELECT n + 1 AS n) FROM walk SELECT 7 AS answer", n)},
		} {
			for _, workers := range []int{0, 4} {
				visit(fmt.Sprintf("%s_%d_%d", tc.name, n, workers), tc.name, tc.sql, n, workers, 7)
			}
		}
	}
}

func TestSQLRecursiveScopeQueries(t *testing.T) {
	checkScopeQueries(t, sqlRecursiveCases)
}

func BenchmarkSQLRecursiveScope(b *testing.B) {
	benchmarkScopeQueries(b, sqlRecursiveCases)
}
