package hatSql

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

const recursiveSeed = "WITH RECURSIVE walk(n) AS (FROM VALUES (1) AS v(n) SELECT n "

func TestSQLRecursiveScopeCycleKey(t *testing.T) {
	for _, collation := range []SQLCollation{SQLCollationBinary, SQLCollationUnicodeCI} {
		for _, column := range []string{"n", "item_42", "", "a b", "a\n", "x\"y", "a\\b", "<&>", "Ω", "\xff", "\u2028"} {
			for _, value := range []any{int64(-1 << 63), int64(-1), int64(0), int64(7), int64(1<<63 - 1),
				nil, float64(7), "Å", true, []int{1, 2}, complex(1, 2)} {
				row := SQLRow{column: value, "other": int64(3)}
				want := sqlOutputRowKeyWithCollation(SQLRow{column: value}, collation)
				for _, columns := range [][]string{{column}, {column, column}} {
					got, err := sqlRecursiveCycleKey(row, columns, collation)
					if err != nil || got != want {
						t.Fatalf("%q %T %s key=%q want=%q err=%v", columns, value, collation, got, want, err)
					}
				}
			}
		}
	}
	row := SQLRow{"a": int64(7), "b": "Å"}
	got, err := sqlRecursiveCycleKey(row, []string{"b", "a"}, SQLCollationUnicodeCI)
	if err != nil || got != sqlOutputRowKeyWithCollation(row, SQLCollationUnicodeCI) {
		t.Fatalf("composite key %q err=%v", got, err)
	}
	if _, err := sqlRecursiveCycleKey(row, []string{"missing"}, SQLCollationBinary); err == nil ||
		err.Error() != "column \"missing\" is not projected by the recursive term" {
		t.Fatalf("missing column error %v", err)
	}
}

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

const (
	seedSearch = "SEARCH BREADTH FIRST BY n SET seq "
	seedCycle  = "CYCLE n SET cy "
)

func TestSQLRecursiveScopeSeedIsolation(t *testing.T) {
	const seed = "WITH RECURSIVE walk(n) AS (FROM VALUES (3), (1), (2) AS v(n) SELECT n " +
		"UNION ALL FROM walk WHERE n < 0 SELECT n) "
	for _, clause := range []string{"", seedSearch, seedCycle, seedSearch + seedCycle} {
		q, err := parseSQLQuery(seed + clause + "FROM walk SELECT n")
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
		if err != nil || len(rows) != 3 || !reflect.DeepEqual(rows, last) {
			t.Fatalf("%s rows=%v working table=%v err=%v", clause, rows, last, err)
		}
		for i, row := range rows {
			want := SQLRow{"n": []int64{3, 1, 2}[i]}
			if strings.Contains(clause, seedSearch) {
				want["n"], want["seq"] = int64(i+1), int64(i+1)
			}
			if strings.Contains(clause, seedCycle) {
				want["cy"] = false
			}
			last[i]["n"] = int64(-1)
			last[i] = nil
			if !reflect.DeepEqual(row, want) || !reflect.DeepEqual(rows[i], want) {
				t.Fatalf("%s row %d got %v want %v", clause, i, rows[i], want)
			}
		}
	}
}

func TestSQLRecursiveScopeMappedOwnership(t *testing.T) {
	shared := SQLRow{"original": int64(7), "extra": true}
	result := SQLQueryResult{Columns: []string{"original"}, Rows: []SQLRow{shared, shared, nil}}
	cte := sqlCTE{name: "walk", columns: []string{"n"}}
	rows, err := sqlCTEOutputRows(cte, result)
	want := []SQLRow{{"n": int64(7)}, {"n": int64(7)}, {"n": nil}}
	if err != nil || !reflect.DeepEqual(rows, want) {
		t.Fatalf("mapped seed %v err=%v", rows, err)
	}
	rows[0]["n"] = int64(-1)
	rows[0]["seq"] = int64(1)
	rows[2]["cy"] = false
	rows[0] = nil
	if !reflect.DeepEqual(rows[1], want[1]) || result.Rows[0] == nil || result.Rows[2] != nil ||
		!reflect.DeepEqual(shared, SQLRow{"original": int64(7), "extra": true}) {
		t.Fatal("mapped seed aliases its input or another mapped row")
	}
	cte.columns = nil
	original, err := sqlCTEOutputRows(cte, result)
	if err != nil || len(original) != 3 || &original[0] != &result.Rows[0] {
		t.Fatal("undeclared columns must still be treated as borrowed")
	}
	for _, declaration := range []string{"walk(n)", "walk"} {
		sql := "WITH RECURSIVE " + declaration + " AS (FROM VALUES (1) AS v(n) SELECT n " +
			"UNION ALL FROM walk WHERE n < 3 SELECT n + 1 AS n) FROM walk SELECT n ORDER BY n"
		got, err := ExecuteSQLQuery(sql, nil)
		if err != nil || !reflect.DeepEqual(got.Rows, []SQLRow{{"n": int64(1)}, {"n": int64(2)}, {"n": int64(3)}}) {
			t.Fatalf("%s result %v err=%v", declaration, got.Rows, err)
		}
	}
}

func sqlSeedCases(visit func(label, name, sql string, n, workers int, want int64)) {
	for _, n := range []int{1, 256} {
		values := "FROM VALUES " + strings.Repeat("(7),", n-1) + "(7) AS v(n) SELECT n"
		base := "WITH RECURSIVE walk(n) AS (" + values + " UNION ALL FROM walk WHERE n < 0 SELECT n) "
		for _, tc := range []struct{ name, sql string }{
			{"plain", values + " AS answer"},
			{"wide", base + "FROM walk SELECT n AS answer"},
			{"search", base + seedSearch + "FROM walk SELECT n AS answer"},
			{"cycle", base + seedCycle + "FROM walk SELECT n AS answer"},
			{"both", base + seedSearch + seedCycle + "FROM walk SELECT n AS answer"},
		} {
			for _, workers := range []int{0, 4} {
				visit(fmt.Sprintf("%s_%d_%d", tc.name, n, workers), tc.name, tc.sql, n, workers, 7)
			}
		}
	}
}

func TestSQLRecursiveScopeSeedQueries(t *testing.T) {
	checkScopeQueries(t, sqlSeedCases)
}

func BenchmarkSQLRecursiveSeed(b *testing.B) {
	benchmarkScopeQueries(b, sqlSeedCases)
}

func TestSQLRecursiveScopeMappedConcurrent(t *testing.T) {
	for _, declaration := range []string{"walk(n)", "walk"} {
		t.Run(declaration, func(t *testing.T) {
			query, err := CompileSQLQuery("WITH RECURSIVE " + declaration +
				" AS (FROM VALUES (2), (1) AS v(n) SELECT n UNION ALL FROM walk SELECT n) " +
				seedSearch + seedCycle + "FROM walk SELECT n, seq, cy ORDER BY seq")
			if err != nil {
				t.Fatal(err)
			}
			want := []SQLRow{
				{"n": int64(1), "seq": int64(1), "cy": false},
				{"n": int64(2), "seq": int64(2), "cy": false},
				{"n": int64(1), "seq": int64(3), "cy": true},
				{"n": int64(2), "seq": int64(4), "cy": true},
			}
			for i := range 8 {
				t.Run(fmt.Sprintf("reader%d", i), func(t *testing.T) {
					t.Parallel()
					for range 4 {
						got, err := query.Execute(context.Background(), nil, nil, SQLQueryOptions{Workers: 4, MaxRecursionDepth: 3})
						if err != nil || !reflect.DeepEqual(got.Rows, want) {
							t.Fatalf("recursive rows %v err=%v", got.Rows, err)
						}
						// Callers own their rows even when sharing the compiled query.
						got.Rows[0]["n"] = int64(-1)
						got.Rows[1]["seq"] = int64(-1)
						got.Rows[2]["cy"] = false
						got.Rows[3] = nil
					}
				})
			}
		})
	}
}

func sqlMappedCases(visit func(label, name, sql string, n, workers int, want int64)) {
	sqlSeedCases(func(label, name, sql string, n, workers int, want int64) {
		visit(label, name, sql, n, workers, want)
		if name != "plain" {
			// Keep all other SQL identical so only the column declaration differs.
			visit("borrowed"+label, "borrowed"+name, strings.Replace(sql, "walk(n) AS", "walk AS", 1), n, workers, want)
		}
	})
}

func TestSQLRecursiveScopeMappedQueries(t *testing.T) {
	checkScopeQueries(t, sqlMappedCases)
}

func BenchmarkSQLRecursiveMapped(b *testing.B) {
	benchmarkScopeQueries(b, sqlMappedCases)
}
