package hatSql

import (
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
