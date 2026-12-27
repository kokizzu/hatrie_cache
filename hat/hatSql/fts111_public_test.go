package hatSql

import (
	"context"
	"reflect"
	"testing"
)

type fts111Query struct {
	name, sql string
	row       Row
	params    []any
	want      any
	expr      sqlExpr
}

func (q fts111Query) execute() (SQLQueryResult, error) {
	return ExecuteSQLQueryParameters(context.Background(), "SELECT "+q.sql+" AS hit FROM CACHE('items')",
		SourceResolverFunc(func(string, string) ([]Row, error) { return []Row{q.row}, nil }),
		q.params, SQLQueryOptions{})
}

func fts111Queries() []fts111Query {
	var queries []fts111Query
	for _, shape := range []string{"dense", "mixed", "sparse", "empty"} {
		a, b := fts111Operands(shape)
		for _, op := range []string{"AND", "OR", "XOR"} {
			queries = append(queries, fts111Query{
				name: shape + op,
				sql:  "BITMAP_CONTAINS(BITMAP_" + op + "(lhs, rhs), 2)",
				row:  Row{"lhs": a, "rhs": b},
				want: shape != "empty" && op != "XOR",
				expr: fts111Expr(op, a, b, int64(2)),
			})
		}
	}
	a, b := fts111Operands("mixed")
	row := Row{"lhs": a, "rhs": b, "probe": int64(3)}
	queries = append(queries,
		fts111Query{name: "nested", sql: "BITMAP_CONTAINS(BITMAP_AND(lhs, BITMAP_XOR(lhs, rhs)), 1)", row: row, want: true},
		fts111Query{name: "plain", sql: "BITMAP_CONTAINS(lhs, 3)", row: row, want: false},
		fts111Query{name: "column", sql: "BITMAP_CONTAINS(BITMAP_XOR(lhs, rhs), probe)", row: row, want: true},
		fts111Query{name: "bound", sql: "BITMAP_CONTAINS(BITMAP_AND(lhs, rhs), $1)", row: row, params: []any{int64(2)}, want: true},
	)
	for _, shape := range []string{"dense", "mixed", "sparse"} {
		left, right := fts111Operands(shape)
		if shape == "sparse" {
			// Exercise two full sparse arrays without promoting either one.
			for i := uint32(4); i < 4098; i++ {
				left.Add(i)
				right.Add(i)
			}
		}
		for _, op := range []string{"AND", "OR", "XOR"} {
			queries = append(queries, fts111Query{
				name: shape + "Miss" + op,
				sql:  "BITMAP_CONTAINS(BITMAP_" + op + "(lhs, rhs), 15000)",
				row:  Row{"lhs": left, "rhs": right},
				want: false,
				expr: fts111Expr(op, left, right, int64(15000)),
			})
		}
	}
	return queries
}

func TestFTS111Public(t *testing.T) {
	for _, q := range fts111Queries() {
		t.Run(q.name, func(t *testing.T) {
			check := func(want any) {
				t.Helper()
				got, err := q.execute()
				if err != nil || !reflect.DeepEqual(got.Rows, []Row{{"hit": want}}) {
					t.Fatalf("params %v got %#v, %v, want %#v", q.params, got.Rows, err, want)
				}
			}
			check(q.want)
			if q.params != nil {
				q.params = []any{int64(3)}
				check(false)
				q.params = []any{nil}
				check(nil)
				q.params = []any{int64(2)}
				check(true)
			}
		})
	}
}

var (
	fts111Value any
	fts111Rows  SQLQueryResult
	fts111Err   error
)

func BenchmarkFTS111Membership(b *testing.B) {
	for _, q := range fts111Queries() {
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			if q.expr.kind != "" {
				for i := 0; i < b.N; i++ {
					fts111Value = evalSQLExpr(q.expr, nil, sqlExecRow{})
				}
				return
			}
			for i := 0; i < b.N; i++ {
				fts111Rows, fts111Err = q.execute()
			}
		})
	}
}
