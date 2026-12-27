package hatSql

import (
	"reflect"
	"testing"
)

type fts110Query struct {
	name, sql string
	rows      []Row
	want      any
	failure   string
	expr      sqlExpr
}

func (q fts110Query) resolve(string, string) ([]Row, error) { return q.rows, nil }

func fts110Queries() []fts110Query {
	var queries []fts110Query
	for _, tc := range []struct {
		name                string
		start, offset, size uint32
	}{
		{"overlap", 0, 2048, 8192},
		{"same", 0, 0, 4097},
		{"disjoint", 0, 32768, 32768},
		{"maximum", 0xffffe000, 4095, 4097},
		{"differentHigh", 0, 65536, 4097},
		{"crossing", 64000, 2, 8192},
		{"sparse", 0, 2, 4096},
		{"empty", 0, 0, 0},
	} {
		a, b := NewSQLBitmap(), NewSQLBitmap()
		for i := uint32(0); i < tc.size; i++ {
			a.Add(tc.start + i)
			b.Add(tc.start + tc.offset + i)
		}
		common := max(int64(tc.size)-int64(tc.offset), 0)
		sum := 2 * int64(tc.size)
		for _, op := range []string{"AND", "OR", "XOR"} {
			queries = append(queries, fts110Query{
				name: tc.name + op,
				sql:  "BITMAP_COUNT(BITMAP_" + op + "(lhs, rhs))",
				rows: []Row{{"lhs": a, "rhs": b}},
				want: map[string]int64{"AND": common, "OR": sum - common, "XOR": sum - 2*common}[op],
				expr: fts110CountExpr(op, a, b),
			})
		}
	}
	dense, sparse := NewSQLBitmap(), NewSQLBitmap()
	for i := uint32(0); i < 8192; i++ {
		dense.Add(i)
	}
	sparse.Add(0, 8191, 8192)
	rows := []Row{{"lhs": dense, "rhs": sparse}}
	queries = append(queries,
		fts110Query{name: "mixed", sql: "BITMAP_COUNT(BITMAP_AND(lhs, rhs))", rows: rows, want: int64(2)},
		fts110Query{name: "reverse", sql: "BITMAP_COUNT(BITMAP_XOR(rhs, lhs))", rows: rows, want: int64(8191)},
		fts110Query{name: "nested", sql: "BITMAP_COUNT(BITMAP_OR(lhs, BITMAP_XOR(lhs, rhs)))", rows: rows, want: int64(8193)},
		fts110Query{name: "plain", sql: "BITMAP_COUNT(lhs)", rows: rows, want: int64(8192)},
		fts110Query{name: "filter", sql: "BITMAP_COUNT(BITMAP_AND(BITMAP_AGG(v) FILTER (WHERE v <= 2), BITMAP_AGG(v) FILTER (WHERE v >= 2)))",
			rows: []Row{{"v": int64(1)}, {"v": int64(2)}, {"v": int64(2)}, {"v": int64(3)}}, want: int64(1)},
		fts110Query{name: "null", sql: "BITMAP_COUNT(BITMAP_OR(lhs, rhs))", rows: []Row{{"lhs": nil, "rhs": dense}}},
		fts110Query{name: "diagnostic", sql: "BITMAP_COUNT(BITMAP_OR(lhs, rhs))", rows: []Row{{"lhs": nil, "rhs": int64(9)}},
			failure: "expected bitmap value, got int64"},
		fts110Query{name: "leftError", sql: "BITMAP_COUNT(BITMAP_AND(lhs, rhs))", rows: []Row{{"lhs": "bad", "rhs": int64(9)}},
			failure: "expected bitmap value, got string"},
	)
	for _, tc := range fts110MultiPairs() {
		for _, op := range []string{"AND", "OR", "XOR"} {
			queries = append(queries, fts110Query{
				name: tc.name + op,
				sql:  "BITMAP_COUNT(BITMAP_" + op + "(lhs, rhs))",
				rows: []Row{{"lhs": tc.l, "rhs": tc.r}},
				want: int64(sqlCombineBitmaps("BITMAP_"+op, tc.l, tc.r).Count()),
				expr: fts110CountExpr(op, tc.l, tc.r),
			})
		}
	}
	return queries
}

func (q fts110Query) execute() (SQLQueryResult, error) {
	return ExecuteSQLQuery("SELECT "+q.sql+" AS n FROM CACHE('items')", SourceResolverFunc(q.resolve))
}

func TestFTS110Public(t *testing.T) {
	for _, q := range fts110Queries() {
		t.Run(q.name, func(t *testing.T) {
			result, err := q.execute()
			if q.failure != "" {
				if err == nil || err.Error() != q.failure {
					t.Fatalf("error = %T %v, want %q", err, err, q.failure)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(result.Rows, []Row{{"n": q.want}}) {
				t.Fatalf("rows = %#v, err = %v, want %#v", result.Rows, err, q.want)
			}
		})
	}
}

var (
	fts110Value any
	fts110Rows  SQLQueryResult
	fts110Err   error
)

func BenchmarkFTS110Count(b *testing.B) {
	for _, q := range fts110Queries() {
		b.Run(q.name, func(b *testing.B) {
			b.ReportAllocs()
			if q.expr.kind != "" {
				for i := 0; i < b.N; i++ {
					fts110Value = evalSQLExpr(q.expr, nil, sqlExecRow{})
				}
				return
			}
			for i := 0; i < b.N; i++ {
				fts110Rows, fts110Err = q.execute()
			}
		})
	}
}
