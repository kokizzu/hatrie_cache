package hatSql

import (
	"fmt"
	"reflect"
	"testing"
)

func fts111Operands(shape string) (SQLBitmap, SQLBitmap) {
	a, b := NewSQLBitmap(), NewSQLBitmap()
	if shape == "empty" {
		return a, b
	}
	a.Add(1, 2, ^uint32(0))
	b.Add(2, 3, ^uint32(0))
	for i := uint32(16); i < 8208; i++ {
		if shape == "dense" || shape == "mixed" {
			a.Add(i)
		}
		if shape == "dense" {
			b.Add(i + 4096)
		}
	}
	return a, b
}

func fts111Expr(op string, lhs, rhs, member any) sqlExpr {
	child := sqlExpr{kind: "func", name: "BITMAP_" + op, args: []sqlExpr{
		{kind: "literal", value: lhs}, {kind: "literal", value: rhs},
	}}
	return sqlExpr{kind: "func", name: "BITMAP_CONTAINS", args: []sqlExpr{child, {kind: "literal", value: member}}}
}

func TestFTS111Membership(t *testing.T) {
	for _, shape := range []string{"empty", "sparse", "mixed", "dense"} {
		a, b := fts111Operands(shape)
		beforeA, beforeB := a.bitmap.Snapshot(), b.bitmap.Snapshot()
		for _, op := range []string{"AND", "OR", "XOR"} {
			t.Run(shape+op, func(t *testing.T) {
				combined := sqlCombineBitmaps("BITMAP_"+op, a, b)
				for _, member := range []uint32{0, 1, 2, 3, 4, 16, 8191, 12288, ^uint32(0)} {
					want := combined.Contains(member)
					expr := fts111Expr(op, a, &b.bitmap, member)
					if got := evalSQLExpr(expr, nil, sqlExecRow{}); got != want {
						t.Fatalf("member %d got %#v, want %v", member, got, want)
					}
					query := fmt.Sprintf("SELECT BITMAP_CONTAINS(BITMAP_%s(lhs, rhs), %d) AS hit FROM CACHE('items')", op, member)
					result, err := ExecuteSQLQuery(query, SourceResolverFunc(func(string, string) ([]Row, error) {
						return []Row{{"lhs": a, "rhs": b}}, nil
					}))
					if err != nil || !reflect.DeepEqual(result.Rows, []Row{{"hit": want}}) {
						t.Fatalf("member %d got %#v, %v, want %v", member, result.Rows, err, want)
					}
				}
				expr := fts111Expr(op, a, b, int64(2))
				want := combined.Contains(2)
				n := testing.AllocsPerRun(5, func() {
					if evalSQLExpr(expr, nil, sqlExecRow{}) != want {
						t.Fatal("unstable membership")
					}
				})
				t.Logf("%s%s allocs=%.0f", shape, op, n)
			})
		}
		if !reflect.DeepEqual(beforeA, a.bitmap.Snapshot()) || !reflect.DeepEqual(beforeB, b.bitmap.Snapshot()) {
			t.Fatalf("%s changed input", shape)
		}
	}
}

func TestFTS111Errors(t *testing.T) {
	a, b := fts111Operands("sparse")
	var absent *SQLBitmap
	for _, op := range []string{"AND", "OR", "XOR"} {
		for _, args := range [][3]any{
			{nil, 1, -1}, {"bad", 1, -1}, {a, "bad", nil}, {absent, b, -1},
			{a, b, nil}, {a, b, -1}, {a, b, 1.5}, {a, b, uint64(1) << 32}, {a, b, "1"},
		} {
			expr := fts111Expr(op, args[0], args[1], args[2])
			got := evalSQLExpr(expr, nil, sqlExecRow{})
			// Force materialization before testing the outer function.
			expr.args[0] = sqlExpr{kind: "literal", value: evalSQLExpr(expr.args[0], nil, sqlExecRow{})}
			if want := evalSQLExpr(expr, nil, sqlExecRow{}); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s %#v got %#v, want %#v", op, args, got, want)
			}
		}
	}
}
