package hatSql

import (
	"fmt"
	"reflect"
	"testing"
)

func fts110CountExpr(op string, a, b any) sqlExpr {
	inner := sqlExpr{kind: "func", name: "BITMAP_" + op, args: []sqlExpr{
		{kind: "literal", value: a}, {kind: "literal", value: b},
	}}
	return sqlExpr{kind: "func", name: "BITMAP_COUNT", args: []sqlExpr{inner}}
}

func TestFTS110Count(t *testing.T) {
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
			t.Run(tc.name+"/"+op, func(t *testing.T) {
				want := map[string]int64{"AND": common, "OR": sum - common, "XOR": sum - 2*common}[op]
				expr := fts110CountExpr(op, a, b)
				run := func() any { return evalSQLExpr(expr, nil, sqlExecRow{}) }
				if got := run(); got != want {
					t.Fatalf("count = %#v, want %d", got, want)
				}
				if got := evalSQLExpr(fts110CountExpr(op, &b.bitmap, &a), nil, sqlExecRow{}); got != want {
					t.Fatalf("reversed pointers = %#v, want %d", got, want)
				}
				beforeA, beforeB := a.bitmap.Snapshot(), b.bitmap.Snapshot()
				allocs := testing.AllocsPerRun(5, func() {
					if run() != want {
						t.Fatal("unstable count")
					}
				})
				t.Logf("allocs=%.0f", allocs)
				if !reflect.DeepEqual(beforeA, a.bitmap.Snapshot()) || !reflect.DeepEqual(beforeB, b.bitmap.Snapshot()) {
					t.Fatal("input mutated")
				}
			})
		}
	}
}

func TestFTS110CountErrors(t *testing.T) {
	var typedNil *SQLBitmap
	for _, op := range []string{"AND", "OR", "XOR"} {
		for _, args := range [][2]any{{nil, 1}, {"first", 1}, {NewSQLBitmap(), "second"}, {typedNil, nil}, {nil, NewSQLBitmap()}} {
			expr := fts110CountExpr(op, args[0], args[1])
			// Materializing the child independently preserves the original error path.
			want := evalSQLExpr(expr.args[0], nil, sqlExecRow{})
			got := evalSQLExpr(expr, nil, sqlExecRow{})
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("%s %T/%T got %#v, want %#v", op, args[0], args[1], got, want)
			}
		}
		expr := fts110CountExpr(op, nil, nil)
		expr.args[0].args = nil
		got := evalSQLExpr(expr, nil, sqlExecRow{})
		if err := sqlExpressionError(got); err == nil || err.Error() != fmt.Sprintf("BITMAP_%s expects exactly two arguments", op) {
			t.Fatalf("arity error = %#v", got)
		}
	}
}
