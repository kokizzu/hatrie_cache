package hatSql

import (
	"reflect"
	"testing"
)

func TestFTS110Containers(t *testing.T) {
	dense, retained, sparse := NewSQLBitmap(), NewSQLBitmap(), NewSQLBitmap()
	for i := uint32(0); i < 8192; i++ {
		dense.Add(i)
		retained.Add(i)
	}
	for i := uint32(4096); i < 8192; i++ {
		retained.bitmap.Remove(i)
	}
	sparse.Add(0, 1, 63, 64, 127, 4095, 4096, 8191, 8192, 65535)
	high, crossing := NewSQLBitmap(), NewSQLBitmap()
	high.Add(65536, 65537, 65599)
	crossing.Add(63, 65535, 65536, 65537, ^uint32(0))
	for _, tc := range []struct {
		name string
		a, b SQLBitmap
	}{
		{"mixed", sparse, dense},
		{"retained", retained, sparse},
		{"different", high, sparse},
		{"crossing", crossing, high},
		{"self", sparse, sparse},
		{"empty", NewSQLBitmap(), dense},
		{"multi", crossing, crossing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := tc.a, tc.b
			beforeA, beforeB := a.bitmap.Snapshot(), b.bitmap.Snapshot()
			for _, op := range []string{"AND", "OR", "XOR"} {
				want := int64(sqlCombineBitmaps("BITMAP_"+op, a, b).Count())
				for _, expr := range []sqlExpr{fts110CountExpr(op, a, b), fts110CountExpr(op, &b.bitmap, &a)} {
					if got := evalSQLExpr(expr, nil, sqlExecRow{}); got != want {
						t.Fatalf("%s got %v, want %d", op, got, want)
					}
				}
				expr := fts110CountExpr(op, a, b)
				n := testing.AllocsPerRun(5, func() {
					if evalSQLExpr(expr, nil, sqlExecRow{}) != want {
						t.Fatal("unstable count")
					}
				})
				t.Logf("containers %s%s allocs=%.0f", tc.name, op, n)
			}
			if !reflect.DeepEqual(beforeA, a.bitmap.Snapshot()) || !reflect.DeepEqual(beforeB, b.bitmap.Snapshot()) {
				t.Fatal("count changed an operand")
			}
		})
	}
}
