package hatSql

import (
	"reflect"
	"testing"
)

func TestFTS110MultiPublicCounts(t *testing.T) {
	// Independent expected counts in AND, OR, XOR order.
	want := map[string][3]int64{
		"four":     {4100, 24578, 20478},
		"late":     {1, 6, 5},
		"alias":    {12291, 12291, 0},
		"mixed":    {2, 16389, 16387},
		"fallback": {3, 12293, 12290},
	}
	queries := fts110Queries()
	if len(queries) != 47 {
		t.Fatalf("got %d queries, want 32 original and 15 multi-container", len(queries))
	}
	for shape, counts := range want {
		for i, op := range []string{"AND", "OR", "XOR"} {
			name := shape + op
			found := 0
			for _, q := range queries {
				if q.name == name {
					found++
					if q.want != counts[i] || q.expr.kind == "" {
						t.Fatalf("%s expected %d and a prebuilt evaluator expression, got %v", name, counts[i], q.want)
					}
				}
			}
			if found != 1 {
				t.Fatalf("%s appears %d times", name, found)
			}
		}
	}
}

type fts110MultiPair struct {
	name string
	l, r SQLBitmap
}

func fts110MultiPairs() []fts110MultiPair {
	a, b := NewSQLBitmap(), NewSQLBitmap()
	for i := uint32(0); i < 8192; i++ {
		a.Add(i, 65536+i)
		b.Add(i+4096, 131072+i)
	}
	for i := uint32(0); i < 4096; i++ {
		a.bitmap.Remove(65536 + i)
	}
	a.Add(131072, 131136, ^uint32(0))
	b.Add(65536, 69632, ^uint32(0))
	sparse, other, five := NewSQLBitmap(), NewSQLBitmap(), NewSQLBitmap()
	sparse.Add(1, 65535, 65536, ^uint32(0))
	other.Add(2, 65537, ^uint32(0))
	five.Add(1, 65536, 131072, 196608, ^uint32(0))
	return []fts110MultiPair{
		{"four", a, b},
		{"late", sparse, other},
		{"alias", a, a},
		{"mixed", b, sparse},
		{"fallback", a, five},
	}
}

func TestFTS110Multi(t *testing.T) {
	for _, tc := range fts110MultiPairs() {
		t.Run(tc.name, func(t *testing.T) {
			l, r := tc.l, tc.r
			beforeL, beforeR := l.bitmap.Snapshot(), r.bitmap.Snapshot()
			for _, op := range []string{"AND", "OR", "XOR"} {
				want := int64(sqlCombineBitmaps("BITMAP_"+op, l, r).Count())
				expr := fts110CountExpr(op, l, r)
				for _, e := range []sqlExpr{expr, fts110CountExpr(op, &r.bitmap, &l)} {
					if got := evalSQLExpr(e, nil, sqlExecRow{}); got != want {
						t.Fatalf("%s got %v, want %d", op, got, want)
					}
				}
				n := testing.AllocsPerRun(5, func() {
					if evalSQLExpr(expr, nil, sqlExecRow{}) != want {
						t.Fatal("unstable count")
					}
				})
				t.Logf("multi %s%s allocs=%.0f", tc.name, op, n)
			}
			if !reflect.DeepEqual(beforeL, l.bitmap.Snapshot()) || !reflect.DeepEqual(beforeR, r.bitmap.Snapshot()) {
				t.Fatal("count changed an operand")
			}
		})
	}
}
