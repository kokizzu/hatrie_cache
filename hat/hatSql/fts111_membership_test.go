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

func TestFTS111CopiedOperands(t *testing.T) {
	t.Run("crossed", func(t *testing.T) {
		// Probe zero. Rows and columns cover all four combinations of
		// direct membership and enumeration, including equal-length AND ties.
		miss, hit := NewSQLBitmap(), NewSQLBitmap()
		miss.Add(1, 2, 3)
		hit.Add(0, 2, 3)
		owner := NewSQLBitmap()
		owner.Add(1, 2, 3)
		shifted := owner
		owner.Add(65536, 131072, 196608, 262144)
		owner.bitmap.Remove(1)
		owner = NewSQLBitmap()
		owner.Add(1)
		hidden := owner
		owner.Add(0)
		hidden.bitmap.Remove(1)
		if shifted.Contains(0) || !reflect.DeepEqual(shifted.Values(), []uint32{2, 3, 0}) ||
			!hidden.Contains(0) || len(hidden.Values()) != 0 {
			t.Fatal("copied views no longer disagree with enumeration")
		}
		views := []SQLBitmap{miss, hit, shifted, hidden}
		for _, tc := range []struct {
			op   string
			want [4]string
		}{
			{"AND", [4]string{"0000", "0100", "0100", "0000"}},
			{"OR", [4]string{"0110", "1111", "1111", "0110"}},
			{"XOR", [4]string{"0110", "1010", "1110", "0000"}},
		} {
			for i, lhs := range views {
				for j, rhs := range views {
					q := fts111Query{
						sql: "BITMAP_CONTAINS(BITMAP_" + tc.op + "(lhs, rhs), 0)",
						row: Row{"lhs": lhs, "rhs": &rhs.bitmap},
					}
					got, err := q.execute()
					want := tc.want[i][j] == '1'
					if err != nil || !reflect.DeepEqual(got.Rows, []Row{{"hit": want}}) {
						t.Errorf("%s [%d,%d] got %v err=%v want %v", tc.op, i, j, got.Rows, err, want)
					}
				}
			}
		}
	})
	for _, shape := range []string{"keys", "values", "zeroCount"} {
		t.Run(shape, func(t *testing.T) {
			owner := NewSQLBitmap()
			var copied SQLBitmap
			var probe uint32
			switch shape {
			case "zeroCount":
				// A shallow Roaring copy has its own count but shares the
				// first container. Values skips it when the count hits zero.
				owner.Add(1)
				copied = owner
				owner.Add(2)
				copied.bitmap.Remove(1)
				probe = 2
				if copied.Count() != 0 || len(copied.Values()) != 0 || !copied.Contains(probe) {
					t.Fatal("expected positive probe with empty enumeration")
				}
			case "keys":
				owner.Add(65536, 131072)
				copied = owner
				owner.bitmap.Remove(65536)
				probe = 131072
			case "values":
				owner.Add(1, 2, 3)
				copied = owner
				// Detach the outer slice, then shift the shared sparse values.
				owner.Add(65536, 131072, 196608, 262144)
				owner.bitmap.Remove(1)
			}
			if shape != "zeroCount" && copied.Contains(probe) {
				t.Fatal("fixture requires a missed direct probe")
			}
			for _, present := range []bool{false, true} {
				peer := NewSQLBitmap()
				if present {
					peer.Add(probe)
				}
				for _, pair := range [][2]SQLBitmap{{copied, peer}, {peer, copied}} {
					for _, op := range []string{"AND", "OR", "XOR"} {
						want := sqlCombineBitmaps("BITMAP_"+op, pair[0], pair[1]).Contains(probe)
						q := fts111Query{
							sql: fmt.Sprintf("BITMAP_CONTAINS(BITMAP_%s(lhs, rhs), %d)", op, probe),
							row: Row{"lhs": pair[0], "rhs": &pair[1].bitmap},
						}
						got, err := q.execute()
						if err != nil || !reflect.DeepEqual(got.Rows, []Row{{"hit": want}}) {
							t.Errorf("%s peer=%v got %v err=%v want %v", op, present, got.Rows, err, want)
						}
					}
				}
			}
		})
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
