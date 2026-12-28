package hatSql

import (
	"reflect"
	"testing"
)

func TestFTS110CopiedOperands(t *testing.T) {
	for _, shape := range []string{"zeroSparse", "zeroDense", "shiftedValues"} {
		t.Run(shape, func(t *testing.T) {
			owner := NewSQLBitmap()
			owner.Add(1)
			copied := owner
			probe := uint32(2)
			if shape == "shiftedValues" {
				owner.Add(2, 3)
				copied = owner
				// Detach the outer slice, then shift the shared sparse payload.
				owner.Add(65536, 131072, 196608, 262144)
				owner.bitmap.Remove(1)
				probe = 0
				if copied.Count() != 3 || copied.Contains(probe) || !reflect.DeepEqual(copied.Values(), []uint32{2, 3, 0}) {
					t.Fatal("expected an unordered payload with the original count")
				}
			} else {
				owner.Add(2)
				if shape == "zeroDense" {
					for i := uint32(3); i <= 8193; i++ {
						owner.Add(i)
					}
				}
				copied.bitmap.Remove(1)
				if copied.Count() != 0 || len(copied.Values()) != 0 || !copied.Contains(probe) {
					t.Fatal("expected a positive probe with empty enumeration")
				}
			}
			for _, present := range []bool{false, true} {
				peer := NewSQLBitmap()
				if present {
					peer.Add(probe)
				}
				for _, op := range []string{"AND", "OR", "XOR"} {
					var want int64
					if shape == "shiftedValues" && op != "AND" {
						want = 3
					} else if present && op == "OR" {
						want = 1
					}
					for side, row := range []Row{{"lhs": copied, "rhs": peer}, {"lhs": peer, "rhs": copied}} {
						q := fts110Query{sql: "BITMAP_COUNT(BITMAP_" + op + "(lhs, rhs))", rows: []Row{row}}
						got, err := q.execute()
						if err != nil || !reflect.DeepEqual(got.Rows, []Row{{"n": want}}) {
							t.Errorf("%s present=%t side=%d got %v err=%v want %d", op, present, side, got.Rows, err, want)
						}
					}
				}
			}
		})
	}
	for _, tc := range []struct {
		name string
		size uint32
		grow bool
	}{
		{"sparse", 3, false},
		{"dense", 8192, false},
		{"sharedWords", 8192, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			owner, peer := NewSQLBitmap(), NewSQLBitmap()
			for i := uint32(0); i < tc.size; i++ {
				owner.Add(i)
				peer.Add(i)
			}
			copied := owner
			if tc.grow {
				// Grow the outer slice while leaving the dense words shared.
				owner.Add(65536, 131072, 196608, 262144)
			}
			owner.Add(tc.size)
			peer.Add(tc.size)
			if copied.Count() != uint64(tc.size) || !copied.Contains(tc.size) {
				t.Fatal("fixture no longer shares members with a stale count")
			}
			for _, op := range []string{"AND", "OR", "XOR"} {
				want := int64(tc.size + 1)
				if op == "XOR" {
					want = 0
				}
				for _, row := range []Row{{"lhs": copied, "rhs": peer}, {"lhs": &peer, "rhs": &copied.bitmap}} {
					q := fts110Query{sql: "BITMAP_COUNT(BITMAP_" + op + "(lhs, rhs))", rows: []Row{row}}
					got, err := q.execute()
					if err != nil || !reflect.DeepEqual(got.Rows, []Row{{"n": want}}) {
						t.Errorf("%s got %v err=%v want %d", op, got.Rows, err, want)
					}
				}
			}
		})
	}
}
