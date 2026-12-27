package hatSql

import (
	"reflect"
	"testing"
)

func TestFTS110CopiedOperands(t *testing.T) {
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
