package hatDataStructure

import (
	"slices"
	"testing"

	json "github.com/goccy/go-json"
)

func TestFenwickTreeEncodedSize(t *testing.T) {
	updated := func(indices ...uint64) FenwickTree {
		t.Helper()
		tree, err := NewFenwickTree(4)
		if err != nil {
			t.Fatal(err)
		}
		for i, index := range indices {
			if _, ok := tree.Add(index, []int64{7, -7}[i]); !ok {
				t.Fatal("update failed")
			}
		}
		return tree
	}
	for _, tc := range []struct {
		name string
		tree FenwickTree
		wire string
	}{
		{"zero", FenwickTree{}, `{"size":0,"total":0,"tree":[]}`},
		{"lazy", updated(), `{"size":4,"total":0,"tree":[]}`},
		{"cancelled", updated(0, 0), `{"size":4,"updates":2,"total":0,"tree":[]}`},
		{"allocated-zero", FenwickTree{size: 4, tree: make([]int64, 5)}, `{"size":4,"total":0,"tree":[]}`},
		{"balanced", updated(0, 2), `{"size":4,"updates":2,"total":0,"tree":[0,7,7,-7,0]}`},
		{"last", updated(3), `{"size":4,"updates":1,"total":7,"tree":[0,0,0,0,7]}`},
		{"limits", FenwickTree{size: 1, updates: ^uint64(0), total: minFenwickTreeInt64, tree: []int64{0, minFenwickTreeInt64}},
			`{"size":1,"updates":18446744073709551615,"total":-9223372036854775808,"tree":[0,-9223372036854775808]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tree := tc.tree
			before := slices.Clone(tree.tree)
			snap := tree.Snapshot()
			data, err := json.Marshal(snap)
			if err != nil || string(data) != tc.wire {
				t.Fatalf("snapshot got %s (%v), want %s", data, err, tc.wire)
			}
			info := tree.Info()
			want := int64(len(tc.wire))
			if tree.EncodedSize() != want || info.EncodedBytes != want || info.TreeBytes != uint64(len(before))*8 {
				t.Fatalf("unexpected size metadata %+v, want %d encoded bytes", info, want)
			}
			if !slices.Equal(tree.tree, before) {
				t.Fatal("size query modified the source")
			}
			if tree.size == 0 {
				return // The zero value has a wire form but cannot be restored.
			}
			restored, err := NewFenwickTreeFromSnapshot(snap)
			if err != nil || restored.EncodedSize() != want || restored.BackingLength() != len(snap.Tree) {
				t.Fatalf("restore changed size or backing length: %v", err)
			}
			if len(snap.Tree) > 0 {
				snap.Tree[1]++
				if !slices.Equal(tree.tree, before) || !slices.Equal(restored.tree, before) {
					t.Fatal("snapshot aliases source or restored tree")
				}
				other := tree.Snapshot()
				tree.tree[1]++
				if !slices.Equal(other.Tree, before) {
					t.Fatal("source mutation changed a previous snapshot")
				}
			}
		})
	}
}
