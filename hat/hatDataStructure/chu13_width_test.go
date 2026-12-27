package hatDataStructure

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
)

func TestCHU13Width(t *testing.T) {
	edges := []uint32{0, 1, 127, 128, 16383, 16384, 1<<21 - 1, 1 << 21, 1<<28 - 1, 1 << 28, ^uint32(0)}
	for _, tc := range []struct {
		name string
		ids  []uint32
	}{
		{"empty", nil},
		{"short", []uint32{0, 127, 0}},
		{"pair", []uint32{128, 129}},
		{"edges", edges},
		{"mixed", slices.Repeat(edges, 32)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var want []byte
			for _, id := range tc.ids {
				want = binary.AppendUvarint(want, uint64(id))
			}
			var got []byte
			n := testing.AllocsPerRun(32, func() { got = encodeTokenPhrase(tc.ids) })
			if got == nil || !bytes.Equal(got, want) {
				t.Fatal("phrase encoding changed")
			}
			t.Logf("CHU13S width%s allocs=%.0f len=%d cap=%d", tc.name, n, len(got), cap(got))
		})
	}
}
