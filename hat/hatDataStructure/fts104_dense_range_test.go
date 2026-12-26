package hatDataStructure

import (
	"reflect"
	"testing"
)

func fts104Range(first uint32, count int) []uint32 {
	rows := make([]uint32, count)
	for i := range rows {
		rows[i] = first + uint32(i)
	}
	return rows
}

func TestFTS104DenseRange(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first uint32
		count int
	}{
		{"sparse", 1, 4096},
		{"promotion", 63, 4097},
		{"aligned", 64, 8192},
		{"unaligned", 65, 8194},
		{"nearlyFull", 1, 65535},
		{"full", 0, 65536},
		{"last", 0xffff0000, 65536},
		{"crossing", 0xffff, 8192},
		{"wrap", 0xfffffff0, 8192},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := fts104Range(tc.first, tc.count)
			want := NewRoaringBitmap()
			for _, row := range rows {
				want.Add(row)
			}
			got := NewRoaringBitmap()
			if added := got.Add(rows[0], rows[1:]...); added != tc.count {
				t.Fatalf("added %d, want %d", added, tc.count)
			}
			check := func() {
				t.Helper()
				if got.Info() != want.Info() || !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) ||
					!reflect.DeepEqual(got.Values(), want.Values()) {
					t.Fatal("bulk result differs from scalar insertion")
				}
				visited := 0
				got.VisitContainers(func(key uint16, n uint32, values []uint16, words []uint64) bool {
					ref := want.containers[visited]
					if key != ref.key || n != ref.cardinality || !reflect.DeepEqual(values, ref.values) ||
						(ref.bits == nil && words != nil) || (ref.bits != nil && !reflect.DeepEqual(words, ref.bits[:])) {
						t.Fatal("visitor payload differs")
					}
					visited++
					return true
				})
				if visited != want.ContainerCount() {
					t.Fatal("container count differs")
				}
			}
			check()
			if got.Add(rows[0], rows[1:]...) != 0 {
				t.Fatal("duplicate batch changed membership")
			}
			middle := rows[len(rows)/2]
			got.Remove(middle)
			want.Remove(middle)
			check()
			rows[len(rows)/2] = rows[0]
			// At 4096, fresh insertion is sparse but removal after
			// promotion above leaves the same membership dense.
			want = NewRoaringBitmap()
			for _, row := range rows {
				want.Add(row)
			}
			got = NewRoaringBitmap()
			if got.Add(rows[0], rows[1:]...) != tc.count-1 {
				t.Fatal("interior duplicate not detected")
			}
			check()
		})
	}
}

func TestFTS104AllocationProfile(t *testing.T) {
	for _, size := range []int{1, 4096, 4097, 8192, 65536} {
		rows := fts104Range(0, size)
		measure := func(shape string) {
			t.Helper()
			var result RoaringBitmap
			allocs := testing.AllocsPerRun(10, func() {
				result = NewRoaringBitmap()
				result.Add(rows[0], rows[1:]...)
			})
			if result.Count() != uint64(size) {
				t.Fatalf("unexpected cardinality %d", result.Count())
			}
			t.Logf("shape=%s size=%d allocations=%.0f", shape, size, allocs)
		}
		measure("ascending")
		if size > 1 {
			rows[size-1], rows[size-2] = rows[size-2], rows[size-1]
			measure("lateSwap")
		}
	}
}
