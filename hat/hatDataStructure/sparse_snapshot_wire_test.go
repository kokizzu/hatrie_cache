package hatDataStructure

import (
	"encoding/base64"
	"encoding/binary"
	"os"
	"reflect"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
)

func TestSparseBitsetSnapshotWire(t *testing.T) {
	for _, tc := range []struct {
		name   string
		counts []int
	}{
		{"empty", nil},
		{"singleton", []int{1}},
		{"pair", []int{2}},
		{"promoted", []int{3}},
		{"array-limit", []int{4096}},
		{"bitmap", []int{4097}},
		{"mixed", []int{1, 2, 3, 4096, 4097}},
		{"singletons-256", slices.Repeat([]int{1}, 256)},
		{"pairs-256", slices.Repeat([]int{2}, 256)},
		{"distinct", slices.Repeat([]int{1}, 256)},
		{"alternating", slices.Repeat([]int{2}, 256)},
		{"pair-tail", slices.Repeat([]int{2}, 256)},
		{"count-change", []int{1, 1, 2, 2, 1, 3, 1, 4097, 1, 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := NewSparseBitset()
			want := SparseBitsetSnapshot{Containers: make([]SparseBitsetContainerSnapshot, len(tc.counts))}
			for i, n := range tc.counts {
				key := SparseBitsetMaxContainerKey - uint64(len(tc.counts)-1-i)
				c := SparseBitsetContainerSnapshot{Key: key, Cardinality: uint32(n)}
				var raw []byte
				if n > 4096 {
					raw = make([]byte, 8192)
				}
				for j := range n {
					low := uint16(0x1234 + j)
					if j == n-1 {
						low = 65535
					}
					switch tc.name {
					case "distinct", "pair-tail":
						if j == n-1 {
							low -= uint16(i)
						}
					case "alternating":
						if j == 0 {
							low += uint16(i % 2)
						}
					case "count-change":
						low = uint16(j)
					}
					set.Add(key<<16 | uint64(low))
					if n > 4096 {
						raw[low/8] |= 1 << (low % 8)
					} else {
						raw = binary.LittleEndian.AppendUint16(raw, low)
					}
				}
				if n > 4096 {
					c.Kind, c.Bits = "bitmap", base64.StdEncoding.EncodeToString(raw)
				} else {
					c.Kind, c.Values = "array", base64.StdEncoding.EncodeToString(raw)
				}
				want.Containers[i] = c
				want.Cardinality += uint64(n)
			}
			got := set.Snapshot()
			for i, container := range set.containers {
				if container.Snapshot() != want.Containers[i] {
					t.Fatalf("individual container %d differs", i)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("snapshot metadata, order or padded bytes differ")
			}
			restored, err := NewSparseBitsetFromSnapshot(got)
			if err != nil || !slices.Equal(restored.Values(), set.Values()) {
				t.Fatalf("round trip mismatch, err=%v", err)
			}
			allocs := testing.AllocsPerRun(100, func() { got = set.Snapshot() })
			if os.Getenv("HATRIE_SPARSE_SNAPSHOT_HEAP") == "1" {
				checkSparseSnapshotHeap(t, tc.name, set, want)
			}
			set.Remove(^uint64(0))
			set.Add(0)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("mutation changed saved snapshot")
			}
			t.Logf("snapshot allocations=%g", allocs)
		})
	}
}

func checkSparseSnapshotHeap(t *testing.T, name string, set SparseBitset, want SparseBitsetSnapshot) {
	if runtime.GOMAXPROCS(0) != 1 {
		t.Fatal("heap comparison requires one P")
	}
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	var results [100]SparseBitsetSnapshot
	var before, after runtime.MemStats
	var allocations, allocated [6]uint64
	for sample := range allocations {
		runtime.GC()
		if !reflect.DeepEqual(set.Snapshot(), want) {
			t.Fatal("warmup changed snapshot")
		}
		runtime.ReadMemStats(&before)
		for i := range results {
			results[i] = set.Snapshot()
		}
		runtime.ReadMemStats(&after)
		if before.NumGC != after.NumGC {
			t.Fatal("GC ran during heap measurement")
		}
		allocations[sample] = after.Mallocs - before.Mallocs
		allocated[sample] = after.TotalAlloc - before.TotalAlloc
		for i := range results {
			if !reflect.DeepEqual(results[i], want) {
				t.Fatalf("sample %d snapshot %d differs", sample, i)
			}
		}
	}
	for i := range allocations {
		if allocations[i] != allocations[0] || allocated[i] != allocated[0] {
			t.Fatalf("unstable allocations=%v bytes=%v", allocations, allocated)
		}
	}
	t.Logf("sparse-heap %s %d %d", name, allocations[0], allocated[0])
}
