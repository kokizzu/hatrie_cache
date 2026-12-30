package hatPipeline

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// Exact pre-optimization pointer collection, reflective sort, and snapshot path.
func referenceFrontierSnapshotAll(registry *FrontierRegistry) []FrontierSnapshot {
	if registry == nil {
		return []FrontierSnapshot{}
	}
	registry.mu.RLock()
	objects := make([]*frontierObject, 0, len(registry.objects))
	for _, object := range registry.objects {
		objects = append(objects, object)
	}
	registry.mu.RUnlock()
	sort.Slice(objects, func(i, j int) bool { return objects[i].id < objects[j].id })
	snapshots := make([]FrontierSnapshot, 0, len(objects))
	for _, object := range objects {
		snapshots = append(snapshots, object.snapshot())
	}
	return snapshots
}

func TestFrontierSnapshotSortPreservesOrderStateAndBytes(t *testing.T) {
	registry, err := NewFrontierRegistry(FrontierRegistryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ids := []string{"z", "A", "a", "\x00", "\xff", "é", "e\u0301", strings.Repeat("long", 50)}
	for i, id := range ids {
		if err := registry.Register(id); err != nil {
			t.Fatal(err)
		}
		if err := registry.Advance(id, uint64(i), uint64(i+10)); err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(ids)
	for _, phase := range []string{"registered", "removed", "closed"} {
		if phase == "removed" {
			if err := registry.Unregister("a"); err != nil {
				t.Fatal(err)
			}
		}
		if phase == "closed" {
			if err := registry.Close(); err != nil {
				t.Fatal(err)
			}
		}
		want := referenceFrontierSnapshotAll(registry)
		got := registry.SnapshotAll()
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s state differs", phase)
		}
		if phase == "registered" {
			for i, id := range ids {
				if got[i].ID != id {
					t.Fatalf("position=%d ID=%q want=%q", i, got[i].ID, id)
				}
			}
		}
		// Independent append-based wire oracle, using reference snapshots.
		encoded := []byte{'H', 'F', 'R', '1', 1}
		encoded = binary.AppendUvarint(encoded, uint64(len(want)))
		for _, item := range want {
			encoded = binary.AppendUvarint(encoded, uint64(len(item.ID)))
			encoded = append(encoded, item.ID...)
			encoded = binary.AppendUvarint(encoded, item.Lower)
			encoded = binary.AppendUvarint(encoded, item.Upper)
			encoded = binary.AppendUvarint(encoded, item.Generation)
			encoded = binary.AppendVarint(encoded, item.UpdatedAt.UnixNano())
		}
		payload, err := registry.MarshalSnapshot()
		if err != nil || !bytes.Equal(payload, encoded) {
			t.Fatalf("%s bytes differ: %v", phase, err)
		}
		got[0].ID = "caller mutation"
		if !reflect.DeepEqual(registry.SnapshotAll(), want) {
			t.Fatal("caller result aliases registry")
		}
	}
	var nilRegistry *FrontierRegistry
	if got := nilRegistry.SnapshotAll(); got == nil || len(got) != 0 {
		t.Fatalf("nil registry result=%v", got)
	}
	var zeroRegistry FrontierRegistry
	if got := zeroRegistry.SnapshotAll(); got == nil || len(got) != 0 {
		t.Fatalf("zero registry result=%v", got)
	}
}

func frontierSortFixture(t testing.TB, count int) *FrontierRegistry {
	t.Helper()
	if count < 0 {
		return nil
	}
	registry, err := NewFrontierRegistry(FrontierRegistryOptions{MaxObjects: max(1, count)})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < count; i++ {
		if err := registry.Register(fmt.Sprintf("object-%08d", count-i)); err != nil {
			t.Fatal(err)
		}
	}
	return registry
}

func TestFrontierSnapshotSortAvoidsReflectiveAllocations(t *testing.T) {
	for _, count := range []int{-1, 0, 1, 16, 1024} {
		registry := frontierSortFixture(t, count)
		want := 0.0
		if count > 0 {
			want = 2
		}
		allocations := testing.AllocsPerRun(100, func() {
			if rows := registry.SnapshotAll(); len(rows) != max(count, 0) {
				panic("snapshot count changed")
			}
		})
		if allocations > want {
			t.Errorf("count=%d allocations=%g ceiling=%g", count, allocations, want)
		}
	}
}

// Match BenchmarkFrontierRegistrySnapshotAll128 directly, without a
// workload-name dispatcher. Check the complete result outside the probe.
func TestFrontierRegistrySnapshotAll128(t *testing.T) {
	registry, err := NewFrontierRegistry(FrontierRegistryOptions{MaxObjects: 128})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 128)
	for i := range ids {
		ids[i] = string(rune('a'+i%26)) + string(rune(i))
		if err := registry.Register(ids[i]); err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(ids)
	var rows []FrontierSnapshot
	n := testing.AllocsPerRun(100, func() { rows = registry.SnapshotAll() })
	if len(rows) != len(ids) {
		t.Fatalf("got %d snapshots, want %d", len(rows), len(ids))
	}
	for i, id := range ids {
		want, ok := registry.Snapshot(id)
		if !ok || rows[i] != want || rows[i].UpdatedAt.IsZero() {
			t.Fatalf("row %d: got %+v, want %+v", i, rows[i], want)
		}
	}
	if n > 2 {
		t.Errorf("SnapshotAll128: %v allocations, want at most two", n)
	}
}

func BenchmarkFrontierSnapshotSorting(b *testing.B) {
	for _, count := range []int{-1, 0, 1, 16, 64, 1024, 4096} {
		registry := frontierSortFixture(b, count)
		b.Run(fmt.Sprintf("count_%d", count), func(b *testing.B) {
			for _, implementation := range []struct {
				name string
				call func(*FrontierRegistry) []FrontierSnapshot
			}{
				{"reference", referenceFrontierSnapshotAll}, {"candidate", (*FrontierRegistry).SnapshotAll},
			} {
				b.Run(implementation.name, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						if rows := implementation.call(registry); len(rows) != max(count, 0) {
							b.Fatal("snapshot count changed")
						}
					}
				})
			}
		})
	}
}
