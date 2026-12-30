package hatDataStructure

import (
	"encoding/json"
	"os"
	"reflect"
	"slices"
	"testing"
)

func TestRoaringSnapshotBenchmarkInputs(t *testing.T) {
	names := []string{"empty", "singleton", "pair", "promoted", "array-limit", "bitmap", "mixed",
		"singletons-256", "pairs-256", "distinct", "alternating", "pair-tail", "count-change"}
	cases := sparseSnapshotCases()
	if len(cases) != len(names) {
		t.Fatalf("got %d cases, want %d", len(cases), len(names))
	}
	for i, tc := range cases {
		if tc.name != names[i] {
			t.Fatalf("case %d got %s, want %s", i, tc.name, names[i])
		}
		bitmap, want := tc.roaringFixture()
		values := slices.Clone(bitmap.Values())
		var got RoaringBitmapSnapshot
		for j := range 7 {
			got = bitmap.Snapshot()
			if !reflect.DeepEqual(got, want) || !slices.Equal(bitmap.Values(), values) {
				t.Fatalf("%s operation %d changed the input or output", tc.name, j)
			}
		}
		if os.Getenv("HATRIE_ROARING_COMPARE_INPUTS") == "1" {
			data, err := json.Marshal(got)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("roaring-input %s %v %s", tc.name, values, data)
		}
	}
}

// The wire payloads use identical low 16-bit values. The shared fixtures
// use consecutive keys ending at the maximum, so narrowing maps them to
// distinct, ordered Roaring keys ending at 65535.
func (tc sparseSnapshotCase) roaringFixture() (RoaringBitmap, RoaringBitmapSnapshot) {
	set, reference := tc.fixture()
	bitmap := NewRoaringBitmap()
	for _, value := range set.Values() {
		bitmap.Add(uint32(value))
	}
	want := RoaringBitmapSnapshot{
		Cardinality: reference.Cardinality,
		Containers:  make([]RoaringBitmapContainerSnapshot, len(reference.Containers)),
	}
	for i, c := range reference.Containers {
		want.Containers[i] = RoaringBitmapContainerSnapshot{
			Key: uint16(c.Key), Kind: c.Kind, Cardinality: c.Cardinality, Values: c.Values, Bits: c.Bits,
		}
	}
	return bitmap, want
}

func BenchmarkRoaringBitmapSnapshot(b *testing.B) {
	for _, tc := range sparseSnapshotCases() {
		b.Run(tc.name, func(b *testing.B) {
			bitmap, want := tc.roaringFixture()
			if !reflect.DeepEqual(bitmap.Snapshot(), want) {
				b.Fatal("warmup mismatch")
			}
			b.ReportAllocs()
			var got RoaringBitmapSnapshot
			for b.Loop() {
				got = bitmap.Snapshot()
			}
			if !reflect.DeepEqual(got, want) {
				b.Fatal("snapshot mismatch")
			}
		})
	}
}

func TestRoaringBitmapSnapshotWire(t *testing.T) {
	for _, tc := range sparseSnapshotCases() {
		t.Run(tc.name, func(t *testing.T) {
			bitmap, want := tc.roaringFixture()
			got := bitmap.Snapshot()
			for i, c := range bitmap.containers {
				if c.snapshot() != want.Containers[i] {
					t.Fatalf("individual container %d differs", i)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("snapshot metadata, order or padded bytes differ")
			}
			restored, err := NewRoaringBitmapFromSnapshot(got)
			if err != nil || !slices.Equal(restored.Values(), bitmap.Values()) {
				t.Fatalf("round trip mismatch, err=%v", err)
			}
			if os.Getenv("HATRIE_ROARING_SNAPSHOT_HEAP") == "1" {
				checkSnapshotHeap(t, "roaring", tc.name, bitmap.Snapshot, want)
			}
			bitmap.Remove(^uint32(0))
			bitmap.Add(0)
			if !reflect.DeepEqual(got, want) {
				t.Fatal("mutation changed saved snapshot")
			}
		})
	}
}
