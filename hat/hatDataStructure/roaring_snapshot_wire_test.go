package hatDataStructure

import (
	"os"
	"reflect"
	"slices"
	"testing"
)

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
