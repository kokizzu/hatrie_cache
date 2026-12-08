package hatDataStructure_test

import (
	"encoding/base64"
	"encoding/binary"
	"reflect"
	"testing"

	"hatrie_cache/hat/hatDataStructure"
)

func TestRoaringBitmapSnapshotRestoreCharacterization(t *testing.T) {
	type visitedContainer struct {
		key         uint16
		cardinality uint32
		values      []uint16
		bitset      []uint64
	}
	visit := func(bitmap hatDataStructure.RoaringBitmap) []visitedContainer {
		var containers []visitedContainer
		bitmap.VisitContainers(func(key uint16, cardinality uint32, values []uint16, bitset []uint64) bool {
			containers = append(containers, visitedContainer{
				key:         key,
				cardinality: cardinality,
				values:      append([]uint16(nil), values...),
				bitset:      append([]uint64(nil), bitset...),
			})
			return true
		})
		return containers
	}

	buildSparse := func() hatDataStructure.RoaringBitmap {
		bitmap := hatDataStructure.NewRoaringBitmap()
		bitmap.Add(1<<16|2, 1<<16|9, 1<<16|17)
		return bitmap
	}
	buildDense := func() hatDataStructure.RoaringBitmap {
		bitmap := hatDataStructure.NewRoaringBitmap()
		for value := uint32(0); value <= hatDataStructure.RoaringBitmapArrayMaxSize; value++ {
			bitmap.Add(2<<16 | value)
		}
		return bitmap
	}
	buildMixed := func() hatDataStructure.RoaringBitmap {
		bitmap := buildSparse()
		for value := uint32(0); value <= hatDataStructure.RoaringBitmapArrayMaxSize; value++ {
			bitmap.Add(2<<16 | value)
		}
		return bitmap
	}

	for _, test := range []struct {
		name  string
		build func() hatDataStructure.RoaringBitmap
	}{
		{name: "empty", build: hatDataStructure.NewRoaringBitmap},
		{name: "sparse array", build: buildSparse},
		{name: "dense bitmap", build: buildDense},
		{name: "mixed", build: buildMixed},
	} {
		t.Run(test.name, func(t *testing.T) {
			original := test.build()
			wantSnapshot := original.Snapshot()
			if err := hatDataStructure.ValidateRoaringBitmapSnapshot(wantSnapshot); err != nil {
				t.Fatalf("ValidateRoaringBitmapSnapshot() error = %v", err)
			}

			restored, err := hatDataStructure.NewRoaringBitmapFromSnapshot(wantSnapshot)
			if err != nil {
				t.Fatalf("NewRoaringBitmapFromSnapshot() error = %v", err)
			}
			if got := restored.Values(); !reflect.DeepEqual(got, original.Values()) {
				t.Fatalf("restored Values() = %v, want %v", got, original.Values())
			}
			if got := restored.Count(); got != original.Count() {
				t.Fatalf("restored Count() = %d, want %d", got, original.Count())
			}
			if got := restored.Info(); !reflect.DeepEqual(got, original.Info()) {
				t.Fatalf("restored Info() = %#v, want %#v", got, original.Info())
			}
			if got, want := visit(restored), visit(original); !reflect.DeepEqual(got, want) {
				t.Fatalf("restored VisitContainers() = %#v, want %#v", got, want)
			}
			if got := restored.Snapshot(); !reflect.DeepEqual(got, wantSnapshot) {
				t.Fatalf("restored Snapshot() differs from canonical source snapshot")
			}
		})
	}
}

func TestRoaringBitmapSnapshotRestorePreservesValidationErrors(t *testing.T) {
	encodeArray := func(values ...uint16) string {
		raw := make([]byte, len(values)*2)
		for index, value := range values {
			binary.LittleEndian.PutUint16(raw[index*2:index*2+2], value)
		}
		return base64.StdEncoding.EncodeToString(raw)
	}
	emptyArray := func(key uint16) hatDataStructure.RoaringBitmapContainerSnapshot {
		return hatDataStructure.RoaringBitmapContainerSnapshot{Key: key, Kind: "array", Values: ""}
	}
	zeroBitset := base64.StdEncoding.EncodeToString(make([]byte, hatDataStructure.RoaringBitmapBitmapWords*8))

	for _, test := range []struct {
		name     string
		snapshot hatDataStructure.RoaringBitmapSnapshot
		wantErr  string
	}{
		{
			name: "invalid base64",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "array", Values: "%%%"},
			}},
			wantErr: "hatriecache: invalid base64 encoding",
		},
		{
			name: "odd array payload",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "array", Values: base64.StdEncoding.EncodeToString([]byte{1})},
			}},
			wantErr: "hatriecache: invalid roaring bitmap array payload",
		},
		{
			name: "array cardinality mismatch",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Cardinality: 2, Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "array", Cardinality: 2, Values: encodeArray(1)},
			}},
			wantErr: "hatriecache: roaring bitmap array cardinality mismatch",
		},
		{
			name: "unsorted array values",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Cardinality: 2, Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "array", Cardinality: 2, Values: encodeArray(2, 1)},
			}},
			wantErr: "hatriecache: roaring bitmap array values must be sorted",
		},
		{
			name: "invalid bitset size",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Cardinality: 1, Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "bitmap", Cardinality: 1, Bits: base64.StdEncoding.EncodeToString([]byte{0})},
			}},
			wantErr: "hatriecache: invalid roaring bitmap bitset payload",
		},
		{
			name: "bitset cardinality mismatch",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Cardinality: 1, Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "bitmap", Cardinality: 1, Bits: zeroBitset},
			}},
			wantErr: "hatriecache: roaring bitmap bitset cardinality mismatch",
		},
		{
			name: "unsupported container kind",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "unknown"},
			}},
			wantErr: "hatriecache: unsupported roaring bitmap container kind",
		},
		{
			name: "container order error precedes later payload error",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				emptyArray(2),
				{Key: 1, Kind: "unknown"},
			}},
			wantErr: "hatriecache: roaring bitmap containers must be sorted",
		},
		{
			name: "total cardinality mismatch",
			snapshot: hatDataStructure.RoaringBitmapSnapshot{Cardinality: 2, Containers: []hatDataStructure.RoaringBitmapContainerSnapshot{
				{Key: 1, Kind: "array", Cardinality: 1, Values: encodeArray(1)},
			}},
			wantErr: "hatriecache: roaring bitmap cardinality does not match containers",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			validateErr := hatDataStructure.ValidateRoaringBitmapSnapshot(test.snapshot)
			if validateErr == nil || validateErr.Error() != test.wantErr {
				t.Fatalf("ValidateRoaringBitmapSnapshot() error = %v, want %q", validateErr, test.wantErr)
			}
			restored, restoreErr := hatDataStructure.NewRoaringBitmapFromSnapshot(test.snapshot)
			if restoreErr == nil || restoreErr.Error() != test.wantErr {
				t.Fatalf("NewRoaringBitmapFromSnapshot() error = %v, want %q", restoreErr, test.wantErr)
			}
			if restored.Count() != 0 || len(restored.Snapshot().Containers) != 0 {
				t.Fatalf("failed restore returned non-empty bitmap: %#v", restored.Snapshot())
			}
		})
	}
}
