package hatDataStructure

import (
	"encoding/base64"
	"encoding/binary"
	"errors"
	"math/bits"
	"reflect"
	"testing"
)

// roaringBitmapFromSnapshotSingleDecode is the test-only prototype. It mirrors
// the public restore contract while carrying each validated decoded payload
// directly into its final container.
func roaringBitmapFromSnapshotSingleDecode(snapshot RoaringBitmapSnapshot) (RoaringBitmap, error) {
	if len(snapshot.Containers) > roaringBitmapMaxContainerCount {
		return RoaringBitmap{}, errors.New("hatriecache: roaring bitmap has too many containers")
	}

	out := RoaringBitmap{containers: make([]roaringBitmapContainer, 0, len(snapshot.Containers))}
	var total uint64
	var previous uint16
	for idx, raw := range snapshot.Containers {
		if idx > 0 && raw.Key <= previous {
			return RoaringBitmap{}, errors.New("hatriecache: roaring bitmap containers must be sorted")
		}
		previous = raw.Key

		container, err := roaringBitmapContainerFromSnapshotSingleDecode(raw)
		if err != nil {
			return RoaringBitmap{}, err
		}
		total += uint64(container.cardinality)
		out.containers = append(out.containers, container)
	}
	if total != snapshot.Cardinality {
		return RoaringBitmap{}, errors.New("hatriecache: roaring bitmap cardinality does not match containers")
	}
	out.count = snapshot.Cardinality
	return out, nil
}

func roaringBitmapContainerFromSnapshotSingleDecode(snapshot RoaringBitmapContainerSnapshot) (roaringBitmapContainer, error) {
	container := roaringBitmapContainer{key: snapshot.Key, cardinality: snapshot.Cardinality}
	switch snapshot.Kind {
	case roaringBitmapContainerKindArray:
		size, ok := roaringBase64DecodedSize(snapshot.Values)
		if !ok {
			return roaringBitmapContainer{}, errors.New("hatriecache: invalid base64 encoding")
		}
		if size%2 != 0 {
			return roaringBitmapContainer{}, errors.New("hatriecache: invalid roaring bitmap array payload")
		}
		if size/2 > roaringBitmapArrayMaxSize {
			return roaringBitmapContainer{}, errors.New("hatriecache: roaring bitmap array container is too large")
		}
		if uint32(size/2) != snapshot.Cardinality {
			return roaringBitmapContainer{}, errors.New("hatriecache: roaring bitmap array cardinality mismatch")
		}
		raw, err := base64.StdEncoding.DecodeString(snapshot.Values)
		if err != nil {
			return roaringBitmapContainer{}, err
		}
		var previous uint16
		for idx := 0; idx < len(raw)/2; idx++ {
			value := binary.LittleEndian.Uint16(raw[idx*2 : idx*2+2])
			if idx > 0 && value <= previous {
				return roaringBitmapContainer{}, errors.New("hatriecache: roaring bitmap array values must be sorted")
			}
			previous = value
		}
		container.values = make([]uint16, len(raw)/2)
		for idx := range container.values {
			container.values[idx] = binary.LittleEndian.Uint16(raw[idx*2 : idx*2+2])
		}
		return container, nil
	case roaringBitmapContainerKindBits:
		size, ok := roaringBase64DecodedSize(snapshot.Bits)
		if !ok || size != roaringBitmapBitmapWords*8 {
			return roaringBitmapContainer{}, errors.New("hatriecache: invalid roaring bitmap bitset payload")
		}
		raw, err := base64.StdEncoding.DecodeString(snapshot.Bits)
		if err != nil {
			return roaringBitmapContainer{}, err
		}
		var cardinality uint32
		for idx := 0; idx < roaringBitmapBitmapWords; idx++ {
			cardinality += uint32(bits.OnesCount64(binary.LittleEndian.Uint64(raw[idx*8 : idx*8+8])))
		}
		if cardinality != snapshot.Cardinality {
			return roaringBitmapContainer{}, errors.New("hatriecache: roaring bitmap bitset cardinality mismatch")
		}
		container.bits = new([roaringBitmapBitmapWords]uint64)
		for idx := range container.bits {
			container.bits[idx] = binary.LittleEndian.Uint64(raw[idx*8 : idx*8+8])
		}
		return container, nil
	default:
		return roaringBitmapContainer{}, errors.New("hatriecache: unsupported roaring bitmap container kind")
	}
}

func TestRoaringBitmapSnapshotRestoreSingleDecodeParity(t *testing.T) {
	buildSparse := func() RoaringBitmap {
		bitmap := NewRoaringBitmap()
		bitmap.Add(1<<16|2, 1<<16|9, 1<<16|17)
		return bitmap
	}
	buildDense := func() RoaringBitmap {
		bitmap := NewRoaringBitmap()
		for value := uint32(0); value <= RoaringBitmapArrayMaxSize; value++ {
			bitmap.Add(2<<16 | value)
		}
		return bitmap
	}
	buildMixed := func() RoaringBitmap {
		bitmap := buildSparse()
		for value := uint32(0); value <= RoaringBitmapArrayMaxSize; value++ {
			bitmap.Add(2<<16 | value)
		}
		return bitmap
	}

	for _, test := range []struct {
		name  string
		build func() RoaringBitmap
	}{
		{name: "empty", build: NewRoaringBitmap},
		{name: "sparse array", build: buildSparse},
		{name: "dense bitmap", build: buildDense},
		{name: "mixed", build: buildMixed},
	} {
		t.Run(test.name, func(t *testing.T) {
			snapshot := test.build().Snapshot()
			want, wantErr := NewRoaringBitmapFromSnapshot(snapshot)
			got, gotErr := roaringBitmapFromSnapshotSingleDecode(snapshot)
			if wantErr != nil || gotErr != nil {
				t.Fatalf("restore errors = (%v, %v), want nil", wantErr, gotErr)
			}
			requireRoaringBitmapRestoreEqual(t, got, want)
		})
	}

	encodeArray := func(values ...uint16) string {
		raw := make([]byte, len(values)*2)
		for idx, value := range values {
			binary.LittleEndian.PutUint16(raw[idx*2:idx*2+2], value)
		}
		return base64.StdEncoding.EncodeToString(raw)
	}
	zeroBitset := base64.StdEncoding.EncodeToString(make([]byte, roaringBitmapBitmapWords*8))
	invalid := []struct {
		name     string
		snapshot RoaringBitmapSnapshot
	}{
		{name: "invalid base64", snapshot: RoaringBitmapSnapshot{Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "array", Values: "%%%"}}}},
		{name: "odd array payload", snapshot: RoaringBitmapSnapshot{Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "array", Values: base64.StdEncoding.EncodeToString([]byte{1})}}}},
		{name: "array cardinality mismatch", snapshot: RoaringBitmapSnapshot{Cardinality: 2, Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "array", Cardinality: 2, Values: encodeArray(1)}}}},
		{name: "unsorted array values", snapshot: RoaringBitmapSnapshot{Cardinality: 2, Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "array", Cardinality: 2, Values: encodeArray(2, 1)}}}},
		{name: "invalid bitset size", snapshot: RoaringBitmapSnapshot{Cardinality: 1, Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "bitmap", Cardinality: 1, Bits: base64.StdEncoding.EncodeToString([]byte{0})}}}},
		{name: "bitset cardinality mismatch", snapshot: RoaringBitmapSnapshot{Cardinality: 1, Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "bitmap", Cardinality: 1, Bits: zeroBitset}}}},
		{name: "unsupported container kind", snapshot: RoaringBitmapSnapshot{Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "unknown"}}}},
		{name: "container order precedes payload", snapshot: RoaringBitmapSnapshot{Containers: []RoaringBitmapContainerSnapshot{{Key: 2, Kind: "array"}, {Key: 1, Kind: "unknown"}}}},
		{name: "total cardinality mismatch", snapshot: RoaringBitmapSnapshot{Cardinality: 2, Containers: []RoaringBitmapContainerSnapshot{{Key: 1, Kind: "array", Cardinality: 1, Values: encodeArray(1)}}}},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			want, wantErr := NewRoaringBitmapFromSnapshot(test.snapshot)
			got, gotErr := roaringBitmapFromSnapshotSingleDecode(test.snapshot)
			if wantErr == nil || gotErr == nil || wantErr.Error() != gotErr.Error() {
				t.Fatalf("restore errors = (%v, %v), want identical non-nil errors", wantErr, gotErr)
			}
			if want.Count() != 0 || got.Count() != 0 || len(want.Snapshot().Containers) != 0 || len(got.Snapshot().Containers) != 0 {
				t.Fatalf("invalid restore returned a non-empty bitmap: want=%#v got=%#v", want.Snapshot(), got.Snapshot())
			}
		})
	}
}

func requireRoaringBitmapRestoreEqual(t *testing.T, got, want RoaringBitmap) {
	t.Helper()
	if !reflect.DeepEqual(got.Values(), want.Values()) {
		t.Fatalf("Values() = %v, want %v", got.Values(), want.Values())
	}
	if got.Count() != want.Count() {
		t.Fatalf("Count() = %d, want %d", got.Count(), want.Count())
	}
	if !reflect.DeepEqual(got.Info(), want.Info()) {
		t.Fatalf("Info() = %#v, want %#v", got.Info(), want.Info())
	}
	if !reflect.DeepEqual(got.Snapshot(), want.Snapshot()) {
		t.Fatalf("Snapshot() = %#v, want %#v", got.Snapshot(), want.Snapshot())
	}
}
