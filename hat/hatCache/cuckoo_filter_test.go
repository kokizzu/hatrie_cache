package hatCache

import (
	"encoding/base64"
	"errors"
	"reflect"
	"testing"
)

func TestCuckooFilterRestoreErrorPrecedence(t *testing.T) {
	raw := make([]byte, 32)
	raw[1] = 0x10 // Invalid 12-bit fingerprint, also inconsistent with count 2.
	mask := base64.StdEncoding.EncodeToString(raw)
	corrupt := mask[:8] + "!" + mask[9:]
	invalid := func(field string) error { return errors.New("hatriecache: invalid cuckoo filter " + field) }
	for _, tc := range []struct {
		name    string
		size    uint8
		buckets uint64
		bits    uint8
		count   uint64
		data    string
		want    error
	}{
		{"size", 0, 3, 0, 17, "!", invalid("bucket size")},
		{"buckets", 4, 3, 0, 17, "!", invalid("bucket count")},
		{"bits", 4, 4, 0, 17, "!", invalid("fingerprint bits")},
		{"count", 4, 4, 12, 17, "!", invalid("count")},
		{"encoding", 4, 4, 12, 2, "!", errors.New("hatriecache: invalid base64 encoding")},
		{"empty", 4, 4, 12, 2, "", errors.New("hatriecache: empty cuckoo filter fingerprints have count")},
		{"length", 4, 4, 12, 2, "!!!!", invalid("fingerprint length")},
		{"decode", 4, 4, 12, 2, corrupt, base64.CorruptInputError(8)},
		{"mask", 4, 4, 12, 2, mask, invalid("fingerprint")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := cuckooFilterSnapshot{BucketSize: tc.size, BucketCount: tc.buckets, FingerprintBits: tc.bits, Count: tc.count, Fingerprints: tc.data}
			before := s
			op, entryErr := validateSnapshotEntry(snapshotEntry{Key: "filter", Type: "cuckoo_filter", CuckooFilter: &s})
			data, restoreErr := newCuckooFilterDataFromSnapshot(s)
			for _, err := range []error{entryErr, restoreErr, validateCuckooFilterSnapshot(s)} {
				if !reflect.DeepEqual(err, tc.want) {
					t.Fatalf("got %T %v, want %v", err, err, tc.want)
				}
			}
			if s != before || !reflect.DeepEqual(op, snapshotOperation{}) || !reflect.DeepEqual(data, cuckooFilterData{}) {
				t.Fatal("input changed or partial result returned")
			}
		})
	}
}

func TestCuckooFilterConcurrentRestore(t *testing.T) {
	raw := make([]byte, 32)
	raw[0] = 1
	s := cuckooFilterSnapshot{BucketSize: 4, BucketCount: 4, FingerprintBits: 12, Count: 1, Fingerprints: base64.StdEncoding.EncodeToString(raw)}
	entry := snapshotEntry{Key: "filter", Type: "cuckoo_filter", CuckooFilter: &s}
	for i := 0; i < 4; i++ {
		t.Run("reader", func(t *testing.T) {
			t.Parallel()
			for j := 0; j < 64; j++ {
				if _, err := validateSnapshotEntry(entry); err != nil {
					t.Fatal(err)
				}
				got, err := newCuckooFilterDataFromSnapshot(*entry.CuckooFilter)
				if err != nil || len(got.fingerprints) != 16 || got.fingerprints[0] != 1 {
					t.Fatalf("unexpected restore %v, %v", got, err)
				}
				got.fingerprints[0]++
			}
		})
	}
}

func TestCuckooFilterRestoreOwnership(t *testing.T) {
	for _, name := range []string{"omitted", "zero", "populated", "large", "short", "count", "mask", "length", "encoding", "offset", "emptyCount"} {
		t.Run(name, func(t *testing.T) {
			s := cuckooFilterSnapshot{BucketCount: 4, BucketSize: 4, FingerprintBits: 12, Count: 1}
			if name == "large" {
				s.BucketCount = 8192
			}
			raw := make([]byte, s.BucketCount*8)
			raw[0], raw[1] = 0x34, 0x02
			if name == "zero" {
				raw[0], raw[1], s.Count = 0, 0, 0
			}
			if name == "mask" {
				raw[1] = 0x10
			}
			s.Fingerprints = base64.StdEncoding.EncodeToString(raw)
			var wantErr error
			slots := len(raw) / 2
			switch name {
			case "omitted":
				s.Count, s.Fingerprints = 0, ""
			case "short":
				// Newlines keep the encoded size hint but remove three decoded bytes.
				s.Fingerprints = s.Fingerprints[:4] + "\r\n\r\n" + s.Fingerprints[8:]
				slots = (len(raw) - 3) / 2
			case "count":
				s.Count = 2
				wantErr = errors.New("hatriecache: cuckoo filter count does not match fingerprints")
			case "mask":
				wantErr = errors.New("hatriecache: invalid cuckoo filter fingerprint")
			case "length":
				s.Fingerprints = "AAAA"
				wantErr = errors.New("hatriecache: invalid cuckoo filter fingerprint length")
			case "encoding":
				s.Fingerprints = "!"
				wantErr = errors.New("hatriecache: invalid base64 encoding")
			case "offset":
				s.Fingerprints = s.Fingerprints[:4] + "!" + s.Fingerprints[5:]
				wantErr = base64.CorruptInputError(4)
			case "emptyCount":
				s.Fingerprints = ""
				wantErr = errors.New("hatriecache: empty cuckoo filter fingerprints have count")
			}
			original := s
			_, entryErr := validateSnapshotEntry(snapshotEntry{Key: "filter", Type: "cuckoo_filter", CuckooFilter: &s})
			got, err := newCuckooFilterDataFromSnapshot(s)
			for _, e := range []error{entryErr, err, validateCuckooFilterSnapshot(s)} {
				if !reflect.DeepEqual(e, wantErr) {
					t.Fatalf("got %T %v, want %v", e, e, wantErr)
				}
			}
			if s != original {
				t.Fatal("snapshot mutated")
			}
			if wantErr != nil {
				if !reflect.DeepEqual(got, cuckooFilterData{}) {
					t.Fatal("partial restore")
				}
				return
			}
			want := cuckooFilterData{bucketCount: s.BucketCount, fingerprintBits: s.FingerprintBits, count: s.Count}
			if s.Count != 0 {
				want.fingerprints = make([]uint16, slots)
				want.fingerprints[0] = 0x234
			}
			if !reflect.DeepEqual(got, want) || cap(got.fingerprints) != len(want.fingerprints) {
				t.Fatal("unexpected restored data or capacity")
			}
			again, err := newCuckooFilterDataFromSnapshot(s)
			if s.Count != 0 {
				got.fingerprints[0]++
			}
			if err != nil || !reflect.DeepEqual(again, want) {
				t.Fatal("restores share mutable state")
			}
			n := testing.AllocsPerRun(20, func() {
				if _, err := newCuckooFilterDataFromSnapshot(s); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("cuckoo-restore-cost %s %.0f", name, n)
		})
	}
}
