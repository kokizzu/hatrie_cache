package hatCache

import (
	"encoding/base64"
	"errors"
	"reflect"
	"testing"
)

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
