package hatCache

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

type cuckooRestoreCase struct {
	name    string
	input   cuckooFilterSnapshot
	wantErr error
}

func cuckooRestoreCases() []cuckooRestoreCase {
	populated := func(buckets uint64) cuckooFilterSnapshot {
		filter := cuckooFilterData{bucketCount: buckets, fingerprintBits: 12, fingerprints: make([]uint16, buckets*4)}
		for i := range filter.fingerprints {
			if i%4 != 3 {
				filter.fingerprints[i] = uint16(i%4095 + 1)
				filter.count++
			}
		}
		return filter.Snapshot()
	}
	regular, large := populated(64), populated(8192)
	empty := cuckooFilterSnapshot{BucketCount: 64, BucketSize: 4, FingerprintBits: 12}
	zero := empty
	zero.Fingerprints = base64.StdEncoding.EncodeToString(make([]byte, 512))
	short := empty
	short.Count = 1
	short.Fingerprints = "AQAA" + strings.Repeat("\r\n\r\n", len(zero.Fingerprints)/4-2) + "AAA="
	corrupt := large
	corrupt.Fingerprints = large.Fingerprints[:1024] + "!" + large.Fingerprints[1025:]
	return []cuckooRestoreCase{
		{"populated", regular, nil}, {"large", large, nil}, {"empty", empty, nil},
		{"zero", zero, nil}, {"short", short, nil}, {"corrupt", corrupt, base64.CorruptInputError(1024)},
	}
}

func cuckooRestoreStores(tb testing.TB) []hotFixedWorkload {
	tb.Helper()
	stats := &KeyStats{Reads: 1000, Hits: 1000, LastHit: time.Unix(1700000000, 0).UTC()}
	var entries []snapshotEntry
	// Explicit zeros and CRLF normalize on restore. Check those directly.
	for _, tc := range cuckooRestoreCases() {
		switch tc.name {
		case "populated", "large", "empty":
			entries = append(entries, snapshotEntry{Key: tc.name, Type: "cuckoo_filter", CuckooFilter: &tc.input, Stats: stats})
		}
	}
	entries = append(entries, snapshotEntry{Key: "s", Type: "string", String: strings.Repeat("control", 32), Stats: stats})
	var stores []hotFixedWorkload
	for _, w := range hotRecordWorkloads(tb, entries, "cuckoo_filter") {
		if w.backend != "" {
			stores = append(stores, w)
		}
	}
	return stores
}

func TestCuckooRestoreInputs(t *testing.T) {
	var manifest strings.Builder
	for _, tc := range cuckooRestoreCases() {
		record, err := json.Marshal(tc.input)
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"restore", "validate", "entry"} {
			name := path + "/" + tc.name
			fmt.Fprintf(&manifest, "%s %d %x %T %v\n", name, len(record), sha256.Sum256(record), tc.wantErr, tc.wantErr)
			t.Run(name, func(t *testing.T) {
				var got error
				switch path {
				case "restore":
					data, err := newCuckooFilterDataFromSnapshot(tc.input)
					got = err
					if tc.wantErr != nil {
						if !reflect.DeepEqual(data, cuckooFilterData{}) {
							t.Fatal("partial restore")
						}
						break
					}
					raw, err := base64.StdEncoding.DecodeString(tc.input.Fingerprints)
					if err != nil {
						t.Fatal(err)
					}
					if tc.input.Count == 0 {
						raw = nil
					}
					want := tc.input
					want.Fingerprints = base64.StdEncoding.EncodeToString(raw[:len(raw)/2*2])
					if data.Snapshot() != want || cap(data.fingerprints) != len(raw)/2 || (data.fingerprints == nil) != (tc.input.Count == 0) {
						t.Fatal("unexpected payload or ownership")
					}
				case "validate":
					got = validateCuckooFilterSnapshot(tc.input)
				case "entry":
					got = validateSnapshotEntryFields(snapshotEntry{Key: "cf", Type: "cuckoo_filter", CuckooFilter: &tc.input}, false)
				}
				if got != tc.wantErr {
					t.Fatalf("got %v, want %v", got, tc.wantErr)
				}
			})
		}
	}
	checkHotRecords(t, cuckooRestoreStores(t), &manifest)
	checkHotManifest(t, manifest.String(), "cuckoo", "0169cc36b2de57839f7bd16c38d09ce807ef32eb1224b7a87b012656674ff350")
}

var benchmarkCuckooRestoreSink []uint16

func BenchmarkCuckooRestore(b *testing.B) {
	for _, tc := range cuckooRestoreCases() {
		b.Run("restore/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				data, err := newCuckooFilterDataFromSnapshot(tc.input)
				if err != tc.wantErr {
					b.Fatalf("restore error %v", err)
				}
				benchmarkCuckooRestoreSink = data.fingerprints
			}
		})
		b.Run("validate/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := validateCuckooFilterSnapshot(tc.input); err != tc.wantErr {
					b.Fatalf("validation error %v", err)
				}
			}
		})
		b.Run("entry/"+tc.name, func(b *testing.B) {
			entry := snapshotEntry{Key: "cf", Type: "cuckoo_filter", CuckooFilter: &tc.input}
			b.ReportAllocs()
			for b.Loop() {
				if err := validateSnapshotEntryFields(entry, false); err != tc.wantErr {
					b.Fatalf("entry error %v", err)
				}
			}
		})
	}
	benchmarkHotRecords(b, cuckooRestoreStores(b))
}
