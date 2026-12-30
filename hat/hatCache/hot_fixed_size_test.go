package hatCache

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestHotFixedSizing(t *testing.T) {
	now := time.Unix(5000, 0)
	for _, entry := range benchmarkFixedBinaryEntries() {
		var field *string
		switch entry.Type {
		case "bloom_filter":
			field = &entry.BloomFilter.Bits
		case "count_min_sketch":
			field = &entry.CountMinSketch.Counters
		case "hyperloglog":
			field = &entry.HyperLogLog.Registers
		case "cuckoo_filter":
			field = &entry.CuckooFilter.Fingerprints
		default:
			continue
		}
		entry.Stats = &KeyStats{Reads: 1000, Hits: 1000, LastHit: now}
		original := *field
		size, ok := base64DecodedSize(original)
		if !ok || size <= 1 {
			t.Fatal("invalid fixed fixture")
		}
		// The unused low bits of the last sextet may be nonzero in
		// standard (non-strict) Base64 without changing the payload.
		body := strings.TrimRight(original, "=")
		padBits := body[:len(body)-1] + "B" + original[len(body):]
		for _, tc := range []struct {
			name, value string
			valid       bool
		}{
			{"zero", original, true},
			{"omitted", "", true},
			{"padding-bits", padBits, true},
			{"newline", original[:8] + "\r\n" + original[8:], false},
			{"two-newlines", original[:8] + "\r\n\r\n" + original[8:], false},
			{"invalid", original[:8] + "!" + original[9:], false},
			{"truncated", original[:len(original)-1], false},
		} {
			*field = tc.value
			t.Run(entry.Type+"/"+tc.name, func(t *testing.T) {
				op, wantErr := validateSnapshotEntry(entry)
				if (wantErr == nil) != tc.valid {
					t.Fatalf("unexpected validation result %v", wantErr)
				}
				if tc.name == "invalid" {
					if _, err := snapshotOperationValueSize(snapshotOperation{entry: entry}); err == nil {
						t.Fatal("standalone size check accepted malformed data")
					}
				}
				for _, limit := range []int64{0, size - 1, size, size + 1, 1024} {
					policy := DefaultLevelDBHotLoadPolicy()
					policy.MaxValueBytes = limit
					got, active, err := prepareLevelDBLoadEntry(entry, now, policy, true)
					if !reflect.DeepEqual(err, wantErr) || active != tc.valid {
						t.Fatalf("limit=%d active=%v err=%T %v, want %T %v", limit, active, err, err, wantErr, wantErr)
					}
					if tc.valid {
						want := levelDBLoadEntry{entry: entry, operation: op, reference: !levelDBShouldHotLoad(op, now, policy)}
						if !reflect.DeepEqual(got, want) {
							t.Fatalf("limit=%d changed load decision or operation", limit)
						}
					}
				}
				if tc.name == "zero" || tc.name == "omitted" {
					count := testing.AllocsPerRun(20, func() {
						got, active, err := prepareLevelDBLoadEntry(entry, now, DefaultLevelDBHotLoadPolicy(), true)
						if !active || err != nil || got.reference {
							t.Fatal("unexpected default policy decision")
						}
					})
					t.Logf("fixed-size-cost %s %s %.0f", entry.Type, tc.name, count)
				}
			})
		}
	}
}
