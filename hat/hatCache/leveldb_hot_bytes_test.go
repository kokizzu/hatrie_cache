package hatCache

import (
	"encoding/base64"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestLevelDBPreparedBytePolicy(t *testing.T) {
	now := time.Unix(5000, 0)
	large := base64.StdEncoding.EncodeToString(testPayload(DiskBytesThreshold + 1))
	expired := now.Add(-time.Second)
	for _, tc := range []struct {
		name, encoded string
		raw           []byte
	}{
		{"empty", "", nil},
		{"raw", "!!!!", []byte("abc")},
		{"small", "YWJj", nil},
		{"newline", "YW\r\nJj", nil},
		{"threshold", base64.StdEncoding.EncodeToString(testPayload(DiskBytesThreshold)), nil},
		{"stream", large, nil},
		{"late-error", large[:len(large)-4] + "!AAA", nil},
		{"truncated", large[:len(large)-1], nil},
		{"split-padding", strings.Repeat("A", 1020) + "YQ==Yg==", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, limit := range []int64{-1, 0, 2, 3, 1024, DiskBytesThreshold, DiskBytesThreshold + 1, DiskBytesThreshold + 2} {
				policy := LevelDBLoadPolicy{HotValuesOnly: true, MinHits: 1, MaxValueBytes: limit}
				for _, state := range []string{"hot", "cold", "expired", "invalid-stats", "all", "validate-only"} {
					entry := snapshotEntry{Key: "key", Type: "bytes", Bytes: tc.encoded, rawBytes: tc.raw,
						Stats: &KeyStats{Reads: 1, Hits: 1, LastHit: now}}
					policy.HotValuesOnly = state != "all"
					switch state {
					case "cold":
						entry.Stats = nil
					case "expired":
						entry.ExpiresAt = &expired
					case "invalid-stats":
						entry.Stats.Reads = 0
					}
					prepare := state != "validate-only"
					got, active, err := prepareLevelDBLoadEntry(entry, now, policy, prepare)
					want, live, expected := originalByteLoad(entry, now, policy, prepare)
					if active != live || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(err, expected) {
						t.Fatalf("%s limit=%d active=%v ref=%v err=%T %v, want active=%v ref=%v err=%T %v",
							state, limit, active, got.reference, err, err, live, want.reference, expected, expected)
					}
				}
			}
		})
	}
}

// Preserve the original size check, including the second streaming validation.
func originalByteLoad(entry snapshotEntry, now time.Time, policy LevelDBLoadPolicy, prepare bool) (levelDBLoadEntry, bool, error) {
	if entry.ExpiresAt != nil && !now.Before(*entry.ExpiresAt) {
		return levelDBLoadEntry{}, false, nil
	}
	if policy.HotValuesOnly && (!levelDBShouldHotLoadMetadata(entry, now, policy) || levelDBEntryExceedsMaxValueBytes(entry, policy)) {
		if err := validateLevelDBReferenceEntry(entry); err != nil {
			return levelDBLoadEntry{}, false, err
		}
		return levelDBLoadEntry{entry: entry, reference: true}, true, nil
	}
	if !prepare {
		if err := validateSnapshotEntryFields(entry, true); err != nil {
			return levelDBLoadEntry{}, false, err
		}
		return levelDBLoadEntry{entry: entry}, true, nil
	}
	op, err := prepareSnapshotBytesOperation(entry)
	if err != nil {
		return levelDBLoadEntry{}, false, err
	}
	return levelDBLoadEntry{entry: entry, operation: op, reference: policy.HotValuesOnly && !levelDBShouldHotLoad(op, now, policy)}, true, nil
}

func TestLevelDBPreparedByteCosts(t *testing.T) {
	now := time.Unix(5000, 0)
	for _, size := range []int{31, DiskBytesThreshold, DiskBytesThreshold + 1, 256 * 1024} {
		entry := snapshotEntry{Key: "key", Type: "bytes", Bytes: base64.StdEncoding.EncodeToString(testPayload(size)),
			Stats: &KeyStats{Reads: 1, Hits: 1, LastHit: now}}
		for _, limit := range []int64{1024, int64(size)} {
			t.Run(fmt.Sprintf("size%d/limit%d", size, limit), func(t *testing.T) {
				policy := LevelDBLoadPolicy{HotValuesOnly: true, MinHits: 1, MaxValueBytes: limit}
				allocs := testing.AllocsPerRun(10, func() {
					got, active, err := prepareLevelDBLoadEntry(entry, now, policy, true)
					if err != nil || !active || got.reference != (int64(size) > limit) {
						t.Fatalf("unexpected load active=%v ref=%v err=%v", active, got.reference, err)
					}
				})
				t.Logf("hot-byte-cost %d %d %.0f", size, limit, allocs)
			})
		}
	}
}
