package hatCache

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io/fs"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Seed legacy JSON directly so the normal binary writer cannot bypass the
// streaming validation path, and allow a malformed last record for rollback.
func seedHotByteRecord(t *testing.T, store PersistentStore, entry snapshotEntry) {
	t.Helper()
	data, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	putHotByteRecord(t, store, entry.Key, data)
}

func putHotByteRecord(t testing.TB, store PersistentStore, key string, data []byte) {
	t.Helper()
	switch db := store.(type) {
	case *LevelDBStore:
		handle, release, err := db.lockDB()
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if err := handle.Put(levelDBKey(key), data, nil); err != nil {
			t.Fatal(err)
		}
	case *PebbleStore:
		handle, release, err := db.lockDB()
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if err := handle.Set(pebbleGenerationEntryKey(db.activeGeneration, key), data, nil); err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("unexpected backend %T", db)
	}
}

func TestStreamedHotByteLoad(t *testing.T) {
	const size = DiskBytesThreshold + 1
	for _, backend := range []StorageBackend{StorageBackendLevelDB, StorageBackendPebble} {
		for _, parts := range []int{0, 8} {
			for _, limit := range []int64{size - 1, size, size + 1} {
				for _, corrupt := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/p%d/limit%d/corrupt%t", backend, parts, limit, corrupt), func(t *testing.T) {
						checkStreamedHotByteLoad(t, backend, parts, limit, corrupt)
					})
				}
			}
		}
	}
}

func checkStreamedHotByteLoad(t *testing.T, backend StorageBackend, parts int, limit int64, corrupt bool) {
	const size = DiskBytesThreshold + 1
	payload := testPayload(size)
	encoded := base64.StdEncoding.EncodeToString(payload)
	store, err := OpenPersistentStoreWithFormat(t.TempDir(), backend, DefaultStorageFormat)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	disk := t.TempDir()
	t.Setenv("TMPDIR", disk)
	target := newTestTrie(t)
	if parts > 0 {
		if err := target.ConfigureLocalPartitions(parts); err != nil {
			t.Fatal(err)
		}
	}
	target.UpsertString("a", "original")
	target.UpsertString("stale", "untouched")
	entry := snapshotEntry{Type: "bytes", Bytes: encoded,
		Stats: &KeyStats{Reads: 1, Hits: 1, LastHit: time.Unix(5000, 0)}}
	for _, key := range []string{"a", "b"} {
		entry.Key = key
		seedHotByteRecord(t, store, entry)
	}
	if corrupt {
		entry.Key = "z"
		entry.Bytes = encoded[:len(encoded)-4] + "!AAA"
		seedHotByteRecord(t, store, entry)
	}
	result, err := store.LoadWithPolicy(target, LevelDBLoadPolicy{HotValuesOnly: true, MinHits: 1, MaxValueBytes: limit})
	if corrupt {
		want := snapshotBase64Reference(entry.Bytes)
		if want == nil || err != want || result != (LevelDBLoadResult{}) {
			t.Fatalf("got %+v, %T %v, want zero and %T %v", result, err, err, want, want)
		}
		if target.Size() != 2 || target.GetString("a") != "original" || target.GetString("stale") != "untouched" ||
			target.Exists("b") || target.Exists("z") {
			t.Fatal("corruption changed the destination")
		}
		if err := filepath.WalkDir(disk, func(path string, d fs.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				return fmt.Errorf("rollback left %s", path)
			}
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return
	}
	want := LevelDBLoadResult{KeysLoaded: 2}
	if limit >= size {
		want.ValuesLoaded = 2
	}
	entries := target.Entries(true)
	if err != nil || result != want || len(entries) != 2 || target.Exists("stale") {
		t.Fatalf("got %+v, %v, want %+v and two fresh entries", result, err, want)
	}
	for i, key := range []string{"a", "b"} {
		if entries[i].Key != key || entries[i].Value.IsLevelDBReference() != (limit < size) ||
			!bytes.Equal(target.GetBytes(key), payload) || !target.Get(key).OnDisk() {
			t.Fatalf("unexpected placement or content for %q", key)
		}
	}
}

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
