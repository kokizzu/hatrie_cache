package hatCache

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
)

func denseDecodeEntries() []snapshotEntry {
	return append(benchmarkStructuredFallbackEntries(),
		snapshotEntry{Key: "string", Type: "string", String: "saved:string"},
		snapshotEntry{Key: "counter", Type: "counter", Counter: -12},
		snapshotEntry{Key: "bytes", Type: "bytes", rawBytes: []byte("payload")})
}

func BenchmarkDenseDecode(b *testing.B) {
	for _, entry := range denseDecodeEntries() {
		b.Run(entry.Key, func(b *testing.B) {
			raw, err := marshalLevelDBEntryBinary(entry)
			if err != nil {
				b.Fatal(err)
			}
			want, err := referenceDenseStringDecode(raw)
			if err != nil {
				b.Fatal(err)
			}
			var got snapshotEntry
			for b.Loop() {
				got, err = unmarshalLevelDBEntryBinary(raw)
				if err != nil {
					b.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, want) {
				b.Fatal("decode mismatch")
			}
		})
	}
}

func TestDenseStringDecodeResources(t *testing.T) {
	if os.Getenv("HATRIE_DECODE_RESOURCES") != "1" {
		t.Skip("use make inspect-restore-decode-resources")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("require one P and no automatic GC")
	}
	for _, entry := range denseDecodeEntries() {
		raw, err := marshalLevelDBEntryBinary(entry)
		if err != nil {
			t.Fatal(err)
		}
		want, err := referenceDenseStringDecode(raw)
		if err != nil {
			t.Fatal(err)
		}
		decode := func() snapshotEntry {
			value, err := unmarshalLevelDBEntryBinary(raw)
			if err != nil {
				t.Fatal(err)
			}
			return value
		}
		if !reflect.DeepEqual(decode(), want) {
			t.Fatalf("%s: warmup mismatch", entry.Key)
		}
		var sizes, counts [5]uint64
		var before, after runtime.MemStats
		for i := range sizes {
			var got snapshotEntry
			runtime.ReadMemStats(&before)
			for range 32 {
				got = decode()
			}
			runtime.ReadMemStats(&after)
			if after.NumGC != before.NumGC || !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: collection or decode mismatch", entry.Key)
			}
			sizes[i] = after.TotalAlloc - before.TotalAlloc
			counts[i] = after.Mallocs - before.Mallocs
		}
		slices.Sort(sizes[:])
		slices.Sort(counts[:])
		t.Logf("decode-cost %s %d %d", entry.Key, sizes[2], counts[2])
	}
}

// Freeze the original entry dispatch for malformed-input and ownership checks.
func referenceDenseStringDecode(data []byte) (snapshotEntry, error) {
	if !levelDBEntryDataIsBinary(data) {
		return snapshotEntry{}, errors.New("hatriecache: invalid binary leveldb entry")
	}
	reader := levelDBBinaryReader{binaryFieldReader: newBinaryFieldReader(data[len(levelDBBinaryMagic):])}
	key, err := reader.readString()
	if err != nil {
		return snapshotEntry{}, err
	}
	entryType, err := reader.readString()
	if err != nil {
		return snapshotEntry{}, err
	}
	entry := snapshotEntry{
		Key:  key,
		Type: entryType,
	}
	if err := reader.readSnapshotEntryValue(&entry); err != nil {
		return snapshotEntry{}, err
	}
	entry.ExpiresAt, err = reader.readTimePtr()
	if err != nil {
		return snapshotEntry{}, err
	}
	entry.Stats, err = reader.readKeyStatsPtr()
	if err != nil {
		return snapshotEntry{}, err
	}
	if !reader.done() {
		return snapshotEntry{}, errors.New("hatriecache: invalid trailing binary leveldb entry data")
	}
	return entry, nil
}

func TestDenseStringDecode(t *testing.T) {
	expiry := time.Unix(1900000000, 1234)
	for _, entry := range []snapshotEntry{
		{Type: "string"},
		{Key: "key\x00", Type: "string", String: "value\xff\x00", ExpiresAt: &expiry, Stats: &KeyStats{Reads: 3, Hits: 2}},
		{Key: "counter", Type: "counter", Counter: -12},
		{Key: "bytes", Type: "bytes", rawBytes: []byte("payload")},
	} {
		raw, err := marshalLevelDBEntryBinary(entry)
		if err != nil {
			t.Fatal(err)
		}
		check := func(data []byte) {
			t.Helper()
			want, refErr := referenceDenseStringDecode(data)
			buf := bytes.Clone(data)
			got, gotErr := unmarshalLevelDBEntryBinary(buf)
			if reflect.TypeOf(gotErr) != reflect.TypeOf(refErr) || fmt.Sprint(gotErr) != fmt.Sprint(refErr) || !reflect.DeepEqual(got, want) {
				t.Fatalf("%x: got %#v, %v, want %#v, %v", data, got, gotErr, want, refErr)
			}
			if entry.Type == "string" && gotErr == nil {
				clear(buf)
				if !reflect.DeepEqual(got, want) {
					t.Fatal("decoded string entry borrows input")
				}
			}
		}
		if _, err := referenceDenseStringDecode(raw); err != nil {
			t.Fatal(err)
		}
		for i := 0; i <= len(raw); i++ {
			check(raw[:i])
		}
		check(append(bytes.Clone(raw), 0))
		for i := range raw {
			bad := bytes.Clone(raw)
			bad[i] ^= 0xff
			check(bad)
		}
	}
}
