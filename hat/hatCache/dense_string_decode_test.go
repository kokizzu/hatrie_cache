package hatCache

import (
	"bytes"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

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
