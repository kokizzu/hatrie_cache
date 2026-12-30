package hatCache

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"
)

func denseDecodeEntries() []snapshotEntry {
	return append(benchmarkStructuredFallbackEntries(),
		snapshotEntry{Key: "string", Type: "string", String: "saved:string"},
		snapshotEntry{Key: "counter", Type: "counter", Counter: -12},
		snapshotEntry{Key: "bytes", Type: "bytes", rawBytes: []byte("payload")})
}

func TestConcurrentDenseDecoders(t *testing.T) {
	for _, entry := range denseDecodeEntries() {
		t.Run(entry.Key, func(t *testing.T) {
			expiry := time.Unix(1900000000, 123)
			entry.ExpiresAt = &expiry
			entry.Stats = &KeyStats{Reads: 7}
			stored, err := marshalLevelDBEntryBinary(entry)
			if err != nil {
				t.Fatal(err)
			}
			replica, err := marshalReplicationValueBinary(entry)
			if err != nil {
				t.Fatal(err)
			}
			originalStore, originalReplica := bytes.Clone(stored), bytes.Clone(replica)
			type sample struct {
				input  []byte
				decode func([]byte) (snapshotEntry, error)
				want   snapshotEntry
				err    error
			}
			var cases []sample
			for _, cut := range []int{0, 1} {
				s, r := stored[:len(stored)-cut], replica[:len(replica)-cut]
				wantS, errS := referenceDenseStringDecode(bytes.Clone(s))
				wantR, errR := referenceReplicationDecode(entry.Key, bytes.Clone(r))
				if (errS == nil) != (cut == 0) || (errR == nil) != (cut == 0) {
					t.Fatal("unexpected reference result", cut, errS, errR)
				}
				cases = append(cases, sample{s, unmarshalLevelDBEntryBinary, wantS, errS},
					sample{r, func(data []byte) (snapshotEntry, error) {
						return unmarshalReplicationValueBinary(entry.Key, data)
					}, wantR, errR})
			}
			var ready, workers sync.WaitGroup
			start := make(chan struct{})
			ready.Add(8)
			for worker := range 8 {
				workers.Go(func() {
					ready.Done()
					<-start
					for range 16 {
						for i := range cases {
							index := (worker + i) % len(cases)
							c := &cases[index]
							got, err := c.decode(c.input)
							if reflect.TypeOf(err) != reflect.TypeOf(c.err) || fmt.Sprint(err) != fmt.Sprint(c.err) ||
								!reflect.DeepEqual(got, c.want) {
								t.Errorf("worker %d case %d mismatch: got error %v, want %v", worker, index, err, c.err)
								return
							}
						}
					}
				})
			}
			ready.Wait()
			close(start)
			workers.Wait()
			if !bytes.Equal(stored, originalStore) || !bytes.Equal(replica, originalReplica) {
				t.Fatal("decoder modified shared input")
			}
		})
	}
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
	checkDenseResources(t, false)
}

func TestDenseReplicationResources(t *testing.T) {
	checkDenseResources(t, true)
}

func checkDenseResources(t *testing.T, replication bool) {
	if os.Getenv("HATRIE_DECODE_RESOURCES") != "1" {
		t.Skip("use make inspect-restore-decode-resources")
	}
	if runtime.GOMAXPROCS(0) != 1 || os.Getenv("GOGC") != "off" || os.Getenv("GOMEMLIMIT") != "off" {
		t.Fatal("require one P and no automatic GC")
	}
	for _, entry := range denseDecodeEntries() {
		encode := marshalLevelDBEntryBinary
		reference := referenceDenseStringDecode
		actual := unmarshalLevelDBEntryBinary
		if replication {
			encode = marshalReplicationValueBinary
			reference = func(data []byte) (snapshotEntry, error) { return referenceReplicationDecode(entry.Key, data) }
			actual = func(data []byte) (snapshotEntry, error) { return unmarshalReplicationValueBinary(entry.Key, data) }
		}
		raw, err := encode(entry)
		if err != nil {
			t.Fatal(err)
		}
		want, err := reference(raw)
		if err != nil {
			t.Fatal(err)
		}
		decode := func() snapshotEntry {
			value, err := actual(raw)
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
		name := entry.Key
		if replication {
			name = "replication/" + name
		}
		t.Logf("decode-cost %s %d %d", name, sizes[2], counts[2])
	}
}

// Keep c23c47785 dispatch independent of changes to the shared reader.
func (reader *levelDBBinaryReader) referenceSnapshotEntryValue(entry *snapshotEntry) error {
	switch entry.Type {
	case "counter":
		value, err := reader.readVarint()
		if err != nil {
			return err
		}
		if value < int64(-1<<31) || value > int64(1<<31-1) {
			return errors.New("hatriecache: binary counter is outside int32 range")
		}
		entry.Counter = int32(value)
	case "string":
		value, err := reader.readString()
		if err != nil {
			return err
		}
		entry.String = value
	case "bytes":
		value, err := reader.readBytes()
		if err != nil {
			return err
		}
		entry.rawBytes = value
	default:
		payload, err := reader.readBytes()
		if err != nil {
			return err
		}
		return unmarshalSnapshotEntryValueJSON(payload, entry)
	}
	return nil
}

func referenceReplicationDecode(key string, data []byte) (snapshotEntry, error) {
	if !replicationValueDataIsBinary(data) {
		return snapshotEntry{}, errors.New("hatriecache: invalid binary replication value")
	}
	reader := levelDBBinaryReader{binaryFieldReader: newBinaryFieldReader(data[len(replicationValueBinaryMagic):])}
	entryType, err := reader.readString()
	if err != nil {
		return snapshotEntry{}, err
	}
	entry := snapshotEntry{Key: key, Type: entryType}
	if err := reader.referenceSnapshotEntryValue(&entry); err != nil {
		return snapshotEntry{}, err
	}
	entry.ExpiresAt, err = reader.readTimePtr()
	if err != nil {
		return snapshotEntry{}, err
	}
	if !reader.done() {
		return snapshotEntry{}, errors.New("hatriecache: invalid trailing binary replication value data")
	}
	return entry, nil
}

func TestDenseReplicationDecode(t *testing.T) {
	// A present zero-length payload must still reach structured decoding.
	for _, kind := range []string{"map", "unknown"} {
		body := append([]byte{byte(len(kind))}, kind...)
		body = append(body, 0, 0) // Empty payload and no expiry.
		replica := append(bytes.Clone(replicationValueBinaryMagic), body...)
		stored := append([]byte(levelDBBinaryMagic), 1, 'k')
		stored = append(append(stored, body...), 0) // No stats.
		want, refErr := referenceReplicationDecode("k", replica)
		got, err := unmarshalReplicationValueBinary("k", replica)
		if refErr == nil || reflect.TypeOf(err) != reflect.TypeOf(refErr) ||
			fmt.Sprint(err) != refErr.Error() || !reflect.DeepEqual(got, want) {
			t.Fatalf("empty replication %s: got %v, want %v", kind, err, refErr)
		}
		want, refErr = referenceDenseStringDecode(stored)
		got, err = unmarshalLevelDBEntryBinary(stored)
		if refErr == nil || reflect.TypeOf(err) != reflect.TypeOf(refErr) ||
			fmt.Sprint(err) != refErr.Error() || !reflect.DeepEqual(got, want) {
			t.Fatalf("empty storage %s: got %v, want %v", kind, err, refErr)
		}
	}
	expiry := time.Unix(1900000000, 123)
	for _, entry := range denseDecodeEntries() {
		t.Run(entry.Key, func(t *testing.T) {
			entry.ExpiresAt = &expiry
			entry.Stats = &KeyStats{Reads: 7}
			raw, err := marshalReplicationValueBinary(entry)
			if err != nil {
				t.Fatal(err)
			}
			const key = "external-key"
			check := func(data []byte, valid bool) {
				t.Helper()
				want, refErr := referenceReplicationDecode(key, data)
				buf := bytes.Clone(data)
				got, err := unmarshalReplicationValueBinary(key, buf)
				if (err == nil) != valid || reflect.TypeOf(err) != reflect.TypeOf(refErr) ||
					fmt.Sprint(err) != fmt.Sprint(refErr) || !reflect.DeepEqual(got, want) {
					t.Fatalf("length %d: got %v, want %v", len(data), err, refErr)
				}
				if !valid {
					return
				}
				if got.Key != key || got.Stats != nil || got.ExpiresAt == nil || !got.ExpiresAt.Equal(expiry) {
					t.Fatal("replication metadata mismatch")
				}
				clear(buf)
				if entry.Type == "bytes" {
					if len(got.rawBytes) == 0 || !bytes.Equal(got.rawBytes, make([]byte, len(got.rawBytes))) {
						t.Fatal("replication byte payload lost input alias")
					}
				} else if entry.Type == "string" && !reflect.DeepEqual(got, want) {
					t.Fatal("replication string borrows input")
				}
			}
			check(raw, true)
			for i := range raw {
				check(raw[:i], false)
			}
			check(append(bytes.Clone(raw), 0), false)
		})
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
	if err := reader.referenceSnapshotEntryValue(&entry); err != nil {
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

func TestDenseDecodeCounterBounds(t *testing.T) {
	header := append([]byte(levelDBBinaryMagic), "\x01k\x07counter"...)
	check := func(data []byte, valid bool, value int32) {
		t.Helper()
		want, refErr := referenceDenseStringDecode(data)
		got, err := unmarshalLevelDBEntryBinary(data)
		if (err == nil) != valid || reflect.TypeOf(err) != reflect.TypeOf(refErr) ||
			fmt.Sprint(err) != fmt.Sprint(refErr) || !reflect.DeepEqual(got, want) {
			t.Fatalf("%x: got %v, want %v, valid=%t", data, err, refErr, valid)
		}
		if valid && (got.Counter != value || got.Type != "counter" || got.Key != "k") {
			t.Fatalf("wrong counter entry for %d", value)
		}
	}
	for _, n := range []int64{-1 << 63, -1<<31 - 1, -1 << 31, -1, 0, 1, 1<<31 - 1, 1 << 31, 1<<63 - 1} {
		raw := binary.AppendVarint(bytes.Clone(header), n)
		check(raw[:len(raw)-1], false, 0)
		check(append(raw, 0, 0), n == int64(int32(n)), int32(n))
	}
	check(append(header, bytes.Repeat([]byte{0xff}, 11)...), false, 0)
}

func TestDenseDecodeLengths(t *testing.T) {
	for _, kind := range []string{"string", "bytes"} {
		for _, size := range []int{127, 128, 16383, 16384} {
			t.Run(fmt.Sprintf("%s/%d", kind, size), func(t *testing.T) {
				key := bytes.Repeat([]byte{0xfe}, size)
				payload := bytes.Repeat([]byte{0xff}, size)
				header := binary.AppendUvarint([]byte(levelDBBinaryMagic), uint64(size))
				header = append(header, key...)
				header = binary.AppendUvarint(header, uint64(len(kind)))
				header = append(header, kind...)
				raw := binary.AppendUvarint(bytes.Clone(header), uint64(size))
				start := len(raw)
				raw = append(raw, payload...)
				raw = append(raw, 0, 0) // No expiration or stats.
				want, err := referenceDenseStringDecode(raw)
				if err != nil {
					t.Fatal(err)
				}
				buf := bytes.Clone(raw)
				got, err := unmarshalLevelDBEntryBinary(buf)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("valid entry mismatch, error %v", err)
				}
				if kind == "bytes" && &got.rawBytes[0] != &buf[start] {
					t.Fatal("byte payload no longer aliases its input")
				}
				clear(buf)
				if got.Key != string(key) || got.Type != kind || (kind == "string" && got.String != string(payload)) {
					t.Fatal("string data aliases input")
				}
				for i, bad := range [][]byte{
					raw[:start-1], raw[:start+size-1], raw[:len(raw)-1],
					binary.AppendUvarint(bytes.Clone(header), ^uint64(0)),
					append(bytes.Clone(header), bytes.Repeat([]byte{0xff}, 11)...),
				} {
					want, refErr := referenceDenseStringDecode(bad)
					got, err := unmarshalLevelDBEntryBinary(bad)
					if refErr == nil || reflect.TypeOf(err) != reflect.TypeOf(refErr) ||
						fmt.Sprint(err) != refErr.Error() || !reflect.DeepEqual(got, want) {
						t.Fatalf("malformed case %d: got %v, want %v", i, err, refErr)
					}
				}
			})
		}
	}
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
