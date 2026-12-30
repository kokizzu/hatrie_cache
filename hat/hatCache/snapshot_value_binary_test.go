package hatCache

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"runtime"
	"strings"
	"testing"
)

func TestSnapshotValueBinaryBytesRetention(t *testing.T) {
	raw := bytes.Repeat([]byte{0, 255, 19, 87}, 1024)
	want := Map{"nested": Slice{"", "AQI=", base64.StdEncoding.EncodeToString(raw)}}
	for _, magic := range [][]byte{snapshotValueBinaryMagicV1, snapshotValueBinaryMagic} {
		t.Run(fmt.Sprintf("v%d", magic[len(magic)-1]), func(t *testing.T) {
			writer := newBinaryFieldWriter(magic, len(raw)+64)
			writer.buf = append(writer.buf, snapshotValueBinaryObject, 1)
			writer.writeString("nested")
			writer.buf = append(writer.buf, snapshotValueBinaryArray, 3)
			for _, data := range [][]byte{nil, {1, 2}, raw} {
				writer.buf = append(writer.buf, snapshotValueBinaryBytes)
				writer.writeBytes(data)
			}
			wire := writer.bytes()
			before := bytes.Clone(wire)
			end := len(wire) - len(raw)
			overflow := append(bytes.Clone(wire[:end-2]), bytes.Repeat([]byte{255}, 11)...)
			var saved [4][16]any
			t.Run("concurrent", func(t *testing.T) {
				for i := range saved {
					t.Run("reader", func(t *testing.T) {
						t.Parallel()
						for j := range saved[i] {
							got, err := unmarshalSnapshotValueBinary(wire)
							if err != nil || !reflect.DeepEqual(got, want) {
								t.Fatalf("nested decode %d: %v", j, err)
							}
							saved[i][j] = got
							for _, cut := range []int{end - 1, len(wire) - 1} {
								if partial, err := unmarshalSnapshotValueBinary(wire[:cut]); partial != nil || err != io.ErrUnexpectedEOF {
									t.Fatalf("truncation at %d: %v", cut, err)
								}
							}
							if partial, err := unmarshalSnapshotValueBinary(overflow); partial != nil || err == nil || err.Error() != "hatriecache: invalid binary unsigned integer" {
								t.Fatalf("length overflow: %v", err)
							}
						}
					})
				}
			})
			if !bytes.Equal(before, wire) {
				t.Fatal("reader modified shared input")
			}
			clear(wire)
			runtime.GC()
			for _, row := range saved {
				for _, got := range row {
					if !reflect.DeepEqual(got, want) {
						t.Fatal("retained output changed after source reuse")
					}
				}
			}
		})
	}
}

func fixedBinaryEntries(tb testing.TB) []snapshotEntry {
	tb.Helper()
	entries := populatedHotEntries(tb)
	for i := range entries {
		entries[i].Stats = nil
	}
	built, staged, _ := hotXorSnapshots(tb)
	large := largeXorSnapshot(tb)
	return append(entries,
		snapshotEntry{Key: "built", Type: "xor_filter", XorFilter: &built},
		snapshotEntry{Key: "large", Type: "xor_filter", XorFilter: &large},
		snapshotEntry{Key: "empty", Type: "xor_filter", XorFilter: &xorFilterSnapshot{Built: true, ExpectedItems: 8}},
		snapshotEntry{Key: "staged", Type: "xor_filter", XorFilter: &staged},
		snapshotEntry{Key: "control", Type: "string", String: "unchanged"})
}

func fixedBinaryRecord(tb testing.TB, want snapshotEntry) []byte {
	tb.Helper()
	wire, err := marshalLevelDBEntryBinary(want)
	if err != nil || !levelDBEntryDataIsBinary(wire) {
		tb.Fatalf("%s binary encoding: %v", want.Key, err)
	}
	return wire
}

func TestFixedBinaryDecodeInputs(t *testing.T) {
	var manifest strings.Builder
	for _, want := range fixedBinaryEntries(t) {
		wire := fixedBinaryRecord(t, want)
		before := bytes.Clone(wire)
		expected, err := json.Marshal(want)
		if err != nil {
			t.Fatal(err)
		}
		for i := range 7 {
			got, err := decodeLevelDBEntryForKey(want.Key, wire)
			if err != nil || !reflect.DeepEqual(got, want) || !bytes.Equal(wire, before) {
				t.Fatalf("%s call %d changed input or output: %v", want.Key, i, err)
			}
		}
		fmt.Fprintf(&manifest, "%s 7 %d %d %x %x\n", want.Key, len(wire), len(expected),
			sha256.Sum256(wire), sha256.Sum256(expected))
	}
	checkHotManifest(t, manifest.String(), "fixed-binary", "8318ddac7f529f3c7574165a98fbca761ce6bd78b226a466c7d5d5f484b9c57d")
}

func BenchmarkFixedBinaryDecode(b *testing.B) {
	for _, want := range fixedBinaryEntries(b) {
		b.Run(want.Key, func(b *testing.B) {
			wire := fixedBinaryRecord(b, want)
			before := bytes.Clone(wire)
			got, err := decodeLevelDBEntryForKey(want.Key, wire)
			if err != nil || !reflect.DeepEqual(got, want) {
				b.Fatalf("warmup mismatch: %v", err)
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err = decodeLevelDBEntryForKey(want.Key, wire)
			}
			if err != nil || !reflect.DeepEqual(got, want) || !bytes.Equal(wire, before) {
				b.Fatalf("record or output mismatch: %v", err)
			}
		})
	}
}

func TestFixedBinaryDecodeRetention(t *testing.T) {
	for _, want := range fixedBinaryEntries(t) {
		t.Run(want.Key, func(t *testing.T) {
			wire := fixedBinaryRecord(t, want)
			before := bytes.Clone(wire)
			trailing := append(bytes.Clone(wire), 0)
			if want.Type != "string" {
				_, payload := levelDBBinaryValuePayloadForTest(t, wire)
				if !snapshotValueDataIsBinary(payload) {
					t.Fatal("expected binary snapshot payload")
				}
				if got, err := unmarshalSnapshotValueBinary(payload[:len(payload)-1]); got != nil || err != io.ErrUnexpectedEOF {
					t.Fatalf("truncated payload: %v", err)
				}
				if got, err := unmarshalSnapshotValueBinary(append(bytes.Clone(payload), 0)); got != nil || err == nil || err.Error() != "hatriecache: invalid trailing binary snapshot value data" {
					t.Fatalf("trailing payload: %v", err)
				}
			}
			var saved [4][8]snapshotEntry
			t.Run("concurrent", func(t *testing.T) {
				for i := range saved {
					t.Run("reader", func(t *testing.T) {
						t.Parallel()
						for j := range saved[i] {
							got, err := decodeLevelDBEntryForKey(want.Key, wire)
							if err != nil || !reflect.DeepEqual(got, want) {
								t.Fatalf("decode %d: %v", j, err)
							}
							saved[i][j] = got
							if partial, err := decodeLevelDBEntryForKey(want.Key, wire[:len(wire)-1]); err != io.ErrUnexpectedEOF || !reflect.DeepEqual(partial, snapshotEntry{}) {
								t.Fatalf("truncated record: %v", err)
							}
							if partial, err := decodeLevelDBEntryForKey(want.Key, trailing); err == nil || err.Error() != "hatriecache: invalid trailing binary leveldb entry data" || !reflect.DeepEqual(partial, snapshotEntry{}) {
								t.Fatalf("trailing record: %v", err)
							}
						}
					})
				}
			})
			if !bytes.Equal(wire, before) {
				t.Fatal("shared record changed")
			}
			clear(wire)
			runtime.GC()
			for _, row := range saved {
				for _, got := range row {
					if !reflect.DeepEqual(got, want) {
						t.Fatal("retained entry changed after source reuse")
					}
				}
			}
		})
	}
}

func TestFixedBinaryDecodeOwnership(t *testing.T) {
	checkBinaryDecodeOwnership(t, fixedBinaryEntries(t), "fixed", isolateSnapshotHeap(t, "FIXED"))
}

func TestContainerBinaryDecodeOwnership(t *testing.T) {
	checkBinaryDecodeOwnership(t, containerBinaryEntries(t), "container", false)
}

func containerBinaryEntries(t *testing.T) []snapshotEntry {
	t.Helper()
	var entries []snapshotEntry
	for _, tc := range []struct {
		name string
		keys []int
	}{
		{"single", []int{1}},
		{"array", []int{4096}},
		{"bitmap", []int{4097}},
		{"mixed", []int{1, 4096, 4097}},
	} {
		r, s := newRoaringBitmapData(), newSparseBitsetData()
		for key, count := range tc.keys {
			for i := 0; i < count; i++ {
				value := key<<16 | i
				r.Add(uint32(value))
				s.Add(uint64(value))
			}
		}
		rs, ss := r.Snapshot(), s.Snapshot()
		if len(rs.Containers) != len(tc.keys) || len(ss.Containers) != len(tc.keys) {
			t.Fatalf("%s container count changed", tc.name)
		}
		for i, count := range tc.keys {
			rk, sk := roaringBitmapContainerKindArray, sparseBitsetContainerKindArray
			if count > 4096 {
				rk, sk = roaringBitmapContainerKindBits, sparseBitsetContainerKindBits
			}
			if rs.Containers[i].Kind != rk || ss.Containers[i].Kind != sk {
				t.Fatalf("%s unexpected container kind at %d", tc.name, i)
			}
		}
		entries = append(entries,
			snapshotEntry{Key: "roaring_" + tc.name, Type: "roaring_bitmap", RoaringBitmap: &rs},
			snapshotEntry{Key: "sparse_" + tc.name, Type: "sparse_bitset", SparseBitset: &ss})
	}
	return entries
}

func TestContainerBinaryWriterParity(t *testing.T) {
	for _, entry := range containerBinaryEntries(t) {
		t.Run(entry.Key, func(t *testing.T) {
			want, err := marshalFixedLevelDBEntryBinaryBufferedForTest(entry)
			if err != nil {
				t.Fatal(err)
			}
			prefix := []byte("prefix")
			wire, err := appendReplicationValueBinary(bytes.Clone(prefix), entry)
			if err != nil {
				t.Fatal(err)
			}
			dst := make([]byte, len(prefix), len(wire))
			copy(dst, prefix)
			var record, got []byte
			storage := testing.AllocsPerRun(30, func() {
				record, err = marshalLevelDBEntryBinary(entry)
				if err != nil || !bytes.Equal(record, want) {
					t.Fatalf("storage differs from buffered encoding: %v", err)
				}
			})
			reuse := testing.AllocsPerRun(30, func() {
				got, err = appendCanonicalReplicationValueBinary(dst, entry)
				if err != nil || !bytes.Equal(got, wire) || &got[0] != &dst[0] {
					t.Fatalf("replication differs from validated encoding or replaced destination: %v", err)
				}
			})
			if !raceEnabled && (storage != 1 || reuse != 0) {
				t.Errorf("allocations for storage/reuse = %.0f/%.0f, want 1/0", storage, reuse)
			}
			// Two extra characters invalidate the length hint. Four preserve
			// alignment but make the predicted decoded size too large.
			var payload *string
			if entry.RoaringBitmap != nil {
				c := &entry.RoaringBitmap.Containers[0]
				payload = &c.Values
				if c.Kind == roaringBitmapContainerKindBits {
					payload = &c.Bits
				}
			} else {
				c := &entry.SparseBitset.Containers[0]
				payload = &c.Values
				if c.Kind == sparseBitsetContainerKindBits {
					payload = &c.Bits
				}
			}
			original := *payload
			for _, wrap := range []string{"\r\n", "\r\n\r\n"} {
				*payload = original[:2] + wrap + original[2:]
				record, err = marshalLevelDBEntryBinary(entry)
				if err != nil || !bytes.Equal(record, want) {
					t.Fatalf("%q storage fallback changed bytes: %v", wrap, err)
				}
				clear(dst[len(dst):cap(dst)])
				got, err = appendCanonicalReplicationValueBinary(dst, entry)
				if err != nil || !bytes.Equal(got, wire) || &got[0] != &dst[0] {
					t.Fatalf("%q replication fallback changed bytes or destination: %v", wrap, err)
				}
			}
		})
	}
}

func checkBinaryDecodeOwnership(t *testing.T, entries []snapshotEntry, family string, measure bool) {
	t.Helper()
	for _, want := range entries {
		t.Run(want.Key, func(t *testing.T) {
			wire := fixedBinaryRecord(t, want)
			before := bytes.Clone(wire)
			got, err := decodeLevelDBEntryForKey(want.Key, wire)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("initial decode mismatch: %v", err)
			}
			if measure {
				checkSnapshotHeap(t, family, want.Key, func() snapshotEntry {
					entry, err := decodeLevelDBEntryForKey(want.Key, wire)
					if err != nil {
						t.Fatal(err)
					}
					return entry
				}, func(entry snapshotEntry) bool {
					return bytes.Equal(wire, before) && reflect.DeepEqual(entry, want)
				})
				return
			}
			var held snapshotEntry
			allocs := testing.AllocsPerRun(30, func() {
				held, err = decodeLevelDBEntryForKey(want.Key, wire)
				if err != nil {
					t.Fatal(err)
				}
			})
			if !bytes.Equal(wire, before) {
				t.Fatal("decoder mutated input")
			}
			clear(wire)
			runtime.GC()
			if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(held, want) {
				t.Fatal("retained entry differs after source reuse")
			}
			t.Logf("%s-binary-cost %s %.0f", family, want.Key, allocs)
		})
	}
}

func binaryByteSizes() []int {
	return []int{0, 1, 2, 3, 24, 25, 127, 128, 65536}
}

func binaryBytePayload(n int) ([]byte, string) {
	raw := make([]byte, n)
	for i := range raw {
		raw[i] = byte(i*137 + 251)
	}
	return raw, base64.StdEncoding.EncodeToString(raw)
}

func binaryByteWire(magic, raw []byte) []byte {
	writer := newBinaryFieldWriter(magic, len(magic)+len(raw)+12)
	writer.buf = append(writer.buf, snapshotValueBinaryBytes)
	writer.writeBytes(raw)
	return writer.bytes()
}

func binaryByteCases(visit func(name string, wire []byte, want string)) {
	for _, n := range binaryByteSizes() {
		raw, want := binaryBytePayload(n)
		for _, magic := range [][]byte{snapshotValueBinaryMagicV1, snapshotValueBinaryMagic} {
			visit(fmt.Sprintf("v%d_%d", magic[len(magic)-1], n), binaryByteWire(magic, raw), want)
		}
	}
}

func TestSnapshotValueBinaryBytesInputs(t *testing.T) {
	var manifest strings.Builder
	binaryByteCases(func(name string, wire []byte, want string) {
		before := bytes.Clone(wire)
		for i := range 7 {
			got, err := unmarshalSnapshotValueBinary(wire)
			if err != nil || got != want || !bytes.Equal(wire, before) {
				t.Fatalf("%s call %d changed input or output: %v", name, i, err)
			}
		}
		fmt.Fprintf(&manifest, "%s 7 %d %d %x %x\n", name, len(wire), len(want),
			sha256.Sum256(wire), sha256.Sum256([]byte(want)))
	})
	checkHotManifest(t, manifest.String(), "binary-owned", "36f01b5b002f3973eda837a0f862f39765b7ebbeb1ef93669039de76cae997e9")
}

func BenchmarkSnapshotValueBinaryBytes(b *testing.B) {
	binaryByteCases(func(name string, wire []byte, want string) {
		b.Run(name, func(b *testing.B) {
			before := bytes.Clone(wire)
			got, err := unmarshalSnapshotValueBinary(wire)
			if err != nil || got != want {
				b.Fatalf("warmup mismatch: %v", err)
			}
			b.ReportAllocs()
			for b.Loop() {
				got, err = unmarshalSnapshotValueBinary(wire)
			}
			if err != nil || got != want || !bytes.Equal(before, wire) {
				b.Fatalf("snapshot or input mismatch: %v", err)
			}
		})
	})
}

func TestSnapshotValueBinaryBytesOwnership(t *testing.T) {
	measure := isolateSnapshotHeap(t, "BINARY")
	for _, n := range binaryByteSizes() {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			raw, want := binaryBytePayload(n)
			entry := snapshotEntry{Key: "nested", Type: "map", Map: Map{"payload": raw}}
			record, err := marshalLevelDBEntry(entry, StorageFormatBinary)
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := decodeLevelDBEntry(record)
			if err != nil {
				t.Fatal(err)
			}
			clear(record)
			for _, magic := range [][]byte{snapshotValueBinaryMagicV1, snapshotValueBinaryMagic} {
				wire := binaryByteWire(magic, raw)
				before := bytes.Clone(wire)
				if _, err := unmarshalSnapshotValueBinary(wire[:len(wire)-1]); err != io.ErrUnexpectedEOF {
					t.Fatalf("truncation error = %v", err)
				}
				if _, err := unmarshalSnapshotValueBinary(append(wire, 0)); err == nil || err.Error() != "hatriecache: invalid trailing binary snapshot value data" {
					t.Fatalf("trailing error = %v", err)
				}
				if measure {
					name := fmt.Sprintf("v%d_%d", magic[len(magic)-1], n)
					checkSnapshotHeap(t, "binary", name, func() any {
						got, err := unmarshalSnapshotValueBinary(wire)
						if err != nil {
							t.Fatal(err)
						}
						return got
					}, func(got any) bool {
						return got == want && bytes.Equal(wire, before)
					})
					continue
				}
				var held any
				allocs := testing.AllocsPerRun(30, func() {
					held, err = unmarshalSnapshotValueBinary(wire)
					if err != nil || held != want {
						t.Fatalf("decode mismatch: %v", err)
					}
				})
				if !bytes.Equal(wire, before) {
					t.Fatal("decoder mutated input")
				}
				clear(wire)
				runtime.GC()
				if held != want || decoded.Map["payload"] != want {
					t.Fatal("decoded string changed after input reuse")
				}
				t.Logf("binary-byte-cost %d %d %.0f", magic[len(magic)-1], n, allocs)
			}
		})
	}
}

func TestSnapshotValueBinaryMapOrderIsDeterministic(t *testing.T) {
	ascending := make(Map, 16)
	descending := make(Map, 16)
	for index := 0; index < 16; index++ {
		ascending[fmt.Sprintf("field:%02d", index)] = index
	}
	for index := 15; index >= 0; index-- {
		descending[fmt.Sprintf("field:%02d", index)] = index
	}
	first, ok, err := marshalSnapshotCollectionValueBinary(ascending)
	if err != nil || !ok {
		t.Fatalf("marshalSnapshotCollectionValueBinary(ascending) = ok %t, err %v", ok, err)
	}
	second, ok, err := marshalSnapshotCollectionValueBinary(descending)
	if err != nil || !ok {
		t.Fatalf("marshalSnapshotCollectionValueBinary(descending) = ok %t, err %v", ok, err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("binary map bytes depend on insertion order:\nascending % x\ndescending % x", first, second)
	}
}

func BenchmarkSnapshotValueBinaryMapEncode(b *testing.B) {
	for _, fields := range []int{1, 2, 4, 8, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", fields), func(b *testing.B) {
			value := make(Map, fields)
			for index := 0; index < fields; index++ {
				value[fmt.Sprintf("field:%02d", index)] = "value"
			}
			payload, ok, err := marshalSnapshotCollectionValueBinary(value)
			if err != nil || !ok {
				b.Fatalf("marshalSnapshotCollectionValueBinary() = ok %t, err %v", ok, err)
			}
			b.ReportAllocs()
			b.ReportMetric(float64(len(payload)), "payload_B/op")
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				if _, ok, err := marshalSnapshotCollectionValueBinary(value); err != nil || !ok {
					b.Fatalf("marshalSnapshotCollectionValueBinary() = ok %t, err %v", ok, err)
				}
			}
		})
	}
}
