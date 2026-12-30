package hatCache

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"reflect"
	"runtime"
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

func TestSnapshotValueBinaryBytesOwnership(t *testing.T) {
	measure := isolateSnapshotHeap(t, "BINARY")
	for _, n := range []int{0, 1, 2, 3, 24, 25, 127, 128, 65536} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			raw := make([]byte, n)
			for i := range raw {
				raw[i] = byte(i*137 + 251)
			}
			want := base64.StdEncoding.EncodeToString(raw)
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
				writer := newBinaryFieldWriter(magic, len(magic)+n+12)
				writer.buf = append(writer.buf, snapshotValueBinaryBytes)
				writer.writeBytes(raw)
				wire := writer.bytes()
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
