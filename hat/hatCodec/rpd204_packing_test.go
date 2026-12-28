package hatCodec

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
	"testing"
)

// Independent bit cursor for the legacy count, width and little-endian stream.
func rpd204Reference(values []uint64, width int) []byte {
	if len(values) == 0 {
		return []byte{}
	}
	out := binary.AppendUvarint(nil, uint64(len(values)))
	out = append(out, byte(width))
	var used uint
	for _, v := range values {
		for range width {
			if used == 0 {
				out = append(out, 0)
			}
			out[len(out)-1] |= byte(v&1) << used
			used = (used + 1) % 8
			v >>= 1
		}
	}
	return out
}

func checkRPD204(t *testing.T, values []uint64, width int) {
	t.Helper()
	before := slices.Clone(values)
	var union uint64
	for _, v := range values {
		union |= v
	}
	if bits.Len64(union) != width || compactUint64BitWidth(values) != width {
		t.Fatalf("width mismatch at %d", width)
	}
	want := rpd204Reference(values, width)
	got, err := EncodeBitPackedUint64(values)
	if err != nil || got == nil || !bytes.Equal(got, want) {
		t.Fatalf("width %d count %d public encoding mismatch: %v", width, len(values), err)
	}
	if len(values) != 0 {
		_, n := binary.Uvarint(want)
		payload := want[n+1:]
		buf := make([]byte, len(payload)+2)
		buf[0], buf[len(buf)-1] = 1, 2
		compactUint64EncodeBitPackedValues(buf[1:len(buf)-1], values, width)
		if !bytes.Equal(buf[1:len(buf)-1], payload) || buf[0] != 1 || buf[len(buf)-1] != 2 {
			t.Fatalf("width %d count %d compact payload mismatch", width, len(values))
		}
	}
	decoded, err := DecodeBitPackedUint64(got)
	if err != nil || !slices.Equal(decoded, before) || !slices.Equal(values, before) {
		t.Fatalf("width %d count %d round trip or mutation: %v", width, len(values), err)
	}
}

func TestRPD204Widths(t *testing.T) {
	checkRPD204(t, nil, 0)
	for width := 0; width <= 64; width++ {
		mask := uint64(1)<<width - 1
		for _, count := range []int{1, 2, 7, 8, 9, 15, 16, 17, 127, 128, 129, 1024} {
			values := make([]uint64, count)
			for i := range values {
				values[i] = (uint64(i) * 0x9e3779b97f4a7c15) & mask
			}
			values[count-1] = mask
			checkRPD204(t, values, width)
		}
	}
}

type rpd204Case struct {
	name   string
	width  int
	values []uint64
}

func rpd204Cases() []rpd204Case {
	cases := []rpd204Case{
		{"byte", 8, nil}, {"word", 16, nil}, {"dword", 32, nil}, {"full", 64, nil},
		{"zero", 0, nil}, {"one", 1, nil}, {"seven", 7, nil}, {"sparse41", 41, nil},
	}
	for j, tc := range cases {
		width := tc.width
		if width == 41 {
			cases[j].values = benchmarkDefaultValueSuppressionValues()
			continue
		}
		values := make([]uint64, 1024)
		for i := range values {
			values[i] = (uint64(i) * 0x9e3779b97f4a7c15) & (uint64(1)<<width - 1)
			if width == 8 {
				values[i] = uint64(i % 256) // BenchmarkEncodeBitPackedUint64
			}
		}
		cases[j].values = values
	}
	return cases
}

// Keep the shared selector and decoder corpus unchanged.
func rpd204PackingCases() []rpd204Case {
	cases := rpd204Cases()
	for _, tc := range []rpd204Case{
		{"bits24", 24, nil}, {"bits40", 40, nil}, {"bits48", 48, nil}, {"bits56", 56, nil},
	} {
		tc.values = make([]uint64, 1024)
		mask := uint64(1)<<tc.width - 1
		for i := range tc.values {
			tc.values[i] = (uint64(i) * 0x9e3779b97f4a7c15) & mask
		}
		tc.values[len(tc.values)-1] = mask
		cases = append(cases, tc)
	}
	return cases
}

func TestRPD204Packing(t *testing.T) {
	for _, tc := range rpd204PackingCases() {
		t.Run(tc.name, func(t *testing.T) {
			checkRPD204(t, tc.values, tc.width)
		})
	}
}

func BenchmarkRPD204Packing(b *testing.B) {
	for _, tc := range rpd204PackingCases() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				encoded, err := EncodeBitPackedUint64(tc.values)
				if err != nil {
					b.Fatal(err)
				}
				defaultValueSuppressionBenchmarkBytesSink = encoded
			}
		})
	}
}
