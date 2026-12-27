package hatCodec

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"slices"
	"testing"
)

// Build each eligible wire representation independently. Strictly shorter
// choices preserve the public raw, packed, suppressed tie preference.
func checkRPD203(t *testing.T, values []uint64) {
	t.Helper()
	before := slices.Clone(values)
	count := binary.AppendUvarint(nil, uint64(len(values)))
	raw := append([]byte("HCS1\x00"), count...)
	sparse := append([]byte("HCS1\x02"), count...)
	start := len(sparse)
	sparse = append(sparse, make([]byte, (len(values)+7)/8)...)
	zeros := 0
	for i, v := range values {
		raw = binary.LittleEndian.AppendUint64(raw, v)
		if v == 0 {
			zeros++
			continue
		}
		sparse[start+i/8] |= 1 << (i % 8)
		sparse = binary.AppendUvarint(sparse, v)
	}
	want := raw
	if len(values) > 0 {
		width := bits.Len64(slices.Max(values))
		packed := append([]byte("HCS1\x01"), rpd204Reference(values, width)...)
		if len(packed) < len(want) {
			want = packed
		}
		if zeros >= 8 && len(sparse) < len(want) {
			want = sparse
		}
	}
	choice := SelectCompactUint64Encoding(values)
	got, err := EncodeCompactUint64(values)
	if err != nil || byte(choice) != want[4] || !bytes.Equal(got, want) {
		t.Fatalf("count %d choice %d want %d, wire mismatch or error %v", len(values), choice, want[4], err)
	}
	back, err := DecodeCompactUint64(got)
	if err != nil || !slices.Equal(back, before) || !slices.Equal(values, before) {
		t.Fatalf("count %d input mutation or decode mismatch: %v", len(values), err)
	}
}

func TestRPD203Boundaries(t *testing.T) {
	checkRPD203(t, nil)
	checkRPD203(t, []uint64{1 << 55})                   // Raw and packed tie.
	checkRPD203(t, []uint64{1, 0, 0, 0, 0, 0, 0, 0, 0}) // Packed and suppressed tie.
	for width := 0; width <= 64; width++ {
		for _, n := range []int{1, 7, 8, 9, 10, 127, 128, 129} {
			values := make([]uint64, n)
			values[n-1] = uint64(1)<<width - 1
			checkRPD203(t, values)
			for i := range values {
				values[i] = uint64(1) << (i % 64) & (uint64(1)<<width - 1)
			}
			values[0] = uint64(1)<<width - 1
			checkRPD203(t, values)
		}
	}
}

func rpd203Cases() []rpd204Case {
	var cases []rpd204Case
	for _, tc := range rpd204Cases() {
		switch tc.name {
		case "byte", "word", "full", "sparse41":
			cases = append(cases, tc)
		}
	}
	return cases
}

func TestRPD203Width(t *testing.T) {
	for _, tc := range rpd203Cases() {
		t.Run("select"+tc.name, func(t *testing.T) {
			want := CompactUint64EncodingBitPacked
			switch tc.name {
			case "full":
				want = CompactUint64EncodingRaw
			case "sparse41":
				want = CompactUint64EncodingDefaultSuppressed
			}
			if got := SelectCompactUint64Encoding(tc.values); got != want {
				t.Fatalf("got %d want %d", got, want)
			}
		})
		t.Run("encode"+tc.name, func(t *testing.T) { checkRPD203(t, tc.values) })
	}
}

var rpd203Choice CompactUint64Encoding

func BenchmarkRPD203Width(b *testing.B) {
	for _, tc := range rpd203Cases() {
		b.Run("select"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rpd203Choice = SelectCompactUint64Encoding(tc.values)
			}
		})
		b.Run("encode"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				out, err := EncodeCompactUint64(tc.values)
				if err != nil {
					b.Fatal(err)
				}
				defaultValueSuppressionBenchmarkBytesSink = out
			}
		})
	}
}
