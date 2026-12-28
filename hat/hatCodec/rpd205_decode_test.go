package hatCodec

import (
	"bytes"
	"slices"
	"testing"
)

func checkRPD205(t *testing.T, payload []byte, want []uint64, valid bool) {
	t.Helper()
	for _, compact := range []bool{false, true} {
		input := bytes.Clone(payload)
		decode, invalid := DecodeBitPackedUint64, ErrBitPackedNumericInvalid
		if compact {
			input = append([]byte("HCS1\x01"), input...)
			decode, invalid = DecodeCompactUint64, ErrCompactUint64Invalid
		}
		before := bytes.Clone(input)
		got, err := decode(input)
		if !bytes.Equal(input, before) {
			t.Fatal("decoder modified input")
		}
		if !valid {
			if err != invalid || got != nil {
				t.Fatalf("compact=%t: expected nil and %v, got %v, %v", compact, invalid, got, err)
			}
			continue
		}
		if err != nil || got == nil || !slices.Equal(got, want) {
			t.Fatalf("compact=%t: incorrect result for %d bytes, %v", compact, len(input), err)
		}
		got[0]++
		if !bytes.Equal(input, before) {
			t.Fatal("result aliases input")
		}
	}
}

func TestRPD205Boundaries(t *testing.T) {
	for width := 0; width <= 64; width++ {
		for _, n := range []int{1, 7, 8, 9, 127, 128, 129} {
			values := make([]uint64, n)
			mask := uint64(1)<<width - 1
			for i := range values {
				values[i] = uint64(i) * 0x9e3779b97f4a7c15 & mask
			}
			values[n-1] = mask
			wire := rpd204Reference(values, width)
			checkRPD205(t, wire, values, true)
			checkRPD205(t, wire[:len(wire)-1], nil, false)
			checkRPD205(t, append(bytes.Clone(wire), 0), nil, false)
			if n*width%8 != 0 {
				wire[len(wire)-1] |= 0x80
				checkRPD205(t, wire, nil, false)
			}
		}
	}
	// Preserve accepted wider-than-needed encodings and extended count.
	for width := 8; width <= 64; width += 8 {
		values := []uint64{1, 0, 3}
		wire := rpd204Reference(values, width)
		extended := append([]byte{0x83, 0}, wire[1:]...)
		checkRPD205(t, extended, values, true)
		checkRPD205(t, extended[:len(extended)-1], nil, false)
		checkRPD205(t, append(extended, 0), nil, false)
	}
}

type rpd205Case struct {
	name   string
	input  []byte
	values []uint64
	decode func([]byte) ([]uint64, error)
}

func rpd205Cases() []rpd205Case {
	var cases []rpd205Case
	for _, tc := range rpd204PackingCases() {
		if tc.width == 0 || tc.width == 1 {
			continue
		}
		wire := rpd204Reference(tc.values, tc.width)
		cases = append(cases, rpd205Case{tc.name, wire, tc.values, DecodeBitPackedUint64})
		switch tc.width {
		case 8, 16, 24, 40, 48, 56:
			compact := append([]byte("HCS1\x01"), wire...)
			cases = append(cases, rpd205Case{"compact" + tc.name, compact, tc.values, DecodeCompactUint64})
		}
	}
	return cases
}

func TestRPD205Decode(t *testing.T) {
	for _, tc := range rpd205Cases() {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.decode(tc.input)
			if err != nil || !slices.Equal(got, tc.values) {
				t.Fatalf("incorrect decoded workload, %v", err)
			}
		})
	}
}

func BenchmarkRPD205Decode(b *testing.B) {
	for _, tc := range rpd205Cases() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got, err := tc.decode(tc.input)
				if err != nil {
					b.Fatal(err)
				}
				defaultValueSuppressionBenchmarkValuesSink = got
			}
		})
	}
}
