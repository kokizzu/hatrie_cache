package hatCodec

import (
	"bytes"
	"slices"
	"strconv"
	"testing"
)

// Match the public packing and suppression benchmark sizes. A single final
// one makes the packed payload nonempty without changing the compact format.
func fts204Cases(t testing.TB) []rpd205Case {
	t.Helper()
	var cases []rpd205Case
	for _, width := range []int{0, 1} {
		for _, n := range []int{1024, 4096} {
			values := make([]uint64, n)
			values[n-1] = uint64(width)
			name := []string{"zero", "lastone"}[width] + strconv.Itoa(n)
			packed, err := EncodeBitPackedUint64(values)
			if err != nil || !bytes.Equal(packed, rpd204Reference(values, width)) {
				t.Fatalf("%s: packed wire mismatch: %v", name, err)
			}
			compact, err := EncodeCompactUint64(values)
			if err != nil || !bytes.Equal(compact, append([]byte("HCS1\x01"), packed...)) {
				t.Fatalf("%s: compact format mismatch: %v", name, err)
			}
			cases = append(cases,
				rpd205Case{name, packed, values, DecodeBitPackedUint64},
				rpd205Case{"compact" + name, compact, values, DecodeCompactUint64})
		}
	}
	return cases
}

func TestFTS204Decode(t *testing.T) {
	for _, tc := range fts204Cases(t) {
		t.Run(tc.name, func(t *testing.T) {
			before := bytes.Clone(tc.input)
			first, err := tc.decode(tc.input)
			if err != nil || !slices.Equal(first, tc.values) {
				t.Fatalf("first decode mismatch: %v", err)
			}
			second, err := tc.decode(tc.input)
			first[len(first)-1]++
			if err != nil || !slices.Equal(second, tc.values) || !bytes.Equal(tc.input, before) {
				t.Fatalf("shared output, modified wire or decode mismatch: %v", err)
			}
		})
	}
}

func TestFTS204ZeroWire(t *testing.T) {
	for _, n := range []int{1024, 4096} {
		values := make([]uint64, n)
		checkRPD204(t, values, 0)
		wire := rpd204Reference(values, 0)
		checkRPD205(t, wire[:len(wire)-1], nil, false)
		checkRPD205(t, append(bytes.Clone(wire), 0), nil, false)
		// A longer count prefix remains valid even with no payload.
		checkRPD205(t, []byte{wire[0], wire[1] | 0x80, 0, 0}, values, true)
	}
}

func BenchmarkFTS204Decode(b *testing.B) {
	for _, tc := range fts204Cases(b) {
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
