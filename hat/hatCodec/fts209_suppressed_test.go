package hatCodec

import (
	"bytes"
	"encoding/binary"
	"slices"
	"testing"
)

// Construct the suppressed wire format even for densities where the
// selector normally chooses another representation.
func fts209Wire(values []uint64) []byte {
	wire := binary.AppendUvarint([]byte("HCS1\x02"), uint64(len(values)))
	start := len(wire)
	wire = append(wire, make([]byte, (len(values)+7)/8)...)
	for i, v := range values {
		if v != 0 {
			wire[start+i/8] |= 1 << (i % 8)
			wire = binary.AppendUvarint(wire, v)
		}
	}
	return wire
}

func checkFTS209(t *testing.T, wire []byte, want []uint64) {
	t.Helper()
	before := bytes.Clone(wire)
	got, err := DecodeCompactUint64(wire)
	if want == nil {
		if err != ErrCompactUint64Invalid || got != nil {
			t.Fatalf("invalid input returned %v, %v", got, err)
		}
	} else if err != nil || got == nil || !slices.Equal(got, want) {
		t.Fatalf("wrong suppressed rows for %d bytes: %v", len(wire), err)
	}
	if len(got) > 0 {
		got[0]++
	}
	if !bytes.Equal(wire, before) {
		t.Fatal("input changed")
	}
}

func TestFTS209Masks(t *testing.T) {
	checkFTS209(t, fts209Wire(nil), []uint64{})
	for mask := range 256 {
		values := make([]uint64, 17)
		for i := range 8 {
			if mask&(1<<i) != 0 {
				values[8+i] = uint64(1) << (9 * i)
			}
		}
		values[16] = ^uint64(0)
		wire := fts209Wire(values)
		checkFTS209(t, wire, values)
		checkFTS209(t, wire[:len(wire)-1], nil)
		checkFTS209(t, append(bytes.Clone(wire), 0), nil)
		wire[8] |= 2
		checkFTS209(t, wire, nil)
	}
	for _, bad := range [][]byte{{0}, {0x81, 0}, {0x80}, bytes.Repeat([]byte{0xff}, 11)} {
		checkFTS209(t, append([]byte("HCS1\x02\x01\x01"), bad...), nil)
	}
}

func fts209Cases() []rpd205Case {
	var cases []rpd205Case
	add := func(name string, values []uint64) {
		cases = append(cases, rpd205Case{name, fts209Wire(values), values, DecodeCompactUint64})
	}
	add("sparse", benchmarkDefaultValueSuppressionValues())
	for _, tc := range []struct {
		name      string
		n, stride int
	}{
		{"tail", 4097, 4097}, {"scattered", 1024, 17}, {"half", 4096, 2},
		{"dense", 4096, 1}, {"tiny", 7, 3}, {"empty", 1024, 0}, {"boundary", 65, 8},
	} {
		values := make([]uint64, tc.n)
		if tc.stride > 0 {
			for i := tc.n - 1; i >= 0; i -= tc.stride {
				values[i] = 1<<40 + uint64(i)
			}
		}
		add(tc.name, values)
	}
	return cases
}

func TestFTS209Decode(t *testing.T) {
	for _, tc := range fts209Cases() {
		t.Run(tc.name, func(t *testing.T) {
			checkFTS209(t, tc.input, tc.values)
			if tc.name == "sparse" {
				encoded, err := EncodeCompactUint64(tc.values)
				if err != nil || !bytes.Equal(encoded, tc.input) {
					t.Fatal("existing sparse workload changed")
				}
			}
			allocs := testing.AllocsPerRun(5, func() {
				defaultValueSuppressionBenchmarkValuesSink, _ = tc.decode(tc.input)
			})
			t.Logf("FTS209 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkFTS209Decode(b *testing.B) {
	for _, tc := range fts209Cases() {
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
