package hatCodec

import (
	"bytes"
	"testing"
)

func TestRPD208WideEdges(t *testing.T) {
	for width := 9; width < 64; width++ {
		for count := 1; count <= 65; count++ {
			values := rpd207Values(width, count)
			values[count-1] = uint64(1)<<width - 1
			wire := rpd204Reference(values, width)
			checkRPD205(t, wire, values, true)
			checkRPD205(t, wire[:len(wire)-1], nil, false)
			checkRPD205(t, append(bytes.Clone(wire), 0), nil, false)
			if count*width%8 != 0 {
				wire[len(wire)-1] |= 0x80
				checkRPD205(t, wire, nil, false)
			}
			clear(values)
			wire = rpd204Reference(values, width)
			checkRPD205(t, append([]byte{wire[0] | 0x80, 0}, wire[1:]...), values, true)
		}
	}
}

func TestRPD208Wide(t *testing.T) {
	for _, tc := range rpd207CarryCases() {
		t.Run(tc.name, func(t *testing.T) {
			wire := rpd204Reference(tc.values, tc.width)
			checkRPD205(t, wire, tc.values, true)
			allocs := testing.AllocsPerRun(5, func() {
				defaultValueSuppressionBenchmarkValuesSink, _ = DecodeBitPackedUint64(wire)
			})
			t.Logf("RPD208 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkRPD208Wide(b *testing.B) {
	for _, tc := range rpd207CarryCases() {
		b.Run(tc.name, func(b *testing.B) {
			wire := rpd204Reference(tc.values, tc.width)
			b.ReportAllocs()
			for b.Loop() {
				got, err := DecodeBitPackedUint64(wire)
				if err != nil {
					b.Fatal(err)
				}
				defaultValueSuppressionBenchmarkValuesSink = got
			}
		})
	}
}
