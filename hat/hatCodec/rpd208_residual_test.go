package hatCodec

import (
	"bytes"
	"testing"
)

func TestRPD208Tails(t *testing.T) {
	for width := 1; width <= 7; width++ {
		// Mirror the encoder's complementary groups. Vary the length
		// across short payloads, full words and every scalar tail.
		for occupied := range 256 {
			values := rpd207Values(width, 16+occupied%64)
			mask := uint64(1)<<width - 1
			for lane := range 8 {
				values[lane] = 0
				if occupied&(1<<lane) != 0 {
					values[lane] = mask
				}
				values[8+lane] = mask ^ values[lane]
			}
			wire := rpd204Reference(values, width)
			checkRPD205(t, wire, values, true)
			checkRPD205(t, wire[:len(wire)-1], nil, false)
		}
		for tail := range 8 {
			values := rpd207Values(width, 16+tail)
			wire := rpd204Reference(values, width)
			checkRPD205(t, wire, values, true)
			checkRPD205(t, wire[:len(wire)-1], nil, false)
			checkRPD205(t, append(bytes.Clone(wire), 0), nil, false)
			if tail*width%8 != 0 {
				wire[len(wire)-1] |= 0x80
				checkRPD205(t, wire, nil, false)
			}
			// Keep the accepted nonminimal count and width encodings.
			clear(values)
			wire = rpd204Reference(values, width)
			checkRPD205(t, append([]byte{wire[0] | 0x80, 0}, wire[1:]...), values, true)
		}
		for i := range 16 {
			values := make([]uint64, 16)
			values[i] = uint64(1)<<width - 1
			checkRPD205(t, rpd204Reference(values, width), values, true)
		}
	}
}

func TestRPD208Decode(t *testing.T) {
	for _, tc := range rpd207Cases() {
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

func BenchmarkRPD208Decode(b *testing.B) {
	for _, tc := range rpd207Cases() {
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
