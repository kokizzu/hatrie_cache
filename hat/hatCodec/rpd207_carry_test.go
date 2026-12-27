package hatCodec

import "testing"

func TestRPD207CarryEdges(t *testing.T) {
	for _, count := range []int{127, 128, 129, 16383, 16384, 16385} {
		for _, width := range []int{0, 7, 17, 63, 64} {
			checkRPD204(t, rpd207Values(width, count), width)
		}
	}
	for width := 9; width < 64; width++ {
		mask := uint64(1)<<width - 1
		for count := 1; count <= 65; count++ {
			values := make([]uint64, count)
			for i := range values {
				if i%3 != 0 {
					values[i] = mask
				}
			}
			// Exercise both low and high carry bits on the final boundary.
			values[count-1] = uint64(1)<<(width-1) | 1
			checkRPD204(t, values, width)
		}
	}
}

func rpd207CarryCases() []rpd204Case {
	return []rpd204Case{
		{"nine", 9, rpd207Values(9, 1027)},
		{"seventeen", 17, rpd207Values(17, 1027)},
		{"thirtyThree", 33, rpd207Values(33, 1027)},
		{"sixtyThree", 63, rpd207Values(63, 1027)},
		{"sparse41", 41, benchmarkDefaultValueSuppressionValues()},
		{"short", 11, rpd207Values(11, 3)},
		{"byte", 8, rpd207Values(8, 1027)},
		{"full", 64, rpd207Values(64, 1027)},
		{"zero", 0, rpd207Values(0, 1027)},
		{"seven", 7, rpd207Values(7, 1027)},
		{"word", 16, rpd207Values(16, 1027)},
		{"dword", 32, rpd207Values(32, 1027)},
	}
}

func TestRPD207Carry(t *testing.T) {
	for _, tc := range rpd207CarryCases() {
		t.Run(tc.name, func(t *testing.T) {
			checkRPD204(t, tc.values, tc.width)
			allocs := testing.AllocsPerRun(5, func() {
				defaultValueSuppressionBenchmarkBytesSink, _ = EncodeBitPackedUint64(tc.values)
			})
			t.Logf("RPD207 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkRPD207Carry(b *testing.B) {
	for _, tc := range rpd207CarryCases() {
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
