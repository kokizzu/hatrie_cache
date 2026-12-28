package hatCodec

import "testing"

func rpd207Values(width, count int) []uint64 {
	values := make([]uint64, count)
	mask := uint64(1)<<width - 1
	for i := range values {
		values[i] = (uint64(i) * 0x9e3779b97f4a7c15) & mask
	}
	values[count-1] = mask
	return values
}

func TestRPD207Tails(t *testing.T) {
	for width := 1; width <= 7; width++ {
		for _, base := range []int{0, 8, 16, 120, 128, 1024} {
			for tail := range 8 {
				if base+tail > 0 {
					checkRPD204(t, rpd207Values(width, base+tail), width)
				}
			}
		}
		// Exercise each position independently of the repeating input pattern.
		for i := range 16 {
			values := make([]uint64, 16)
			values[i] = uint64(1)<<width - 1
			checkRPD204(t, values, width)
		}
		// Cross every occupied-lane mask with its complement in the
		// next group. A final scalar keeps the width fixed for both.
		for occupied := range 256 {
			var values [17]uint64
			mask := uint64(1)<<width - 1
			for lane := range 8 {
				if occupied&(1<<lane) != 0 {
					values[lane] = mask
				} else {
					values[8+lane] = mask
				}
			}
			values[16] = mask
			checkRPD204(t, values[:], width)
		}
	}
}

func rpd207Cases() []rpd204Case {
	var cases []rpd204Case
	for i, name := range []string{"one", "two", "three", "four", "five", "six", "seven"} {
		cases = append(cases, rpd204Case{name, i + 1, rpd207Values(i+1, 1027)})
	}
	return append(cases, rpd204Case{"sparse41", 41, benchmarkDefaultValueSuppressionValues()})
}

func TestRPD207Packing(t *testing.T) {
	for _, tc := range rpd207Cases() {
		t.Run(tc.name, func(t *testing.T) {
			checkRPD204(t, tc.values, tc.width)
			allocs := testing.AllocsPerRun(5, func() {
				defaultValueSuppressionBenchmarkBytesSink, _ = EncodeBitPackedUint64(tc.values)
			})
			t.Logf("RPD207 %s allocs=%.0f", tc.name, allocs)
		})
	}
}

func BenchmarkRPD207Packing(b *testing.B) {
	for _, tc := range rpd207Cases() {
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
