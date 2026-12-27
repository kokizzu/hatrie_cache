package hatCodec

import "testing"

func TestRPD197Plan(t *testing.T) {
	// A single high value changes the winning format as the zero count
	// crosses the suppression threshold. Include both count-varint edges.
	for _, n := range []int{0, 1, 7, 8, 9, 10, 127, 128, 16383, 16384} {
		values := make([]uint64, n)
		for _, high := range []uint64{0, 1, 127, 128, 1 << 40, 1 << 55, ^uint64(0)} {
			if n > 0 {
				values[n-1] = high
			}
			checkRPD203(t, values)
			got, err := EncodeCompactUint64(values)
			if err != nil || cap(got) != len(got) {
				t.Fatalf("n=%d high=%d len/cap=%d/%d err=%v", n, high, len(got), cap(got), err)
			}
		}
	}
	for _, tc := range rpd203Cases() {
		selects := testing.AllocsPerRun(5, func() {
			rpd203Choice = SelectCompactUint64Encoding(tc.values)
		})
		encodes := testing.AllocsPerRun(5, func() {
			defaultValueSuppressionBenchmarkBytesSink, _ = EncodeCompactUint64(tc.values)
		})
		if selects != 0 || encodes != 1 {
			t.Fatalf("%s selector/encoder allocations %v/%v", tc.name, selects, encodes)
		}
	}
}
