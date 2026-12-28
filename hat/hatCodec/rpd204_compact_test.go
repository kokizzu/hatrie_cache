package hatCodec

import "testing"

func TestRPD204Compact(t *testing.T) {
	for _, tc := range rpd204PackingCases() {
		t.Run(tc.name, func(t *testing.T) {
			checkRPD203(t, tc.values)
			want := CompactUint64EncodingBitPacked
			switch tc.name {
			case "full":
				want = CompactUint64EncodingRaw
			case "sparse41":
				want = CompactUint64EncodingDefaultSuppressed
			}
			if SelectCompactUint64Encoding(tc.values) != want {
				t.Fatal("unexpected compact format")
			}
			allocs := testing.AllocsPerRun(5, func() {
				wire, err := EncodeCompactUint64(tc.values)
				if err != nil || len(wire) != cap(wire) {
					t.Fatalf("compact len/cap=%d/%d err=%v", len(wire), cap(wire), err)
				}
				defaultValueSuppressionBenchmarkBytesSink = wire
			})
			if allocs != 1 {
				t.Fatalf("compact allocations %v", allocs)
			}
		})
	}
}

func BenchmarkRPD204Compact(b *testing.B) {
	for _, tc := range rpd204PackingCases() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				wire, err := EncodeCompactUint64(tc.values)
				if err != nil {
					b.Fatal(err)
				}
				defaultValueSuppressionBenchmarkBytesSink = wire
			}
		})
	}
}
