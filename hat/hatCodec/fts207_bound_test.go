package hatCodec

import "testing"

func TestFTS207BoundEdges(t *testing.T) {
	for _, n := range []int{1, 7, 8, 9, 15, 16, 17, 127, 128, 129, 16383, 16384} {
		values := make([]uint64, n)
		checkRPD203(t, values)
		for _, i := range []int{0, n / 2, n - 1} {
			for _, v := range []uint64{1, 2, 3, 128} {
				values[i] = v
				checkRPD203(t, values)
			}
			values[i] = 0
		}
	}
}

func boundCases() []rpd204Case {
	const n = 4096
	ones, tie, sparse := make([]uint64, n), make([]uint64, n), make([]uint64, n)
	for i := range ones {
		ones[i] = uint64(i & 1)
	}
	tie[n-1], sparse[n-1] = 1, 2
	cases := []rpd204Case{
		{"zero", 0, make([]uint64, n)},
		{"one", 1, ones},
		{"tie", 1, tie},
		{"sparse", 2, sparse},
	}
	for _, tc := range rpd203Cases() {
		if tc.name == "full" {
			cases = append(cases, tc)
		}
	}
	return cases
}

func TestFTS207Bound(t *testing.T) {
	for _, tc := range boundCases() {
		t.Run("select"+tc.name, func(t *testing.T) {
			want := CompactUint64EncodingBitPacked
			switch tc.name {
			case "sparse":
				want = CompactUint64EncodingDefaultSuppressed
			case "full":
				want = CompactUint64EncodingRaw
			}
			if SelectCompactUint64Encoding(tc.values) != want {
				t.Fatal("unexpected encoding")
			}
		})
		t.Run("encode"+tc.name, func(t *testing.T) { checkRPD203(t, tc.values) })
	}
}

func TestFTS207Allocations(t *testing.T) {
	for _, suite := range []struct {
		name  string
		cases []rpd204Case
	}{
		{"bound", boundCases()},
		{"floor", floorCases()},
	} {
		for _, tc := range suite.cases {
			t.Run(suite.name+"/"+tc.name, func(t *testing.T) {
				selects := testing.AllocsPerRun(5, func() {
					rpd203Choice = SelectCompactUint64Encoding(tc.values)
				})
				encodes := testing.AllocsPerRun(5, func() {
					wire, err := EncodeCompactUint64(tc.values)
					if err != nil || len(wire) == 0 || cap(wire) != len(wire) {
						t.Fatalf("len/cap=%d/%d err=%v", len(wire), cap(wire), err)
					}
					defaultValueSuppressionBenchmarkBytesSink = wire
				})
				if selects != 0 || encodes != 1 {
					t.Fatalf("selector/encoder allocations %v/%v", selects, encodes)
				}
			})
		}
	}
}

func BenchmarkFTS207Bound(b *testing.B) {
	for _, tc := range boundCases() {
		b.Run("select"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				rpd203Choice = SelectCompactUint64Encoding(tc.values)
			}
		})
		b.Run("encode"+tc.name, func(b *testing.B) {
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
