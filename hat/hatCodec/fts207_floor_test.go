package hatCodec

import "testing"

func floorCases() []rpd204Case {
	var cases []rpd204Case
	for _, tc := range []struct {
		name         string
		width, count int
	}{
		{"two", 2, 2048}, {"four", 4, 2048}, {"seven", 7, 3073},
		{"winner", 7, 3072}, {"extra", 8, 3584},
	} {
		values := make([]uint64, 4096)
		for i := range tc.count {
			values[i*len(values)/tc.count] = 1
		}
		values[0] = 1 << (tc.width - 1)
		cases = append(cases, rpd204Case{tc.name, tc.width, values})
	}
	for _, tc := range rpd203Cases() {
		if tc.name == "full" || tc.name == "sparse41" {
			cases = append(cases, tc)
		}
	}
	return cases
}

func TestFTS207FloorCases(t *testing.T) {
	for _, tc := range floorCases() {
		t.Run("select"+tc.name, func(t *testing.T) {
			want := CompactUint64EncodingBitPacked
			switch tc.name {
			case "winner", "sparse41":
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

func BenchmarkFTS207Floor(b *testing.B) {
	for _, tc := range floorCases() {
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

// For widths 2 through 7 each nonzero costs exactly one varint byte.
// Cross the packed tie in both directions, including partial bitmap bytes.
func TestFTS207Floor(t *testing.T) {
	for _, n := range []int{127, 128, 129, 4096, 16383, 16384} {
		for width := 2; width <= 8; width++ {
			tie := 1 + (n*width+7)/8 - (n+7)/8
			for delta := -2; delta <= 1; delta++ {
				count := tie + delta
				values := make([]uint64, n)
				for i := range count {
					values[i*n/count] = 1
				}
				values[0] = 1 << (width - 1)
				want := CompactUint64EncodingBitPacked
				// Width 8 has one extra varint byte. The lower bound
				// alone cannot establish that suppression wins.
				if delta < -1 || (delta == -1 && width < 8) {
					want = CompactUint64EncodingDefaultSuppressed
				}
				if got := SelectCompactUint64Encoding(values); got != want {
					t.Fatalf("n=%d width=%d count=%d got %d want %d", n, width, count, got, want)
				}
				checkRPD203(t, values)
			}
		}
	}
}
