package hatCodec

import "testing"

func floorWideValues(n, delta int, shorter bool) []uint64 {
	values := make([]uint64, n)
	count := (8*n-(n+7)/8)/10 + delta
	for i := range count {
		values[i*n/count] = 1 << 63
	}
	if shorter {
		values[0]-- // Nine bytes instead of ten.
	}
	return values
}

func floorCases() []rpd204Case {
	var cases []rpd204Case
	for _, tc := range []struct {
		name         string
		width, count int
	}{
		{"two", 2, 2048}, {"four", 4, 2048}, {"seven", 7, 3073},
		{"winner", 7, 3072}, {"extra", 8, 3584},
		{"double", 14, 3072}, {"mixed", 15, 3072},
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
	return append(cases,
		rpd204Case{"below", 64, floorWideValues(1280, -1, false)},
		rpd204Case{"tie", 64, floorWideValues(1280, 0, false)},
		rpd204Case{"shorter", 64, floorWideValues(1280, 0, true)},
	)
}

func TestFTS207FloorCases(t *testing.T) {
	for _, tc := range floorCases() {
		t.Run("select"+tc.name, func(t *testing.T) {
			want := CompactUint64EncodingBitPacked
			switch tc.name {
			case "winner", "sparse41", "below", "shorter", "double", "mixed":
				want = CompactUint64EncodingDefaultSuppressed
			case "full", "tie":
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

// At each varint transition the largest value appears last. Check
// both uniform and mixed lengths on either side of the size bound.
func TestFTS207FloorVarints(t *testing.T) {
	for _, n := range []int{129, 1280} {
		for bits := 7; bits <= 63; bits += 7 {
			for _, width := range []int{bits, bits + 1} {
				best := min(8*n, 1+(n*width+7)/8)
				threshold := (best - (n+7)/8) / ((width + 6) / 7)
				for delta := -1; delta <= 1; delta++ {
					count := min(threshold+delta, n-8)
					high := uint64(1) << (width - 1)
					for _, value := range []uint64{1, high} {
						values := make([]uint64, n)
						for i := range count - 1 {
							values[i] = value
						}
						values[n-1] = high
						checkRPD203(t, values)
					}
				}
			}
		}
	}
}

// For multiples of 80 the bitmap plus ten bytes per nonzero can
// exactly tie raw. At that boundary a single shorter varint wins.
func TestFTS207FloorWide(t *testing.T) {
	for _, n := range []int{80, 160, 1280, 16400} {
		for delta := -1; delta <= 1; delta++ {
			for _, shorter := range []bool{false, true} {
				checkRPD203(t, floorWideValues(n, delta, shorter))
			}
		}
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
