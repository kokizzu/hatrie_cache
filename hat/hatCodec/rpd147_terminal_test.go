package hatCodec

import (
	"bytes"
	"testing"
)

func rpd147TerminalCases() []rpd205Case {
	cases := fts209Cases()
	for _, name := range []string{"short", "mixed", "long"} {
		values := make([]uint64, 4096)
		for i := range values {
			if i%4 == 0 {
				continue
			}
			switch name {
			case "short":
				values[i] = uint64(i%127 + 1)
			case "mixed":
				values[i] = uint64(1) << (7 * ((i - i/4 - 1) % 10))
			case "long":
				values[i] = 1<<63 | uint64(i)
			}
		}
		// Keep the same maximum width even for the short-value block.
		values[len(values)-1] = ^uint64(0)
		cases = append(cases, rpd205Case{name, fts209Wire(values), values, DecodeCompactUint64})
	}
	return cases
}

func TestRPD147Decode(t *testing.T) {
	for _, tc := range rpd147TerminalCases() {
		t.Run(tc.name, func(t *testing.T) {
			checkFTS209(t, tc.input, tc.values)
			wire, err := EncodeCompactUint64(tc.values)
			if err != nil {
				t.Fatal(err)
			}
			selected := tc.name != "dense" && tc.name != "tiny" && tc.name != "empty"
			if bytes.Equal(wire, tc.input) != selected ||
				(SelectCompactUint64Encoding(tc.values) == CompactUint64EncodingDefaultSuppressed) != selected {
				t.Fatal("unexpected suppressed encoding selection")
			}
			n := testing.AllocsPerRun(5, func() {
				defaultValueSuppressionBenchmarkValuesSink, _ = tc.decode(tc.input)
			})
			t.Logf("RPD147 %s selected=%t bytes=%d allocs=%.0f", tc.name, selected, len(tc.input), n)
		})
	}
}

func BenchmarkRPD147Decode(b *testing.B) {
	for _, tc := range rpd147TerminalCases() {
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

func TestRPD147Terminal(t *testing.T) {
	// Two rows, both present. Keep an accepted extended count and a
	// preceding value so the second varint starts at a nonzero offset.
	prefix := []byte("HCS1\x02\x82\x00\x03\x80\x01")
	for width := 1; width <= 10; width++ {
		for _, low := range []byte{0x80, 0xff} {
			head := append(bytes.Clone(prefix), bytes.Repeat([]byte{low}, width-1)...)
			checkFTS209(t, head, nil)
			for last := 0; last < 128; last++ {
				wire := append(bytes.Clone(head), byte(last))
				if last == 0 || (width == 10 && last > 1) {
					checkFTS209(t, wire, nil)
					continue
				}
				shift := 7 * (width - 1)
				want := uint64(last) << shift
				if low == 0xff {
					want |= uint64(1)<<shift - 1
				}
				checkFTS209(t, wire, []uint64{128, want})
			}
		}
	}
}
