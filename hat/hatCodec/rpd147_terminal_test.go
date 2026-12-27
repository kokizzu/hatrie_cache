package hatCodec

import (
	"bytes"
	"testing"
)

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
