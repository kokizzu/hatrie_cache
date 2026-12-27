package hatCodec

import (
	"encoding/binary"
	"testing"
)

func TestFTS207Count(t *testing.T) {
	for _, n := range []int{9, 127, 128, 4096} {
		for _, zeros := range []int{7, 8, 9} {
			for _, start := range []int{0, (n - zeros) / 2, n - zeros} {
				values := make([]uint64, n)
				want := len(binary.AppendUvarint(nil, uint64(n))) + (n+7)/8
				for i := range values {
					if i < start || i >= start+zeros {
						values[i] = uint64(1) << (i % 64)
						want += len(binary.AppendUvarint(nil, values[i]))
					}
				}
				size, ok := compactUint64DefaultPayloadSize(values)
				if zeros < 8 {
					want = 0
				}
				if ok != (zeros >= 8) || size != want {
					t.Fatalf("n=%d zeros=%d start=%d size=%d ok=%t want=%d", n, zeros, start, size, ok, want)
				}
				checkRPD203(t, values)
			}
		}
	}
}
