package hatCodec

import (
	"encoding/binary"
	"testing"
)

func TestRPD147Sizes(t *testing.T) {
	for _, count := range []int{8, 9, 127, 128, 129, 16383, 16384} {
		values := make([]uint64, count)
		base := len(binary.AppendUvarint(nil, uint64(count))) + (count+7)/8
		for shift := 0; shift <= 63; shift += 7 {
			for _, v := range []uint64{1<<shift - 1, 1 << shift, 1<<shift + 1, ^uint64(0)} {
				values[count-1] = v
				want := base
				if v != 0 {
					want += len(binary.AppendUvarint(nil, v))
				}
				size, ok := compactUint64DefaultPayloadSize(values)
				if ok != (count > 8 || v == 0) || ok && size != want {
					t.Fatalf("count=%d value=%d size=%d ok=%t want=%d", count, v, size, ok, want)
				}
				if count <= 129 {
					checkRPD203(t, values)
				}
			}
		}
	}
}
