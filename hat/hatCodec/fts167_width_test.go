package hatCodec

import (
	"encoding/binary"
	"testing"
)

// Compare the work of unconditional varint sizing with the existing
// eligibility check. Count payload values only, excluding the count prefix.
func TestFTS167Width(t *testing.T) {
	for _, tc := range rpd203Cases() {
		zeros, writes := 0, 0
		var scratch [binary.MaxVarintLen64]byte
		for _, v := range tc.values {
			if v == 0 {
				zeros++
				continue
			}
			writes += binary.PutUvarint(scratch[:], v)
		}
		_, eligible := compactUint64DefaultPayloadSize(tc.values)
		if eligible != (zeros >= 8) {
			t.Fatalf("%s eligibility mismatch with %d zeros", tc.name, zeros)
		}
		t.Logf("%s eligible=%t nonzeros=%d varintBytes=%d", tc.name, eligible, len(tc.values)-zeros, writes)
		checkRPD203(t, tc.values)
	}
	// Interleave zeros with successively wider maxima on both sides of
	// the threshold. The eighth zero must not stop the width scan.
	for _, zeros := range []int{7, 8, 9} {
		for width := 1; width <= 64; width++ {
			values := make([]uint64, 2*zeros)
			for i := range zeros {
				values[2*i+1] = uint64(1) << (i % width)
			}
			values[len(values)-1] = uint64(1) << (width - 1)
			checkRPD203(t, values)
		}
	}
}
