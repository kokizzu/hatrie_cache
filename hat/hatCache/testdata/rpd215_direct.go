package hatCache

import (
	"encoding/base64"
	"encoding/binary"
)

// This replacement is compiled only in the disposable comparison build.
func (sketch countMinSketchData) Snapshot() countMinSketchSnapshot {
	out := make([]byte, base64.StdEncoding.EncodedLen(4*len(sketch.counters)))
	// Three counters produce 16 Base64 characters without padding.
	// The final group may contain only one or two counters.
	var raw [12]byte
	for i := 0; i < len(sketch.counters); i += 3 {
		n := min(3, len(sketch.counters)-i)
		for j := range n {
			binary.LittleEndian.PutUint32(raw[4*j:], sketch.counters[i+j])
		}
		base64.StdEncoding.Encode(out[i/3*16:], raw[:4*n])
	}
	return countMinSketchSnapshot{
		Width:      sketch.width,
		Depth:      sketch.depth,
		TotalCount: sketch.total,
		Counters:   string(out),
	}
}
