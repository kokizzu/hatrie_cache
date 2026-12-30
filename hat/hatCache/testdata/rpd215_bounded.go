package hatCache

import (
	"encoding/base64"
	"encoding/binary"
	"strings"
)

// Only compiled into the disposable RPD-215 comparison build.
func (sketch countMinSketchData) Snapshot() countMinSketchSnapshot {
	counters := sketch.counters
	var output strings.Builder
	output.Grow(base64.StdEncoding.EncodedLen(len(counters) * 4))
	// A full block ends on a three-byte boundary, so padding is only
	// emitted at the end of the whole stream.
	const block = 192
	var raw [block * 4]byte
	var encoded [block * 4 / 3 * 4]byte
	for len(counters) > 0 {
		n := min(block, len(counters))
		for i, counter := range counters[:n] {
			binary.LittleEndian.PutUint32(raw[i*4:], counter)
		}
		base64.StdEncoding.Encode(encoded[:], raw[:n*4])
		output.Write(encoded[:base64.StdEncoding.EncodedLen(n*4)])
		counters = counters[n:]
	}
	return countMinSketchSnapshot{
		Width:      sketch.width,
		Depth:      sketch.depth,
		TotalCount: sketch.total,
		Counters:   output.String(),
	}
}
