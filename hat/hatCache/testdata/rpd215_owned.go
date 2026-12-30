package hatCache

import (
	"encoding/base64"
	"unsafe"
)

// Only the isolated writer calls this helper. The string keeps the fresh
// encoded buffer alive, and no mutable view escapes or returns to a pool.
func encodeCountMinOwned(data []byte) string {
	if len(data) == 0 {
		return ""
	}
	buf := make([]byte, base64.StdEncoding.EncodedLen(len(data)))
	base64.StdEncoding.Encode(buf, data)
	return unsafe.String(unsafe.SliceData(buf), len(buf))
}
