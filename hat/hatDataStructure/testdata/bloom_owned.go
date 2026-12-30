package hatDataStructure

import (
	"encoding/base64"
	"encoding/binary"
	"unsafe"
)

// Snapshot is installed only in the isolated comparison build.
func (filter BloomFilter) Snapshot() BloomFilterSnapshot {
	var data []byte
	if len(filter.words) > 0 {
		data = make([]byte, len(filter.words)*8)
		for index, word := range filter.words {
			binary.LittleEndian.PutUint64(data[index*8:index*8+8], word)
		}
	}
	snapshot := BloomFilterSnapshot{BitCount: uint64(filter.bitCount), HashCount: filter.hashCount, Insertions: filter.insertions}
	if len(data) > 0 {
		buf := make([]byte, base64.StdEncoding.EncodedLen(len(data)))
		base64.StdEncoding.Encode(buf, data)
		// The fresh output has no other owner and is never reused.
		snapshot.Bits = unsafe.String(unsafe.SliceData(buf), len(buf))
	}
	return snapshot
}
