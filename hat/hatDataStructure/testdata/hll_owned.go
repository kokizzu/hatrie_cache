package hatDataStructure

import (
	"encoding/base64"
	"unsafe"
)

func (hll HyperLogLog) Snapshot() HyperLogLogSnapshot {
	snapshot := HyperLogLogSnapshot{Precision: hll.precision, Observations: hll.observations}
	if len(hll.registers) != 0 {
		buf := make([]byte, base64.StdEncoding.EncodedLen(len(hll.registers)))
		base64.StdEncoding.Encode(buf, hll.registers)
		// This fresh encoded buffer has no other owner and is never reused.
		snapshot.Registers = unsafe.String(unsafe.SliceData(buf), len(buf))
	}
	return snapshot
}
