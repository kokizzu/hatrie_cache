package hatSql

// One cache per literal. The high bit distinguishes a valid all-zero
// triple from a slot that has never been visited.
type fts082Probes [4]uint32

func fts082Pack(probe columnarStringBloomProbe) uint32 {
	return 1<<31 | uint32(probe[0]) | uint32(probe[1])<<10 | uint32(probe[2])<<20
}

func fts082Unpack(word uint32) columnarStringBloomProbe {
	return columnarStringBloomProbe{uint16(word & 1023), uint16(word >> 10 & 1023), uint16(word >> 20 & 1023)}
}

func (p *fts082Probes) mayContain(segment *ColumnarStringNGramBloomSegment, literal string) bool {
	for i := 0; i+3 <= len(literal); i++ {
		var probe columnarStringBloomProbe
		if i < len(p) && p[i] != 0 {
			probe = fts082Unpack(p[i])
		} else {
			probe = newColumnarStringBloomProbe(literal[i : i+3])
			if i < len(p) {
				p[i] = fts082Pack(probe)
			}
		}
		for _, bit := range probe {
			if segment.Bits[bit>>6]&(uint64(1)<<(bit&63)) == 0 {
				return false
			}
		}
	}
	return true
}
