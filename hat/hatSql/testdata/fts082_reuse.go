package hatSql

// A probe belongs to a byte offset in one fixed query literal. Populate
// sequentially so a miss never hashes the rest of an unvisited prefix.
type fts082Probes struct {
	prefix [8]columnarStringBloomProbe
	ready  int
}

func (p *fts082Probes) mayContain(segment *ColumnarStringNGramBloomSegment, literal string) bool {
	for i := 0; i+3 <= len(literal); i++ {
		var probe columnarStringBloomProbe
		if i < p.ready {
			probe = p.prefix[i]
		} else {
			probe = newColumnarStringBloomProbe(literal[i : i+3])
			if i < len(p.prefix) {
				p.prefix[i] = probe
				p.ready++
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
