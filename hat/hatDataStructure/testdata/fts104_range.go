package hatDataStructure

// This probe runs only in the archived candidate build. Validate the
// entire range before changing the receiver, including interior values.
func (bitmap *RoaringBitmap) fts104Build(first uint32, rest []uint32) bool {
	if bitmap.containers != nil || len(rest) >= 1<<16 || int(uint16(first))+len(rest) >= 1<<16 {
		return false
	}
	for i, row := range rest {
		if row != first+uint32(i)+1 {
			return false
		}
	}
	key, low := roaringBitmapSplit(first)
	last := low + uint16(len(rest))
	words := new([roaringBitmapBitmapWords]uint64)
	start, end := int(low)/64, int(last)/64
	for word := start; word <= end; word++ {
		words[word] = ^uint64(0)
	}
	words[start] &= ^uint64(0) << (low % 64)
	words[end] &= ^uint64(0) >> (63 - last%64)
	bitmap.count = uint64(len(rest) + 1)
	bitmap.containers = []roaringBitmapContainer{{key: key, bits: words, cardinality: uint32(bitmap.count)}}
	return true
}
