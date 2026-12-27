package hatSql

import "math/bits"

// At most one side spans multiple containers. All views stay inside
// VisitContainers, including when an array is probed against dense words.
func fts110Common(left, right SQLBitmap) int64 {
	var count int64
	left.bitmap.VisitContainers(func(k uint16, _ uint32, a []uint16, x []uint64) bool {
		right.bitmap.VisitContainers(func(j uint16, _ uint32, b []uint16, y []uint64) bool {
			if j != k {
				return j < k
			}
			count = fts110EqualKey(a, b, x, y)
			return false
		})
		return count == 0
	})
	return count
}

func fts110EqualKey(a, b []uint16, x, y []uint64) int64 {
	var common int64
	switch {
	case x != nil && y != nil:
		for i, word := range x {
			common += int64(bits.OnesCount64(word & y[i]))
		}
	case x == nil && y == nil:
		for len(a) != 0 && len(b) != 0 {
			switch {
			case a[0] < b[0]:
				a = a[1:]
			case a[0] > b[0]:
				b = b[1:]
			default:
				common++
				a, b = a[1:], b[1:]
			}
		}
	default:
		if x != nil {
			a, y = b, x
		}
		for _, v := range a {
			common += int64((y[v>>6] >> (v & 63)) & 1)
		}
	}
	return common
}
