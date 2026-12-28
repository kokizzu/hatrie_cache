package hatSql

import "math/bits"

// Isolated BITMAP_COUNT candidate. Evaluate each argument exactly once,
// including the right argument when the left value is NULL.
func fts110Count(child sqlExpr, group []sqlExecRow, row sqlExecRow) (any, error) {
	left, ln, err := evalSQLBitmapArgument(child.args[0], group, row)
	if err != nil {
		return nil, sqlEvaluationFailure(err)
	}
	right, rn, err := evalSQLBitmapArgument(child.args[1], group, row)
	if err != nil {
		return nil, sqlEvaluationFailure(err)
	}
	if ln || rn {
		return nil, nil
	}
	// Unsupported shapes already use the original operation. Only scan
	// payloads when we might use the cardinality shortcut.
	eligible := left.bitmap.ContainerCount() == 1 && right.bitmap.ContainerCount() == 1
	if eligible && fts110Consistent(left) && fts110Consistent(right) {
		var common int64
		matched := false
		left.bitmap.VisitContainers(func(k uint16, _ uint32, _ []uint16, a []uint64) bool {
			if a != nil {
				right.bitmap.VisitContainers(func(j uint16, _ uint32, _ []uint16, b []uint64) bool {
					if j == k && b != nil {
						matched = true
						for i, word := range a {
							common += int64(bits.OnesCount64(word & b[i]))
						}
					}
					return false
				})
			}
			return false
		})
		if matched {
			sum := int64(left.Count() + right.Count())
			switch child.name {
			case "BITMAP_AND":
				return common, nil
			case "BITMAP_OR":
				return sum - common, nil
			case "BITMAP_XOR":
				return sum - 2*common, nil
			}
		}
	}
	return int64(sqlCombineBitmaps(child.name, left, right).Count()), nil
}

// A value copy may share container storage even after its outer slice
// grows independently. Check the payload itself before using Count.
func fts110Consistent(value SQLBitmap) bool {
	previous := -1
	valid := true
	var total uint64
	value.bitmap.VisitContainers(func(key uint16, _ uint32, values []uint16, words []uint64) bool {
		if int(key) <= previous {
			valid = false
			return false
		}
		previous = int(key)
		if words != nil {
			for _, word := range words {
				total += uint64(bits.OnesCount64(word))
			}
		} else {
			for i := 1; i < len(values); i++ {
				if values[i-1] >= values[i] {
					valid = false
					return false
				}
			}
			total += uint64(len(values))
		}
		return true
	})
	return valid && total == value.Count()
}
