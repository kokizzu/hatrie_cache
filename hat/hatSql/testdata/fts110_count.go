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
	if left.bitmap.ContainerCount() == 1 && right.bitmap.ContainerCount() == 1 {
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
