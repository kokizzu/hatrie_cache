package hatSql

// Only called for a binary bitmap operation and a literal probe.
// Preserve operand evaluation order before checking membership.
func fts111Contains(child, probe sqlExpr, group []sqlExecRow, row sqlExecRow) (any, error) {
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
	value := evalSQLExpr(probe, group, row)
	if err := sqlExpressionError(value); err != nil || value == nil {
		return nil, err
	}
	member, err := sqlBitmapMember(value)
	if err != nil {
		return nil, err
	}
	l := left.Contains(member)
	if child.name == "BITMAP_OR" {
		// OR emits either enumeration. A visible hit settles the result
		// without scanning the other operand for a shifted payload.
		if l && left.Count() != 0 {
			return true, nil
		}
		return fts111Emits(right, member, right.Contains(member)) || fts111Emits(left, member, l), nil
	}
	r := right.Contains(member)
	if child.name == "BITMAP_XOR" {
		// Each side emits only when the opposite direct probe misses.
		return (!r && fts111Emits(left, member, l)) || (!l && fts111Emits(right, member, r)), nil
	}
	// AND probes the other side for each member of the shorter
	// enumeration. Two misses fail whichever side is shorter.
	if (!l && !r) || left.Count() == 0 || right.Count() == 0 {
		return false, nil
	}
	if l && r {
		return true, nil
	}
	if (!l && fts111Enumerates(left, member)) || (!r && fts111Enumerates(right, member)) {
		// Only the original operation knows the actual lengths and tie order.
		return sqlCombineBitmaps(child.name, left, right).Contains(member), nil
	}
	return false, nil
}

func fts111Emits(bitmap SQLBitmap, member uint32, hit bool) bool {
	// Values skips zero-count copies, even on a positive probe.
	return bitmap.Count() != 0 && (hit || fts111Enumerates(bitmap, member))
}

// A copy can share a shifted array after deletion. On a miss, check
// the probed member without assuming sorted keys or sparse values.
func fts111Enumerates(bitmap SQLBitmap, member uint32) bool {
	found := false
	bitmap.bitmap.VisitContainers(func(key uint16, _ uint32, values []uint16, words []uint64) bool {
		if key != uint16(member>>16) {
			return true
		}
		low := uint16(member)
		if words != nil {
			found = words[low>>6]&(uint64(1)<<(low&63)) != 0
		} else {
			for _, value := range values {
				if value == low {
					found = true
					break
				}
			}
		}
		return !found
	})
	return found
}
