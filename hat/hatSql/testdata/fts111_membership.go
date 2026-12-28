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
	l, r := left.Contains(member), right.Contains(member)
	// Values skips a zero-count view even when a shared container
	// still answers a direct probe. Preserve the original enumeration.
	if (l && left.Count() == 0) || (r && right.Count() == 0) ||
		(!l && fts111Enumerates(left, member)) || (!r && fts111Enumerates(right, member)) {
		return sqlCombineBitmaps(child.name, left, right).Contains(member), nil
	}
	switch child.name {
	case "BITMAP_AND":
		return l && r, nil
	case "BITMAP_OR":
		return l || r, nil
	default: // BITMAP_XOR
		return l != r, nil
	}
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
