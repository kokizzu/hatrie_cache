package hatSql

// Only called for a binary bitmap operation and a literal probe.
// Short circuit the membership tests, never the operand evaluation.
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
	switch child.name {
	case "BITMAP_AND":
		return left.Contains(member) && right.Contains(member), nil
	case "BITMAP_OR":
		return left.Contains(member) || right.Contains(member), nil
	default: // BITMAP_XOR
		return left.Contains(member) != right.Contains(member), nil
	}
}
