package hatSql

// Evaluate the field vector first so comparison callbacks see the original
// batch semantics. The literal snapshot replaces the repeated right vector.
func tr31FieldEquality(expr *sqlExpr, rows []sqlExecRow) []interface{} {
	field := expr.left
	out := make([]interface{}, len(rows))
	for i, row := range rows {
		out[i] = sqlField(row, field.qualifier, field.name)
	}
	right := expr.right.value
	for i, left := range out {
		if err := sqlExpressionError(left); err != nil {
			out[i] = sqlEvaluationFailure(err)
		} else if err := sqlExpressionError(right); err != nil {
			out[i] = sqlEvaluationFailure(err)
		} else {
			out[i] = sqlBinaryValueWithCollation("=", left, right, expr.collation)
		}
	}
	return out
}
