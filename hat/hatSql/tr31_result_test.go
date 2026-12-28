package hatSql

import (
	"errors"
	"reflect"
	"testing"
)

func TestTR31EqualityResult(t *testing.T) {
	leftErr := sqlEvaluationFailure(errors.New("left"))
	rightErr := sqlEvaluationFailure(errors.New("right"))
	values := []any{nil, "Open", "open", int64(7), leftErr}
	rows := make([]sqlExecRow, len(values))
	for i, v := range values {
		rows[i] = newSQLSingleSourceExecRowAt("o", SQLRow{"v": v}, i)
	}
	for _, size := range []int{0, 1, len(rows)} {
		for _, collation := range []SQLCollation{SQLCollationBinary, SQLCollationUnicodeCI} {
			for _, value := range []any{nil, "open", int64(7), rightErr} {
				field := sqlExpr{kind: "field", name: "v", qualifier: "o"}
				literal := sqlExpr{kind: "literal", value: value}
				expr := sqlExpr{kind: "binary", op: "=", left: &field, right: &literal, collation: collation}
				want := make([]any, size)
				for i, item := range values[:size] {
					switch {
					case sqlExpressionError(item) != nil:
						want[i] = leftErr
					case sqlExpressionError(value) != nil:
						want[i] = rightErr
					default:
						want[i] = sqlBinaryValueWithCollation("=", item, value, collation)
					}
				}
				first, err := evalSQLExprBatch(expr, rows[:size], nil)
				if err != nil || cap(first) != size || !reflect.DeepEqual(first, want) {
					t.Fatalf("size=%d collation=%s got=%v want=%v err=%v", size, collation, first, want, err)
				}
				second, err := evalSQLExprBatch(expr, rows[:size], nil)
				for i := range first {
					first[i] = "changed"
					if !reflect.DeepEqual(rows[i].singleRow["v"], values[i]) {
						t.Fatal("result aliases input")
					}
				}
				if err != nil || !reflect.DeepEqual(second, want) {
					t.Fatal("result ownership changed")
				}
			}
		}
	}
}
