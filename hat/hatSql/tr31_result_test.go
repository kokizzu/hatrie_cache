package hatSql

import (
	"errors"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"testing"
)

type tr31ComparisonHook func()

func (hook tr31ComparisonHook) String() string {
	hook()
	return "open"
}

// Hold all workers inside the deepest String call so StackInuse includes
// live recursive comparisons. Compare only in fresh, isolated processes.
func TestTR31EqualityCallbackStack(t *testing.T) {
	depth := 4
	if raw := os.Getenv("HATRIE_TR31_DEPTH"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 32 {
			t.Fatal("invalid callback depth")
		}
		depth = n
	}
	const workers = 32
	ready := make(chan struct{}, workers)
	release := make(chan struct{})
	done := make(chan bool, workers)
	var before, held runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < workers; i++ {
		go func() {
			field := sqlExpr{kind: "field", name: "v", qualifier: "o"}
			literal := sqlExpr{kind: "literal", value: "open"}
			expr := sqlExpr{kind: "binary", op: "=", left: &field, right: &literal}
			var rows []sqlExecRow
			calls, valid := 0, true
			evaluate := func() {
				got, err := evalSQLExprBatch(expr, rows, nil)
				if err != nil || len(got) != 1 || got[0] != true {
					valid = false
				}
			}
			hook := tr31ComparisonHook(func() {
				calls++
				if calls < depth {
					evaluate()
				} else if calls == depth {
					ready <- struct{}{}
					<-release
				}
			})
			rows = []sqlExecRow{newSQLSingleSourceExecRow("o", SQLRow{"v": hook})}
			evaluate()
			if calls < depth {
				ready <- struct{}{}
			}
			done <- valid && calls == depth
		}()
	}
	for i := 0; i < workers; i++ {
		<-ready
	}
	runtime.ReadMemStats(&held)
	close(release)
	for i := 0; i < workers; i++ {
		if !<-done {
			t.Errorf("incorrect comparison or callback count at depth %d", depth)
		}
	}
	t.Logf("depth=%d workers=%d before=%d held=%d", depth, workers, before.StackInuse, held.StackInuse)
}

func TestTR31EqualityResultSnapshot(t *testing.T) {
	field := sqlExpr{kind: "field", name: "v", qualifier: "o"}
	literal := sqlExpr{kind: "literal", value: "open"}
	expr := sqlExpr{kind: "binary", op: "=", left: &field, right: &literal}
	later := SQLRow{"v": "open"}
	calls := 0
	hook := tr31ComparisonHook(func() {
		calls++
		later["v"] = "changed field"
		literal.value = "changed literal"
	})
	rows := []sqlExecRow{
		newSQLSingleSourceExecRow("o", SQLRow{"v": hook}),
		newSQLSingleSourceExecRow("o", later),
	}
	// Both operands for the second row must be captured before the first
	// comparison can mutate the resolver's row or the bound literal.
	got, err := evalSQLExprBatch(expr, rows, nil)
	if err != nil || calls != 1 || !reflect.DeepEqual(got, []any{true, true}) {
		t.Fatalf("result=%v calls=%d err=%v", got, calls, err)
	}
}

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
