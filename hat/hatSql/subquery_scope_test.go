package hatSql

import (
	"context"
	"fmt"
	"testing"
)

// Run the expression worker directly so scheduling and parsing do not
// obscure the cost of copying the surrounding CTE scope.
func TestSQLCorrelatedScope(t *testing.T) {
	for _, size := range []int{0, 1, 64} {
		scope := make(map[string][]SQLRow, size)
		for i := range size {
			scope[fmt.Sprintf("seed%d", i)] = []SQLRow{{"n": int64(i)}}
		}
		for _, shadow := range []bool{false, true} {
			q, err := parseSQLQuery("FROM VALUES (40) AS v(n) SELECT v.n + 2 AS answer")
			if err != nil {
				t.Fatal(err)
			}
			if shadow {
				q.ctes = []sqlCTE{{name: "seed0", columns: []string{"n"}, values: [][]interface{}{{int64(-1)}}}}
			}
			for _, workers := range []int{0, 4} {
				control, cancel, err := newSQLExecutionControl(context.Background(), SQLQueryOptions{Workers: workers})
				if err != nil {
					t.Fatal(err)
				}
				row := sqlExecRow{environment: &sqlEvalEnvironment{ctes: scope, control: control}}
				run := func() {
					if got := evalSQLScalarSubquery(sqlExpr{query: q}, row); got != int64(42) {
						t.Fatalf("unexpected result %v", got)
					}
				}
				count := testing.AllocsPerRun(20, run)
				cancel()
				if len(scope) != size || (size > 0 && scope["seed0"][0]["n"] != int64(0)) {
					t.Fatal("inner declaration escaped to outer scope")
				}
				t.Logf("scope size=%d shadow=%t workers=%d allocs=%.0f", size, shadow, workers, count)
			}
		}
	}
}
