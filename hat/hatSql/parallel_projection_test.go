package hatSql

import (
	"context"
	"reflect"
	"testing"
)

func TestSQLParallelProjection(t *testing.T) {
	const source = "FROM VALUES (5), (2), (1), (2), (7), (4), (4), (4), (6) AS v(n) "
	const grouped = "SELECT n, COUNT(*) AS total GROUP BY n "
	for _, tc := range []struct {
		name, suffix string
		count        int
	}{
		{"all", "SELECT n", 9},
		{"none", grouped + "HAVING COUNT(*) > 3", 0},
		{"gaps", grouped + "HAVING COUNT(*) >= 2", 2},
		{"ordered", grouped + "HAVING COUNT(*) >= 2 ORDER BY total DESC LIMIT 1 OFFSET 1", 1},
		{"distinct", "SELECT DISTINCT n ORDER BY n", 6},
		{"window", "SELECT n, ROW_NUMBER() OVER () AS seq", 9},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query, err := CompileSQLQuery(source + tc.suffix)
			if err != nil {
				t.Fatal(err)
			}
			run := func(workers int) SQLQueryResult {
				got, err := query.Execute(context.Background(), nil, nil, SQLQueryOptions{Workers: workers})
				if err != nil || len(got.Rows) != tc.count {
					t.Fatalf("workers=%d rows=%v err=%v", workers, got.Rows, err)
				}
				return got
			}
			want := run(0)
			for _, workers := range []int{1, 2, 4, 16} {
				got := run(workers)
				if !reflect.DeepEqual(got.Rows, want.Rows) || !reflect.DeepEqual(got.Columns, want.Columns) {
					t.Fatalf("workers=%d got=%v want=%v", workers, got, want)
				}
				if len(got.Rows) > 0 {
					got.Rows[0]["n"] = int64(-1)
					got.Rows[0] = nil
				}
			}
		})
	}
}
