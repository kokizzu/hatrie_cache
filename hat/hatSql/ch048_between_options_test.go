package hatSql

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

func TestCH048DynamicBetweenOptionsParity(t *testing.T) {
	batch, rows := newCH048DynamicBetweenFixture(256)
	row := ch048DynamicBetweenRowResolver{rows: rows}
	hybrid := ch048DynamicBetweenHybridResolver{row, batch}
	for _, tc := range []struct {
		name    string
		query   string
		options SQLQueryOptions
	}{
		{"mixed", "FROM CACHE('events') AS src WHERE src.value BETWEEN src.lower AND 100 SELECT src.id", SQLQueryOptions{}},
		{"prewhere", "FROM CACHE('events') AS src PREWHERE src.id > 32 WHERE src.value BETWEEN src.lower AND src.upper SELECT src.id", SQLQueryOptions{}},
		{"steps", ch048DynamicBetweenQuery, SQLQueryOptions{MaxExecutionSteps: 8}},
		{"bytes", ch048DynamicBetweenQuery, SQLQueryOptions{MaxResultBytes: 1}},
		{"intermediate", ch048DynamicBetweenQuery, SQLQueryOptions{MaxIntermediateRows: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := ExecuteSQLQueryContext(context.Background(), tc.query, row, tc.options)
			if tc.options.MaxResultBytes > 0 && (wantErr == nil || len(want.Rows) != 0) {
				t.Fatalf("one-byte budget returned %d rows and error %v", len(want.Rows), wantErr)
			}
			got, gotErr := ExecuteSQLQueryContext(context.Background(), tc.query, hybrid, tc.options)
			if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) || !reflect.DeepEqual(got.Columns, want.Columns) || !reflect.DeepEqual(got.Rows, want.Rows) {
				t.Fatalf("hybrid rows=%d err=%v, row-only rows=%d err=%v", len(got.Rows), gotErr, len(want.Rows), wantErr)
			}
		})
	}
}
