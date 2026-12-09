package hatSql

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func sql6PackedCountBatch(values []interface{}) ColumnarBatch {
	batch := ColumnarBatch{
		Columns: map[string][]interface{}{"value": values},
		Rows:    len(values),
	}
	batch.PackNullableColumns()
	return batch
}

func TestSQLColumnarPackedCountPreservesNullSemantics(t *testing.T) {
	boundary := make([]interface{}, 65)
	for _, index := range []int{0, 7, 8, 63, 64} {
		boundary[index] = int64(index + 1)
	}

	cases := []struct {
		name   string
		values []interface{}
		want   int64
	}{
		{
			name:   "mixed partial byte",
			values: []interface{}{int64(1), nil, int64(3), nil, "text", nil, int64(7), nil, int64(9)},
			want:   5,
		},
		{name: "all null", values: []interface{}{nil, nil, nil, nil, nil, nil, nil, nil, nil}, want: 0},
		{name: "bitmap boundaries", values: boundary, want: 5},
		{name: "empty", values: []interface{}{}, want: 0},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			resolver := sqlColumnarCountMetadataResolver{batch: sql6PackedCountBatch(test.values)}
			packedBefore, hadPacked := resolver.batch.PackedColumns["value"]
			if len(test.values) > 0 && !hadPacked {
				t.Fatal("nullable fixture was not packed")
			}
			if hadPacked && packedBefore.RowCount() != len(test.values) {
				t.Fatalf("packed RowCount() = %d, want %d", packedBefore.RowCount(), len(test.values))
			}

			result, err := ExecuteSQLQueryParameters(context.Background(), "SELECT COUNT(value) AS total FROM CACHE('items')", resolver, nil, SQLQueryOptions{})
			if err != nil {
				t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
			}
			if want := []SQLRow{{"total": test.want}}; !reflect.DeepEqual(result.Rows, want) {
				t.Fatalf("COUNT(value) rows = %#v, want %#v", result.Rows, want)
			}
			if hadPacked {
				packedAfter := resolver.batch.PackedColumns["value"]
				if !reflect.DeepEqual(packedAfter, packedBefore) {
					t.Fatalf("query mutated packed input: after %#v, before %#v", packedAfter, packedBefore)
				}
			}
		})
	}
}

func TestSQLColumnarPackedCountPreservesDenseNilSemantics(t *testing.T) {
	resolver := sqlColumnarCountMetadataResolver{batch: ColumnarBatch{
		PackedColumns: map[string]ColumnarPackedColumn{
			"value": {
				Values:   []interface{}{int64(1), nil, int64(3)},
				Validity: []byte{0b00000111},
				Ranks:    []uint32{0, 3},
				Rows:     3,
			},
		},
		Rows: 3,
	}}
	if got := resolver.batch.FieldRows("value"); got != 3 {
		t.Fatalf("FieldRows(value) = %d, want 3", got)
	}
	result, err := ExecuteSQLQueryParameters(context.Background(), "SELECT COUNT(value) AS total FROM CACHE('items')", resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("ExecuteSQLQueryParameters() error = %v", err)
	}
	if want := []SQLRow{{"total": int64(2)}}; !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("COUNT(value) rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLColumnarPackedCountPreservesOtherQueryShapes(t *testing.T) {
	query := "FROM CACHE('items') AS item SELECT COUNT(item.value) AS present, COUNT(*) AS rows, COUNT(item.value) AS duplicate"
	resolver := sqlColumnarCountMetadataResolver{batch: sql6PackedCountBatch([]interface{}{int64(1), nil, int64(2), nil, int64(3)})}
	result, err := ExecuteSQLQueryParameters(context.Background(), query, resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("multiple COUNT query error = %v", err)
	}
	if want := []SQLRow{{"present": int64(3), "rows": int64(5), "duplicate": int64(3)}}; !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("multiple COUNT rows = %#v, want %#v", result.Rows, want)
	}

	filtered, err := ExecuteSQLQueryParameters(context.Background(), "FROM CACHE('items') AS item WHERE item.value >= 2 SELECT COUNT(item.value) AS total", resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("filtered COUNT query error = %v", err)
	}
	if want := []SQLRow{{"total": int64(2)}}; !reflect.DeepEqual(filtered.Rows, want) {
		t.Fatalf("filtered COUNT rows = %#v, want %#v", filtered.Rows, want)
	}

	mixed, err := ExecuteSQLQueryParameters(context.Background(), "FROM CACHE('items') AS item SELECT COUNT(item.value) AS total, SUM(item.value) AS sum", resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("mixed aggregate query error = %v", err)
	}
	if want := []SQLRow{{"total": int64(3), "sum": float64(6)}}; !reflect.DeepEqual(mixed.Rows, want) {
		t.Fatalf("mixed aggregate rows = %#v, want %#v", mixed.Rows, want)
	}
}

func TestSQLColumnarPackedCountPreservesLimitsAndCancellation(t *testing.T) {
	query := "SELECT COUNT(value) AS total FROM CACHE('items')"
	resolver := sqlColumnarCountMetadataResolver{batch: sql6PackedCountBatch([]interface{}{int64(1), nil, int64(2), nil, int64(3)})}

	limited, err := ExecuteSQLQueryParameters(context.Background(), query+" LIMIT 0", resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("LIMIT 0 query error = %v", err)
	}
	if len(limited.Rows) != 0 {
		t.Fatalf("LIMIT 0 rows = %#v, want no rows", limited.Rows)
	}
	offset, err := ExecuteSQLQueryParameters(context.Background(), query+" OFFSET 1", resolver, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("OFFSET 1 query error = %v", err)
	}
	if len(offset.Rows) != 0 {
		t.Fatalf("OFFSET 1 rows = %#v, want no rows", offset.Rows)
	}
	if _, err := ExecuteSQLQueryParameters(context.Background(), query, resolver, nil, SQLQueryOptions{MaxRows: 4}); err == nil {
		t.Fatal("COUNT(value) exceeded MaxRows without an error")
	}
	if _, err := ExecuteSQLQueryParameters(context.Background(), query, resolver, nil, SQLQueryOptions{MaxResultBytes: 1}); err == nil {
		t.Fatal("COUNT(value) exceeded MaxResultBytes without an error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ExecuteSQLQueryParameters(ctx, query, resolver, nil, SQLQueryOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled COUNT(value) error = %v, want context.Canceled", err)
	}
}
