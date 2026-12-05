package hatSql

import (
	"context"
	"math/bits"
	"reflect"
	"testing"
)

func TestSQLColumnarBooleanPredicateKernelMatchesPackedRows(t *testing.T) {
	values := []interface{}{true, false, nil, true, nil, false}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"active": values}, Rows: len(values)}
	batch.PackBooleanColumns()
	column := batch.BoolColumns["active"]

	cases := []struct {
		name     string
		operator string
		value    bool
		want     []int
	}{
		{name: "equal true", operator: "=", value: true, want: []int{0, 3}},
		{name: "equal false", operator: "=", value: false, want: []int{1, 5}},
		{name: "not equal true", operator: "!=", value: true, want: []int{1, 5}},
		{name: "not equal false", operator: "<>", value: false, want: []int{0, 3}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			kernel, ok := newSQLColumnarBooleanPredicateKernel(column, test.operator, test.value)
			if !ok {
				t.Fatalf("newSQLColumnarBooleanPredicateKernel() rejected %q", test.operator)
			}
			got := make([]int, 0, len(test.want))
			for row := 0; row < column.Rows; row++ {
				if kernel.matches(row) {
					got = append(got, row)
				}
			}
			if len(got) != len(test.want) {
				t.Fatalf("matched rows = %#v, want %#v", got, test.want)
			}
			for index := range got {
				if got[index] != test.want[index] {
					t.Fatalf("matched rows = %#v, want %#v", got, test.want)
				}
			}
		})
	}
}

func TestSQLColumnarBooleanPredicateKernelSupportsReversedOperands(t *testing.T) {
	values := []interface{}{true, false, nil, true}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"active": values}, Rows: len(values)}
	batch.PackBooleanColumns()

	for _, test := range []struct {
		name  string
		query string
		want  []SQLRow
	}{
		{name: "equal", query: "SELECT active FROM CACHE('items') WHERE true = active", want: []SQLRow{{"active": true}, {"active": true}}},
		{name: "not equal", query: "SELECT active FROM CACHE('items') WHERE false != active", want: []SQLRow{{"active": true}, {"active": true}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			result, err := ExecuteSQLQueryParameters(context.Background(), test.query, packedBoolQueryResolver{batch: batch}, nil, SQLQueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(result.Rows, test.want) {
				t.Fatalf("rows = %#v, want %#v", result.Rows, test.want)
			}
		})
	}
}

func TestSQLColumnarBooleanPredicateKernelFallsBackForLegacyColumns(t *testing.T) {
	values := []interface{}{true, false, nil, true}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"active": values}, Rows: len(values)}
	result, err := ExecuteSQLQueryParameters(context.Background(), "SELECT active FROM CACHE('items') WHERE active = true", packedBoolQueryResolver{batch: batch}, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := []SQLRow{{"active": true}, {"active": true}}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("legacy rows = %#v, want %#v", result.Rows, want)
	}
}

func TestSQLColumnarBooleanPredicateKernelRejectsInvalidInput(t *testing.T) {
	cases := []ColumnarBoolColumn{
		{Bits: nil, Rows: 8},
		{Bits: []byte{1}, Validity: []byte{}, Rows: 8},
		{Bits: []byte{0x81}, Rows: 7},
	}
	for index, column := range cases {
		if _, ok := newSQLColumnarBooleanPredicateKernel(column, "=", true); ok {
			t.Fatalf("case %d unexpectedly admitted malformed column", index)
		}
	}
	valid := ColumnarBoolColumn{Bits: []byte{1}, Rows: 1}
	if _, ok := newSQLColumnarBooleanPredicateKernel(valid, "LIKE", true); ok {
		t.Fatal("unsupported operator was admitted")
	}
	legacy := ColumnarBatch{Columns: map[string][]interface{}{"active": {true}}, Rows: 1}
	if _, ok := sqlColumnarBooleanKernelForQuery(sqlExpr{}, "", legacy); ok {
		t.Fatal("empty query expression was admitted")
	}
}

func TestSQLColumnarBooleanSparseMaskParity(t *testing.T) {
	type rowCase struct {
		name    string
		rows    int
		pattern string
	}
	rowCases := []rowCase{
		{name: "empty", pattern: "zero"},
		{name: "one", rows: 1, pattern: "one"},
		{name: "seven", rows: 7, pattern: "one"},
		{name: "eight", rows: 8, pattern: "one"},
		{name: "nine", rows: 9, pattern: "one"},
		{name: "sparse-4096", rows: 4096, pattern: "sparse"},
		{name: "half-4096", rows: 4096, pattern: "half"},
		{name: "all-4096", rows: 4096, pattern: "all"},
		{name: "tail-4097", rows: 4097, pattern: "one"},
	}
	operators := []struct {
		name     string
		operator string
		value    bool
	}{
		{name: "equal-true", operator: "=", value: true},
		{name: "equal-false", operator: "=", value: false},
		{name: "not-equal-true", operator: "!=", value: true},
		{name: "not-equal-false", operator: "!=", value: false},
		{name: "alternate-not-equal", operator: "<>", value: true},
	}
	makeValues := func(rows int, pattern string) []interface{} {
		values := make([]interface{}, rows)
		for row := range values {
			if rows >= 256 && row%257 == 255 {
				values[row] = nil
				continue
			}
			switch pattern {
			case "one":
				values[row] = row == rows-1
			case "sparse":
				values[row] = row%64 == 0
			case "half":
				values[row] = row&1 == 0
			case "all":
				values[row] = true
			default:
				values[row] = false
			}
		}
		return values
	}

	for _, rowCase := range rowCases {
		rowCase := rowCase
		values := makeValues(rowCase.rows, rowCase.pattern)
		batch := ColumnarBatch{Columns: map[string][]interface{}{"active": values}, Rows: rowCase.rows}
		batch.PackBooleanColumns()
		for _, operator := range operators {
			operator := operator
			t.Run(rowCase.name+"/"+operator.name, func(t *testing.T) {
				kernel, ok := newSQLColumnarBooleanPredicateKernel(batch.BoolColumns["active"], operator.operator, operator.value)
				if !ok {
					t.Fatal("newSQLColumnarBooleanPredicateKernel rejected valid packed column")
				}
				got := sparseBooleanMaskIndexes(kernel)
				want := make([]int, 0)
				for row, value := range values {
					actual, valid := value.(bool)
					if !valid {
						continue
					}
					matched := actual == operator.value
					if operator.operator != "=" {
						matched = !matched
					}
					if matched {
						want = append(want, row)
					}
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("mask indexes = %v, want %v", got, want)
				}
				gotMatches := make([]bool, rowCase.rows)
				for _, row := range got {
					gotMatches[row] = true
				}
				for row := 0; row < rowCase.rows; row++ {
					if kernel.matches(row) != gotMatches[row] {
						t.Fatalf("mask membership at row %d differs from per-row matcher", row)
					}
				}
			})
		}
	}

	const rows = 4096
	values := makeValues(rows, "sparse")
	ids := make([]interface{}, rows)
	for row := range ids {
		ids[row] = row
	}
	batch := ColumnarBatch{Columns: map[string][]interface{}{"id": ids, "active": values}, Rows: rows}
	batch.PackBooleanColumns()
	resolver := packedBoolQueryResolver{batch: batch}
	for _, predicate := range []string{"active = true", "active != false", "false != active"} {
		t.Run("limit-offset/"+predicate, func(t *testing.T) {
			query := "FROM CACHE('items') SELECT id, active WHERE " + predicate + " LIMIT 13 OFFSET 2"
			result, err := ExecuteSQLQueryParameters(context.Background(), query, resolver, nil, SQLQueryOptions{})
			if err != nil {
				t.Fatal(err)
			}
			want := make([]SQLRow, 0, 13)
			for row, value := range values {
				active, valid := value.(bool)
				if !valid || !active {
					continue
				}
				want = append(want, SQLRow{"id": row, "active": true})
			}
			if len(want) > 2 {
				want = want[2:]
			} else {
				want = nil
			}
			if len(want) > 13 {
				want = want[:13]
			}
			if !reflect.DeepEqual(result.Rows, want) {
				t.Fatalf("rows = %#v, want %#v", result.Rows, want)
			}
		})
	}
}

func sparseBooleanMaskIndexes(kernel sqlColumnarBooleanPredicateKernel) []int {
	indexes := make([]int, 0)
	wantSet := kernel.value
	if kernel.operator != "=" {
		wantSet = !wantSet
	}
	for byteIndex, valueBits := range kernel.bits {
		if !wantSet {
			valueBits = ^valueBits
		}
		if kernel.validity != nil {
			valueBits &= kernel.validity[byteIndex]
		}
		rowBase := byteIndex << 3
		remaining := kernel.rows - rowBase
		if remaining < 8 {
			valueBits &= byte(1<<uint(remaining)) - 1
		}
		for valueBits != 0 {
			bit := bits.TrailingZeros8(valueBits)
			indexes = append(indexes, rowBase+bit)
			valueBits &= valueBits - 1
		}
	}
	return indexes
}
