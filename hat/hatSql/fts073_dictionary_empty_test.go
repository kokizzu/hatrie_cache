package hatSql

import (
	"context"
	"reflect"
	"strings"
	"testing"
)

func TestFTS073DictionaryEmptyEquality(t *testing.T) {
	for _, layout := range []string{"legacy", "packed", "packed-codes", "nullable-plain"} {
		t.Run(layout, func(t *testing.T) {
			batch := ColumnarBatch{Rows: 4, Columns: map[string][]interface{}{
				"id": {int64(1), int64(2), int64(3), int64(4)},
			}}
			if layout == "nullable-plain" {
				// Dictionary codes have no NULL sentinel. Exercise SQL NULL
				// through the nullable representation instead.
				batch.Columns["team"] = []interface{}{"é", "", " ", "", nil}
				batch.Columns["id"] = append(batch.Columns["id"], int64(5))
				batch.Rows++
			} else {
				batch.Dictionaries = map[string]DictionaryColumn{
					"team": {Values: []string{"é", "", " "}, Codes: []uint32{0, 1, 2, 1}},
				}
				if layout != "legacy" {
					batch.PackDictionaryValues()
					if offsets := batch.Dictionaries["team"].ValueOffsets; !reflect.DeepEqual(offsets, []uint32{0, 2, 2, 3}) {
						t.Fatalf("packed offsets = %v", offsets)
					}
				}
				if layout == "packed-codes" {
					batch.PackDictionaryCodes()
					if batch.Dictionaries["team"].Codes != nil {
						t.Fatal("expected packed codes")
					}
				}
			}
			equal := []Row{{"id": int64(2)}, {"id": int64(4)}}
			other := []Row{{"id": int64(1)}, {"id": int64(3)}}
			for _, tc := range []struct {
				predicate string
				want      []Row
			}{
				{"team = ''", equal}, {"'' = team", equal},
				{"team != ''", other}, {"team <> ''", other},
			} {
				t.Run(tc.predicate, func(t *testing.T) {
					checkFTS073Query(t, batch, tc.predicate, tc.want, "")
				})
			}
		})
	}
}

func TestFTS073DictionaryMalformedOffsets(t *testing.T) {
	for name, offsets := range map[string][]uint32{
		"nonzero start": {1, 1, 2},
		"descending":    {0, 2, 1, 2},
		"past end":      {0, 3, 3},
		"short end":     {0, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			batch := ColumnarBatch{Rows: 1, Columns: map[string][]interface{}{"id": {int64(1)}},
				Dictionaries: map[string]DictionaryColumn{
					"team": {PackedValueData: "ok", ValueOffsets: offsets, Codes: []uint32{0}},
				}}
			checkFTS073Query(t, batch, "team = ''", nil, `returned 0 values for field "team", want 1`)
		})
	}
}

func checkFTS073Query(t *testing.T, batch ColumnarBatch, predicate string, want []Row, wantError string) {
	t.Helper()
	query := "SELECT id FROM CACHE('items') WHERE " + predicate
	resolver := dictionaryValuesQueryResolver{batch: batch}
	check := func(mode string, rows []Row, err error) {
		t.Helper()
		if wantError != "" {
			if err == nil || !strings.Contains(err.Error(), wantError) || len(rows) != 0 {
				t.Errorf("%s got %v, %v, want no rows and %q", mode, rows, err, wantError)
			}
		} else if err != nil || !reflect.DeepEqual(rows, want) {
			t.Errorf("%s got %v, %v, want %v", mode, rows, err, want)
		}
	}
	result, err := ExecuteSQLQuery(query, resolver)
	check("materialized", result.Rows, err)
	var streamed []Row
	err = ExecuteSQLQueryRows(context.Background(), query, resolver, nil, SQLQueryOptions{}, func(_ []string, row Row) error {
		streamed = append(streamed, row)
		return nil
	})
	check("streamed", streamed, err)
}
