package hatSql

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

type materializePathFunc func(string, []interface{}) (ColumnarJSONSubcolumn, error)

func materializePathOnce(path string, documents []interface{}) (ColumnarJSONSubcolumn, error) {
	canonical, err := NormalizeJSONPath(strings.TrimSpace(path))
	if err != nil {
		return ColumnarJSONSubcolumn{}, err
	}
	var segments []sqlJSONPathSegment
	if len(documents) > 0 {
		segments, err = parseSQLJSONPath(canonical)
		if err != nil {
			return ColumnarJSONSubcolumn{}, err
		}
	}
	values := make([]ColumnarJSONSubcolumnValue, len(documents))
	for row, document := range documents {
		value, present, err := sqlJSONPathValue(document, segments)
		if err != nil {
			return ColumnarJSONSubcolumn{}, err
		}
		values[row] = ColumnarJSONSubcolumnValue{Present: present, Value: value}
	}
	return NewColumnarJSONSubcolumn(values)
}

type materializePathCase struct {
	name string
	path string
	docs []interface{}
}

func materializePathCases() []materializePathCase {
	text := make([]interface{}, 4096)
	decoded := make([]interface{}, len(text))
	nested := make([]interface{}, len(text))
	for i := range text {
		text[i] = `{"id":` + strconv.Itoa(i) + `}`
		decoded[i] = SQLRow{"id": int64(i)}
		nested[i] = SQLRow{"items": []interface{}{SQLRow{"a.b": i%2 == 0}}}
	}
	return []materializePathCase{
		{"one", "$.id", text[:1]},
		{"text", "$.id", text},
		{"decoded", "$.id", decoded},
		{"nested", "$.items[0]['a.b']", nested},
	}
}

func TestCH031MaterializePathParity(t *testing.T) {
	cases := append(materializePathCases(),
		materializePathCase{"empty", "$.id", nil},
		materializePathCase{"invalid", "$[", nil},
		materializePathCase{"badPathFirst", "no", []interface{}{"{"}},
		materializePathCase{"decodeFirst", "$.x", []interface{}{SQLRow{"x": true}, SQLRow{"x": 3}, "{"}},
		materializePathCase{"nullMissing", " $['x'] ", []interface{}{SQLRow{}, SQLRow{"x": nil}, SQLRow{"x": 2}}},
		materializePathCase{"root", "$", []interface{}{nil, int64(1), float64(3.5)}},
		materializePathCase{"object", "$.x", []interface{}{SQLRow{"x": SQLRow{}}}},
		materializePathCase{"escaped", "$['a\\'b']", []interface{}{SQLRow{"a'b": "ok"}}},
		materializePathCase{"array", "$[01]", []interface{}{[]byte("[1,2]"), json.RawMessage("[1]")}},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, before := MaterializeJSONSubcolumn(tc.path, tc.docs)
			got, after := materializePathOnce(tc.path, tc.docs)
			if !reflect.DeepEqual(got, want) || fmt.Sprint(before) != fmt.Sprint(after) ||
				!reflect.DeepEqual(before, after) {
				t.Fatalf("column or error mismatch: %v vs %v", before, after)
			}
		})
	}
}

func TestCH031MaterializePathAllocations(t *testing.T) {
	for _, tc := range materializePathCases() {
		t.Run(tc.name, func(t *testing.T) {
			measure := func(fn materializePathFunc) float64 {
				return testing.AllocsPerRun(5, func() {
					col, err := fn(tc.path, tc.docs)
					if err != nil || col.Rows != len(tc.docs) {
						t.Fatalf("rows=%d err=%v", col.Rows, err)
					}
				})
			}
			base := measure(MaterializeJSONSubcolumn)
			candidate := measure(materializePathOnce)
			t.Logf("primary %.0f candidate %.0f", base, candidate)
			if base-candidate < float64(len(tc.docs)-1) {
				t.Fatalf("expected at least %d fewer allocations", len(tc.docs)-1)
			}
		})
	}
}

func BenchmarkCH031MaterializePath(b *testing.B) {
	for _, tc := range materializePathCases() {
		b.Run(tc.name, func(b *testing.B) {
			run := func(fn materializePathFunc) func(*testing.B) {
				return func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						col, err := fn(tc.path, tc.docs)
						if err != nil || col.Rows != len(tc.docs) {
							b.Fatalf("rows=%d err=%v", col.Rows, err)
						}
					}
				}
			}
			b.Run("primary", run(MaterializeJSONSubcolumn))
			b.Run("once", run(materializePathOnce))
		})
	}
}
