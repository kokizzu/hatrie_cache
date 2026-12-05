package hatSql

import (
	"reflect"
	"testing"
)

func TestCH037ArrayJoinTraversesNestedRowElements(t *testing.T) {
	rows := []Row{{
		"id": int64(1),
		"groups": []Row{
			{"name": "alpha", "tags": []string{"x", "y"}},
			{"name": "beta", "tags": []string{"z"}},
		},
	}}
	result, err := ExecuteSQLQuery(`
		FROM CACHE('items')
		ARRAY JOIN groups AS group
		ARRAY JOIN group.tags AS tag
		SELECT id, group.name AS group_name, tag
		ORDER BY id, group_name, tag`, SourceResolverFunc(func(string, string) ([]Row, error) {
		return rows, nil
	}))
	if err != nil {
		t.Fatalf("nested ARRAY JOIN: %v", err)
	}
	want := []Row{
		{"id": int64(1), "group_name": "alpha", "tag": "x"},
		{"id": int64(1), "group_name": "alpha", "tag": "y"},
		{"id": int64(1), "group_name": "beta", "tag": "z"},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("nested ARRAY JOIN rows = %#v, want %#v", result.Rows, want)
	}
}

func TestCH037ArrayJoinTraversesStringKeyedMapElements(t *testing.T) {
	rows := []Row{{
		"groups": []map[string]interface{}{{"name": "alpha"}, {"name": "beta"}},
	}}
	result, err := ExecuteSQLQuery(`
		FROM CACHE('items')
		ARRAY JOIN groups AS group
		SELECT group.name AS group_name
		ORDER BY group_name`, SourceResolverFunc(func(string, string) ([]Row, error) {
		return rows, nil
	}))
	if err != nil {
		t.Fatalf("map-element ARRAY JOIN: %v", err)
	}
	want := []Row{{"group_name": "alpha"}, {"group_name": "beta"}}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("map-element ARRAY JOIN rows = %#v, want %#v", result.Rows, want)
	}
}

func TestCH037ArrayJoinTraversesNestedStringKeyedMapElements(t *testing.T) {
	rows := []Row{{
		"id": int64(1),
		"groups": []map[string]interface{}{
			{"name": "alpha", "tags": []string{"x", "y"}},
			{"name": "beta", "tags": []string{"z"}},
		},
	}}
	result, err := ExecuteSQLQuery(`
		FROM CACHE('items')
		ARRAY JOIN groups AS group
		ARRAY JOIN group.tags AS tag
		SELECT id, group.name AS group_name, tag
		ORDER BY id, group_name, tag`, SourceResolverFunc(func(string, string) ([]Row, error) {
		return rows, nil
	}))
	if err != nil {
		t.Fatalf("nested map-element ARRAY JOIN: %v", err)
	}
	want := []Row{
		{"id": int64(1), "group_name": "alpha", "tag": "x"},
		{"id": int64(1), "group_name": "alpha", "tag": "y"},
		{"id": int64(1), "group_name": "beta", "tag": "z"},
	}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("nested map-element ARRAY JOIN rows = %#v, want %#v", result.Rows, want)
	}
}

func TestCH037ArrayJoinNestedMapFieldLookupPreservesPresence(t *testing.T) {
	row := map[string]interface{}{"present": nil}
	if value, found := sqlArrayJoinNestedField(row, "present"); !found || value != nil {
		t.Fatalf("present nil map field = (%#v, %t), want (nil, true)", value, found)
	}
	if value, found := sqlArrayJoinNestedField(row, "missing"); found || value != nil {
		t.Fatalf("missing map field = (%#v, %t), want (nil, false)", value, found)
	}
	type namedString string
	named := map[namedString]interface{}{"present": "value"}
	if value, found := sqlArrayJoinNestedField(named, "present"); !found || value != "value" {
		t.Fatalf("named-key map field = (%#v, %t), want (value, true)", value, found)
	}
}

func TestCH037ArrayJoinElementsPreserveReflectionSemantics(t *testing.T) {
	type namedElements []interface{}
	tests := []struct {
		name       string
		value      interface{}
		want       []interface{}
		wantValid  bool
		wantNil    bool
		wantAccept bool
	}{
		{name: "nil interface", value: nil, wantValid: false, wantAccept: true},
		{name: "typed nil slice", value: []interface{}(nil), want: []interface{}{}, wantValid: true, wantNil: true, wantAccept: true},
		{name: "empty slice", value: []interface{}{}, want: []interface{}{}, wantValid: true, wantAccept: true},
		{name: "interface slice", value: []interface{}{nil, "x", int64(3)}, want: []interface{}{nil, "x", int64(3)}, wantValid: true, wantAccept: true},
		{name: "named slice", value: namedElements{"a", "b"}, want: []interface{}{"a", "b"}, wantValid: true, wantAccept: true},
		{name: "array", value: [2]int{4, 5}, want: []interface{}{4, 5}, wantValid: true, wantAccept: true},
		{name: "scalar", value: 7, wantAccept: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			elements, accepted := sqlArrayJoinElements(test.value)
			if accepted != test.wantAccept {
				t.Fatalf("accepted = %t, want %t", accepted, test.wantAccept)
			}
			if elements.IsValid() != test.wantValid {
				t.Fatalf("valid = %t, want %t", elements.IsValid(), test.wantValid)
			}
			if !test.wantValid || !accepted {
				return
			}
			if elements.Kind() == reflect.Slice && elements.IsNil() != test.wantNil {
				t.Fatalf("nil slice = %t, want %t", elements.IsNil(), test.wantNil)
			}
			if elements.Len() != len(test.want) {
				t.Fatalf("length = %d, want %d", elements.Len(), len(test.want))
			}
			got := make([]interface{}, elements.Len())
			for index := range got {
				got[index] = elements.Index(index).Interface()
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("elements = %#v, want %#v", got, test.want)
			}
		})
	}
}

func BenchmarkCH037NestedArrayJoin(b *testing.B) {
	rows := make([]Row, 1024)
	for index := range rows {
		rows[index] = Row{
			"id": int64(index),
			"groups": []Row{
				{"name": "alpha", "tags": []string{"x", "y"}},
				{"name": "beta", "tags": []string{"z", "w"}},
			},
		}
	}
	resolver := SourceResolverFunc(func(string, string) ([]Row, error) { return rows, nil })
	query := `FROM CACHE('items') ARRAY JOIN groups AS group ARRAY JOIN group.tags AS tag SELECT id, group.name AS group_name, tag`
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := ExecuteSQLQuery(query, resolver)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != len(rows)*4 {
			b.Fatalf("nested ARRAY JOIN rows = %d, want %d", len(result.Rows), len(rows)*4)
		}
	}
}

func BenchmarkCH037NestedMapArrayJoin(b *testing.B) {
	rows := make([]Row, 1024)
	for index := range rows {
		rows[index] = Row{
			"id": int64(index),
			"groups": []map[string]interface{}{
				{"name": "alpha", "tags": []string{"x", "y"}},
				{"name": "beta", "tags": []string{"z", "w"}},
			},
		}
	}
	resolver := SourceResolverFunc(func(string, string) ([]Row, error) { return rows, nil })
	query := `FROM CACHE('items') ARRAY JOIN groups AS group ARRAY JOIN group.tags AS tag SELECT id, group.name AS group_name, tag`
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := ExecuteSQLQuery(query, resolver)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != len(rows)*4 {
			b.Fatalf("nested map ARRAY JOIN rows = %d, want %d", len(result.Rows), len(rows)*4)
		}
	}
}
