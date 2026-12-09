package hatCache

import (
	"reflect"
	"testing"
)

type sqlRowsOnlyResolver struct{ trie *HatTrie }

func (resolver sqlRowsOnlyResolver) ResolveSQLSource(name, key string) ([]SQLRow, error) {
	return resolver.trie.ResolveSQLSource(name, key)
}

func TestSQLJSONColumnarBatchKeepsRequestedFieldsAligned(t *testing.T) {
	t.Parallel()
	batch, err := sqlJSONColumnarBatch("metrics", []byte(`[
  {"id":1,"name":"first","discard":{"deep":["value",{"nested":true}]}},
  {"id":2,"name":null,"discard":[1,2,3]},
  {"id":3,"discard":"unselected"}
]`), []string{"name", "id", "name"})
	if err != nil {
		t.Fatalf("sqlJSONColumnarBatch() error = %v", err)
	}
	want := SQLColumnarBatch{Columns: map[string][]interface{}{
		"id":   {float64(1), float64(2), float64(3)},
		"name": {"first", nil, nil},
	}, Rows: 3}
	if !reflect.DeepEqual(batch, want) {
		t.Fatalf("sqlJSONColumnarBatch() = %#v, want %#v", batch, want)
	}
}

func TestSQLJSONColumnarBatchPreservesDecodeSemantics(t *testing.T) {
	t.Parallel()

	const invalidJSONError = `CACHE("metrics") must contain a JSON object or an array of JSON objects`
	tests := []struct {
		name    string
		data    string
		fields  []string
		want    SQLColumnarBatch
		wantErr string
	}{
		{
			name:   "nested selected and null values",
			data:   `[{"id":1,"nested":{"n":2},"skip":{"values":[true,null,"x"]}},{"id":2,"nested":null}]`,
			fields: []string{"id", "nested"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id":     {float64(1), float64(2)},
				"nested": {map[string]interface{}{"n": float64(2)}, nil},
			}, Rows: 2},
		},
		{
			name:   "duplicate keys keep the last value",
			data:   `{"id":1,"id":2,"nested":{"v":1,"v":3}}`,
			fields: []string{"id", "nested"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id":     {float64(2)},
				"nested": {map[string]interface{}{"v": float64(3)}},
			}, Rows: 1},
		},
		{
			name:   "all fields requested",
			data:   `{"id":7,"name":"full","meta":{"valid":true}}`,
			fields: []string{"id", "name", "meta"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id":   {float64(7)},
				"name": {"full"},
				"meta": {map[string]interface{}{"valid": true}},
			}, Rows: 1},
		},
		{
			name:   "missing field and empty input",
			data:   " \n\t",
			fields: []string{"missing"},
			want:   SQLColumnarBatch{Columns: map[string][]interface{}{"missing": {}}, Rows: 0},
		},
		{
			name:   "empty array",
			data:   `[]`,
			fields: []string{"id"},
			want:   SQLColumnarBatch{Columns: map[string][]interface{}{"id": {}}, Rows: 0},
		},
		{
			name:   "null array element",
			data:   `[null,{"id":2}]`,
			fields: []string{"id"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id": {nil, float64(2)},
			}, Rows: 2},
		},
		{
			name:   "unselected numeric-looking string",
			data:   `{"id":1,"discard":"1e1000"}`,
			fields: []string{"id"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id": {float64(1)},
			}, Rows: 1},
		},
		{
			name:    "unselected object number overflow",
			data:    `{"id":1,"discard":{"n":1e1000}}`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
		{
			name:   "unselected number underflow is accepted",
			data:   `{"id":1,"discard":1e-1000}`,
			fields: []string{"id"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id": {float64(1)},
			}, Rows: 1},
		},
		{
			name:   "selected number underflow becomes zero",
			data:   `{"id":1e-1000}`,
			fields: []string{"id"},
			want: SQLColumnarBatch{Columns: map[string][]interface{}{
				"id": {float64(0)},
			}, Rows: 1},
		},
		{
			name:    "unselected array number overflow",
			data:    `[{"id":1,"discard":[1e1000]}]`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
		{
			name:    "selected number overflow",
			data:    `{"id":1e1000}`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
		{
			name:    "overwritten duplicate number overflow",
			data:    `{"discard":1e1000,"discard":1,"id":2}`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
		{
			name:    "trailing object data",
			data:    `{"id":1} {"id":2}`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
		{
			name:    "trailing array data",
			data:    `[{"id":1}] []`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
		{
			name:    "malformed array row",
			data:    `[{"id":1},{"id":}]`,
			fields:  []string{"id"},
			wantErr: invalidJSONError,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			batch, err := sqlJSONColumnarBatch("metrics", []byte(test.data), test.fields)
			if test.wantErr != "" {
				if err == nil || err.Error() != test.wantErr {
					t.Fatalf("sqlJSONColumnarBatch() error = %v, want %q", err, test.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("sqlJSONColumnarBatch() error = %v", err)
			}
			if !reflect.DeepEqual(batch, test.want) {
				t.Fatalf("sqlJSONColumnarBatch() = %#v, want %#v", batch, test.want)
			}
		})
	}
}

func TestSQLColumnarScanFiltersBeforeProjectionMaterialization(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("jobs", `[
  {"id":1,"state":"queued","name":"first","payload":"unselected payload one"},
  {"id":2,"state":"running","name":"second","payload":"unselected payload two"},
  {"id":3,"state":"queued","name":"third","payload":"unselected payload three"}
]`)

	batch, available, err := trie.ResolveSQLColumnarSource("CACHE", "jobs", []string{"state", "id", "name"})
	if err != nil || !available {
		t.Fatalf("ResolveSQLColumnarSource() = %#v, %v, %v", batch, available, err)
	}
	if batch.Rows != 3 || len(batch.Columns) != 3 || batch.Columns["state"][1] != "running" || batch.Columns["id"][2] != float64(3) {
		t.Fatalf("columnar batch = %#v", batch)
	}
	if _, found := batch.Columns["payload"]; found {
		t.Fatalf("columnar batch unexpectedly retained unrequested payload: %#v", batch.Columns)
	}

	query := "FROM CACHE('jobs') AS job WHERE job.state = 'queued' SELECT job.id, job.name"
	result, err := ExecuteSQLQuery(query, trie)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	if len(result.Rows) != 2 || result.Rows[0]["id"] != float64(1) || result.Rows[1]["name"] != "third" {
		t.Fatalf("rows = %#v, want queued projected jobs", result.Rows)
	}
	materialized, err := ExecuteSQLQuery(query, sqlRowsOnlyResolver{trie: trie})
	if err != nil {
		t.Fatalf("materialized ExecuteSQLQuery() error = %v", err)
	}
	if !reflect.DeepEqual(result, materialized) {
		t.Fatalf("columnar result = %#v, materialized result = %#v", result, materialized)
	}

	explained, err := ExecuteSQLQuery("EXPLAIN ANALYZE "+query, trie)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery(EXPLAIN ANALYZE) error = %v", err)
	}
	for _, step := range explained.Plan {
		if step.Node == "COLUMNAR SCAN" {
			return
		}
	}
	t.Fatalf("plan = %#v, want COLUMNAR SCAN", explained.Plan)
}

func TestSQLColumnarScanAllRequestedFieldsMatchesMaterialized(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("jobs", `[
  {"id":1,"state":"queued","name":"first","payload":{"labels":["a","b"]}},
  {"id":2,"state":"queued","name":"second","payload":{"labels":["c"]}}
]`)
	query := "FROM CACHE('jobs') AS job WHERE job.state = 'queued' SELECT job.id, job.state, job.name, job.payload"

	columnar, err := ExecuteSQLQuery(query, trie)
	if err != nil {
		t.Fatalf("columnar ExecuteSQLQuery() error = %v", err)
	}
	materialized, err := ExecuteSQLQuery(query, sqlRowsOnlyResolver{trie: trie})
	if err != nil {
		t.Fatalf("materialized ExecuteSQLQuery() error = %v", err)
	}
	want := []SQLRow{
		{"id": float64(1), "state": "queued", "name": "first", "payload": map[string]interface{}{"labels": []interface{}{"a", "b"}}},
		{"id": float64(2), "state": "queued", "name": "second", "payload": map[string]interface{}{"labels": []interface{}{"c"}}},
	}
	if !reflect.DeepEqual(columnar.Rows, want) {
		t.Fatalf("columnar rows = %#v, want %#v", columnar.Rows, want)
	}
	if !reflect.DeepEqual(columnar, materialized) {
		t.Fatalf("columnar result = %#v, materialized result = %#v", columnar, materialized)
	}
}

func TestSQLColumnarScanUsesNumericVectorFilter(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("metrics", `[
  {"id":1,"value":10,"payload":"unselected payload one"},
  {"id":2,"value":20,"payload":"unselected payload two"},
  {"id":3,"value":30,"payload":"unselected payload three"}
]`)
	query := "FROM CACHE('metrics') AS metric WHERE metric.value >= 20 SELECT metric.id"
	result, err := ExecuteSQLQuery(query, trie)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	if want := []SQLRow{{"id": float64(2)}, {"id": float64(3)}}; !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("columnar rows = %#v, want %#v", result.Rows, want)
	}
	materialized, err := ExecuteSQLQuery(query, sqlRowsOnlyResolver{trie: trie})
	if err != nil {
		t.Fatalf("materialized ExecuteSQLQuery() error = %v", err)
	}
	if !reflect.DeepEqual(result, materialized) {
		t.Fatalf("columnar result = %#v, materialized result = %#v", result, materialized)
	}
	explained, err := ExecuteSQLQuery("EXPLAIN ANALYZE "+query, trie)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery(EXPLAIN ANALYZE) error = %v", err)
	}
	for _, step := range explained.Plan {
		if step.Node == "COLUMNAR NUMERIC FILTER" {
			return
		}
	}
	t.Fatalf("plan = %#v, want COLUMNAR NUMERIC FILTER", explained.Plan)
}

func TestSQLColumnarScanStreamsDirectNumericMaterialization(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("metrics", `[
  {"id":1,"value":10},
  {"id":2,"value":20},
  {"id":3,"value":30},
  {"id":4,"value":40}
]`)
	query := "FROM CACHE('metrics') AS metric WHERE metric.value >= 20 SELECT metric.id LIMIT 1 OFFSET 1"
	columnar, err := ExecuteSQLQuery(query, trie)
	if err != nil {
		t.Fatal(err)
	}
	materialized, err := ExecuteSQLQuery(query, sqlRowsOnlyResolver{trie: trie})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(columnar, materialized) {
		t.Fatalf("columnar result = %#v, materialized result = %#v", columnar, materialized)
	}
	explained, err := ExecuteSQLQuery("EXPLAIN ANALYZE "+query, trie)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range explained.Plan {
		if step.Node == "COLUMNAR STREAM MATERIALIZATION" {
			return
		}
	}
	t.Fatalf("plan = %#v, want COLUMNAR STREAM MATERIALIZATION", explained.Plan)
}

func TestSQLColumnarScanUsesNumericVectorAggregate(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("metrics", `[
  {"id":1,"value":10,"payload":"unselected payload one"},
  {"id":2,"value":20,"payload":"unselected payload two"},
  {"id":3,"value":30,"payload":"unselected payload three"},
  {"id":4,"value":"not numeric","payload":"unselected payload four"}
]`)
	query := "FROM CACHE('metrics') AS metric WHERE metric.id >= 2 SELECT COUNT(*) AS count, COUNT(metric.value) AS values, SUM(metric.value) AS total, AVG(metric.value) AS average, MIN(metric.value) AS minimum, MAX(metric.value) AS maximum"
	result, err := ExecuteSQLQuery(query, trie)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery() error = %v", err)
	}
	want := []SQLRow{{"count": int64(3), "values": int64(3), "total": float64(50), "average": float64(25), "minimum": float64(20), "maximum": float64(30)}}
	if !reflect.DeepEqual(result.Rows, want) {
		t.Fatalf("columnar rows = %#v, want %#v", result.Rows, want)
	}
	materialized, err := ExecuteSQLQuery(query, sqlRowsOnlyResolver{trie: trie})
	if err != nil {
		t.Fatalf("materialized ExecuteSQLQuery() error = %v", err)
	}
	if !reflect.DeepEqual(result, materialized) {
		t.Fatalf("columnar result = %#v, materialized result = %#v", result, materialized)
	}
	explained, err := ExecuteSQLQuery("EXPLAIN ANALYZE "+query, trie)
	if err != nil {
		t.Fatalf("ExecuteSQLQuery(EXPLAIN ANALYZE) error = %v", err)
	}
	for _, step := range explained.Plan {
		if step.Node == "COLUMNAR NUMERIC AGGREGATE" {
			return
		}
	}
	t.Fatalf("plan = %#v, want COLUMNAR NUMERIC AGGREGATE", explained.Plan)
}

func TestSQLColumnarBatchDictionaryEncodesRepeatedStrings(t *testing.T) {
	t.Parallel()
	trie := newTestTrie(t)
	trie.UpsertString("states", `[
  {"id":1,"state":"queued"},
  {"id":2,"state":"running"},
  {"id":3,"state":"queued"},
  {"id":4,"state":"queued"},
  {"id":5,"state":"running"},
  {"id":6,"state":"queued"}
]`)
	batch, available, err := trie.ResolveSQLColumnarSource("CACHE", "states", []string{"state", "id"})
	if err != nil || !available {
		t.Fatalf("ResolveSQLColumnarSource() = %#v, %v, %v", batch, available, err)
	}
	dictionary, encoded := batch.Dictionaries["state"]
	if !encoded || !reflect.DeepEqual(dictionary.Values, []string{"queued", "running"}) || !reflect.DeepEqual(dictionary.Codes, []uint32{0, 1, 0, 0, 1, 0}) {
		t.Fatalf("state dictionary = %#v, encoded=%v", dictionary, encoded)
	}
	if _, retained := batch.Columns["state"]; retained {
		t.Fatalf("dictionary state still retained a row value slice: %#v", batch.Columns)
	}

	query := "FROM CACHE('states') AS state WHERE state.state = 'queued' SELECT state.id"
	columnar, err := ExecuteSQLQuery(query, trie)
	if err != nil {
		t.Fatal(err)
	}
	materialized, err := ExecuteSQLQuery(query, sqlRowsOnlyResolver{trie: trie})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(columnar, materialized) {
		t.Fatalf("dictionary columnar result = %#v, materialized = %#v", columnar, materialized)
	}
	explained, err := ExecuteSQLQuery("EXPLAIN ANALYZE "+query, trie)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range explained.Plan {
		if step.Node == "COLUMNAR DICTIONARY FILTER" {
			return
		}
	}
	t.Fatalf("plan = %#v, want COLUMNAR DICTIONARY FILTER", explained.Plan)
}
