package hatSql

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"hatrie_cache/hat/hatDataStructure"
)

type sqlAutoDistinctJSONAlias struct{}

func (sqlAutoDistinctJSONAlias) MarshalJSON() ([]byte, error) {
	return []byte(`"same"`), nil
}

type sqlAutoDistinctJSONFailure struct{}

func (sqlAutoDistinctJSONFailure) MarshalJSON() ([]byte, error) {
	return nil, errors.New("test JSON marshaler failure")
}

func TestSQLAutoDistinctStatePreservesCanonicalJSONKeys(t *testing.T) {
	state, err := newSQLAutoDistinctState(sqlAutoDistinctConfig{exactLimit: 16, precision: 16})
	if err != nil {
		t.Fatalf("newSQLAutoDistinctState() error = %v", err)
	}
	values := []interface{}{
		"same",
		"same",
		string([]byte{0xff}),
		"�",
		"line\nwith \"quotes\"",
		"line\nwith \"quotes\"",
		sqlAutoDistinctJSONAlias{},
	}
	wantKeys := make(map[string]struct{}, len(values))
	for _, value := range values {
		if err := state.addValue(value); err != nil {
			t.Fatalf("addValue(%#v) error = %v", value, err)
		}
		key, err := sqlApproximateValueKey(value)
		if err != nil {
			t.Fatalf("sqlApproximateValueKey(%#v) error = %v", value, err)
		}
		wantKeys[key] = struct{}{}
	}
	invalidKey, err := sqlApproximateValueKey(string([]byte{0xff}))
	if err != nil {
		t.Fatalf("sqlApproximateValueKey(invalid UTF-8) error = %v", err)
	}
	replacementKey, err := sqlApproximateValueKey("�")
	if err != nil {
		t.Fatalf("sqlApproximateValueKey(replacement character) error = %v", err)
	}
	if invalidKey == replacementKey {
		t.Fatalf("invalid UTF-8 key %q unexpectedly equals valid replacement-character key %q", invalidKey, replacementKey)
	}
	if len(wantKeys) != 4 {
		t.Fatalf("canonical JSON key count = %d, want 4 byte-distinct keys", len(wantKeys))
	}
	if got := state.count(); got != uint64(len(wantKeys)) {
		t.Fatalf("exact count = %d, want %d canonical JSON keys", got, len(wantKeys))
	}
}

func TestSQLAutoDistinctStatePreservesPromotionEncoding(t *testing.T) {
	const precision = uint8(16)
	values := []interface{}{"a", "b", "c", "d", "a"}
	state, err := newSQLAutoDistinctState(sqlAutoDistinctConfig{exactLimit: 2, precision: precision})
	if err != nil {
		t.Fatalf("newSQLAutoDistinctState() error = %v", err)
	}
	for _, value := range values {
		if err := state.addValue(value); err != nil {
			t.Fatalf("addValue(%#v) error = %v", value, err)
		}
	}
	if state.hll == nil || state.exact != nil {
		t.Fatalf("promoted state = %#v, want HLL and cleared exact set", state)
	}
	want, err := hatDataStructure.NewHyperLogLog(precision)
	if err != nil {
		t.Fatalf("NewHyperLogLog() error = %v", err)
	}
	for _, value := range values {
		encoded, err := sqlApproximateValueKey(value)
		if err != nil {
			t.Fatalf("sqlApproximateValueKey(%#v) error = %v", value, err)
		}
		want.AddJSONString(encoded)
	}
	if !reflect.DeepEqual(state.hll, &want) {
		t.Fatal("promoted HLL registers do not match canonical JSON-key input")
	}
	if got, wantCount := state.count(), want.Count(); got != wantCount {
		t.Fatalf("promoted count = %d, want canonical HLL count %d", got, wantCount)
	}
}

func TestSQLAutoDistinctMarshalErrorsRemainVisible(t *testing.T) {
	state, err := newSQLAutoDistinctState(sqlAutoDistinctConfig{exactLimit: 16, precision: 16})
	if err != nil {
		t.Fatalf("newSQLAutoDistinctState() error = %v", err)
	}
	if err := state.addValue(sqlAutoDistinctJSONFailure{}); err == nil || !strings.Contains(err.Error(), "test JSON marshaler failure") {
		t.Fatalf("addValue() error = %v, want the marshaler failure", err)
	}
}

func TestSQLAutoCountDistinctMaterializedAndStreamingParity(t *testing.T) {
	tests := []struct {
		name     string
		query    string
		rows     []SQLRow
		want     uint64
		promoted bool
	}{
		{
			name:  "exact canonical strings and mixed JSON values",
			query: `SELECT AUTO_COUNT_DISTINCT(value, 16, 16) AS unique_count FROM CACHE('events')`,
			rows: []SQLRow{
				{"value": "same"},
				{"value": "same"},
				{"value": string([]byte{0xff})},
				{"value": "�"},
				{"value": "line\nwith \"quotes\""},
				{"value": sqlAutoDistinctJSONAlias{}},
			},
			want: 4,
		},
		{
			name:  "exact limit promotion",
			query: `SELECT AUTO_COUNT_DISTINCT(value, 2, 16) AS unique_count FROM CACHE('events')`,
			rows: []SQLRow{
				{"value": "a"},
				{"value": "b"},
				{"value": "c"},
				{"value": "d"},
				{"value": "a"},
			},
			promoted: true,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			materialized, err := ExecuteSQLQuery(test.query, approximateAggregateSource(test.rows))
			if err != nil {
				t.Fatalf("materialized execution error = %v", err)
			}
			streamed, err := ExecuteSQLQuery(test.query, approximateAggregateStreamSource{rows: test.rows})
			if err != nil {
				t.Fatalf("streamed execution error = %v", err)
			}
			if !reflect.DeepEqual(streamed, materialized) {
				t.Fatalf("streamed result = %#v, materialized result = %#v", streamed, materialized)
			}
			got, ok := materialized.Rows[0]["unique_count"].(uint64)
			if !ok {
				t.Fatalf("result value = %#v, want uint64", materialized.Rows[0]["unique_count"])
			}
			if !test.promoted && got != test.want {
				t.Fatalf("exact result = %d, want %d", got, test.want)
			}
			if test.promoted {
				wantSketch, err := hatDataStructure.NewHyperLogLog(16)
				if err != nil {
					t.Fatalf("NewHyperLogLog() error = %v", err)
				}
				for _, row := range test.rows {
					value := row["value"]
					if value == nil {
						continue
					}
					encoded, err := sqlApproximateValueKey(value)
					if err != nil {
						t.Fatalf("sqlApproximateValueKey(%#v) error = %v", value, err)
					}
					wantSketch.AddJSONString(encoded)
				}
				if got, wantCount := got, wantSketch.Count(); got != wantCount {
					t.Fatalf("promoted result = %d, want canonical HLL count %d", got, wantCount)
				}
			}
		})
	}
}

func TestSQLAutoCountDistinctMarshalErrorParity(t *testing.T) {
	query := `SELECT AUTO_COUNT_DISTINCT(value, 16) AS unique_count FROM CACHE('events')`
	rows := []SQLRow{{"value": "ok"}, {"value": sqlAutoDistinctJSONFailure{}}}
	_, materializedErr := ExecuteSQLQuery(query, approximateAggregateSource(rows))
	if materializedErr == nil || !strings.Contains(materializedErr.Error(), "test JSON marshaler failure") {
		t.Fatalf("materialized error = %v, want the marshaler failure", materializedErr)
	}
	_, streamedErr := ExecuteSQLQuery(query, approximateAggregateStreamSource{rows: rows})
	if streamedErr == nil || !strings.Contains(streamedErr.Error(), "test JSON marshaler failure") {
		t.Fatalf("streamed error = %v, want the marshaler failure", streamedErr)
	}
}

func TestSQLAutoCountDistinctUsesExactAndGroupedPaths(t *testing.T) {
	rows := []SQLRow{
		{"region": "east", "visitor": "a", "active": true},
		{"region": "east", "visitor": "b", "active": true},
		{"region": "east", "visitor": "a", "active": false},
		{"region": "west", "visitor": "c", "active": true},
		{"region": "west", "visitor": "d", "active": true},
	}
	source := approximateAggregateSource(rows)
	global, err := ExecuteSQLQuery(`
		SELECT AUTO_COUNT_DISTINCT(visitor, 16) AS visitors
		FROM CACHE('events')`, source)
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := global.Rows[0]["visitors"].(uint64); !ok || got != 4 {
		t.Fatalf("global visitors = %#v, want uint64(4)", global.Rows[0]["visitors"])
	}
	grouped, err := ExecuteSQLQuery(`
		SELECT region,
		       AUTO_COUNT_DISTINCT(visitor, 16) FILTER (WHERE active) AS visitors
		FROM CACHE('events')
		GROUP BY region
		ORDER BY region`, source)
	if err != nil {
		t.Fatal(err)
	}
	if len(grouped.Rows) != 2 || grouped.Rows[0]["visitors"] != uint64(2) || grouped.Rows[1]["visitors"] != uint64(2) {
		t.Fatalf("grouped visitors = %#v, want two groups with uint64(2)", grouped.Rows)
	}
}

func TestSQLAutoCountDistinctSwitchesToApproximation(t *testing.T) {
	rows := make([]SQLRow, 4096)
	for index := range rows {
		rows[index] = SQLRow{"visitor": fmt.Sprintf("visitor-%d", index)}
	}
	result, err := ExecuteSQLQuery(`
		SELECT AUTO_COUNT_DISTINCT(visitor, 8, 12) AS visitors
		FROM CACHE('events')`, approximateAggregateSource(rows))
	if err != nil {
		t.Fatal(err)
	}
	got, ok := result.Rows[0]["visitors"].(uint64)
	if !ok || got < 3700 || got > 4500 {
		t.Fatalf("approximate visitors = %#v, want uint64 in [3700,4500]", result.Rows[0]["visitors"])
	}
}

func TestSQLAutoCountDistinctValidatesOptions(t *testing.T) {
	rows := []SQLRow{{"value": "a"}}
	for _, query := range []string{
		`SELECT AUTO_COUNT_DISTINCT(value, -1) FROM CACHE('events')`,
		`SELECT AUTO_COUNT_DISTINCT(value, 1.5) FROM CACHE('events')`,
		`SELECT AUTO_COUNT_DISTINCT(value, 1, 3) FROM CACHE('events')`,
		`SELECT AUTO_COUNT_DISTINCT(value, 1, 21) FROM CACHE('events')`,
		`SELECT AUTO_COUNT_DISTINCT(value, 1, 14, 2) FROM CACHE('events')`,
	} {
		_, err := ExecuteSQLQuery(query, approximateAggregateSource(rows))
		if err == nil {
			t.Fatalf("query %q unexpectedly succeeded", query)
		}
		if strings.Contains(err.Error(), "unknown SQL function") {
			t.Fatalf("query %q returned unknown function error: %v", query, err)
		}
	}
}

func BenchmarkSQLAutoDistinct(b *testing.B) {
	lowRows := make(approximateAggregateSource, 10000)
	highRows := make(approximateAggregateSource, 10000)
	for index := range lowRows {
		lowRows[index] = SQLRow{"visitor": fmt.Sprintf("visitor-%d", index%64)}
		highRows[index] = SQLRow{"visitor": fmt.Sprintf("visitor-%d", index)}
	}
	queries := []struct {
		name  string
		rows  approximateAggregateSource
		query string
	}{
		{
			name:  "approx-low",
			rows:  lowRows,
			query: `SELECT APPROX_COUNT_DISTINCT(visitor) AS visitors FROM CACHE('events')`,
		},
		{
			name:  "auto-low-exact",
			rows:  lowRows,
			query: `SELECT AUTO_COUNT_DISTINCT(visitor, 1024) AS visitors FROM CACHE('events')`,
		},
		{
			name:  "approx-high",
			rows:  highRows,
			query: `SELECT APPROX_COUNT_DISTINCT(visitor) AS visitors FROM CACHE('events')`,
		},
		{
			name:  "auto-high-hll",
			rows:  highRows,
			query: `SELECT AUTO_COUNT_DISTINCT(visitor, 128) AS visitors FROM CACHE('events')`,
		},
	}
	for _, item := range queries {
		b.Run(item.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := ExecuteSQLQuery(item.query, item.rows); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
