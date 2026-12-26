package hatSql

import (
	"context"
	"fmt"
	"reflect"
	"testing"
)

func TestFTS073DictionaryWorkloads(t *testing.T) {
	// Independently freeze the expected hits for the registered permutation.
	expected := map[string][]int64{
		"first":       {0, 1024, 2048, 3072},
		"last":        {783, 1807, 2831, 3855},
		"absent":      nil,
		"legacy":      {783, 1807, 2831, 3855},
		"nonempty":    {783, 1807, 2831, 3855},
		"stream-last": {783, 1807, 2831, 3855},
	}
	for _, name := range fts073Cases {
		ids, exists := expected[name]
		if !exists {
			t.Fatalf("unknown or duplicate workload %q", name)
		}
		delete(expected, name)
		t.Run(name, func(t *testing.T) {
			work := newFTS073Workload(name)
			literal := "''"
			if name == "nonempty" {
				literal = "'team-1023'"
			}
			if work.sql != "SELECT id FROM CACHE('items') WHERE team = "+literal {
				t.Fatalf("unexpected SQL %q", work.sql)
			}
			dictionary := work.resolver.batch.Dictionaries["team"]
			if work.resolver.batch.Rows != 4096 || dictionary.ValueCount() != 1024 ||
				!dictionary.ValuesValid() || dictionary.Codes != nil ||
				(dictionary.Values != nil) != (name == "legacy") || work.stream != (name == "stream-last") {
				t.Fatal("workload layout changed")
			}
			for code := 0; code < 1024; code++ {
				want := fmt.Sprintf("team-%04d", code)
				if (name == "first" && code == 0) || (name != "first" && name != "absent" && name != "nonempty" && code == 1023) {
					want = ""
				}
				if value, ok := dictionary.ValueAt(uint32(code)); !ok || value != want {
					t.Fatalf("entry %d = %q, %v, want %q", code, value, ok, want)
				}
			}
			for i := 0; i < 4096; i++ {
				if code, ok := dictionary.CodeAt(i); !ok || code != uint32(i*17%1024) {
					t.Fatalf("invalid code at row %d", i)
				}
			}
			want := make([]Row, len(ids))
			for i, id := range ids {
				want[i] = Row{"id": id}
			}
			for repeat := 0; repeat < 2; repeat++ {
				rows, err := work.query()
				if err != nil || len(rows) != len(want) || len(want) > 0 && !reflect.DeepEqual(rows, want) {
					t.Fatalf("got %v, %v, want %v", rows, err, want)
				}
			}
		})
	}
	if len(expected) != 0 {
		t.Fatalf("missing workloads %v", expected)
	}
}

var fts073Cases = []string{"first", "last", "absent", "legacy", "nonempty", "stream-last"}

type fts073Workload struct {
	resolver dictionaryValuesQueryResolver
	sql      string
	stream   bool
}

func newFTS073Workload(name string) fts073Workload {
	values := make([]string, 1024)
	for i := range values {
		values[i] = fmt.Sprintf("team-%04d", i)
	}
	query := "SELECT id FROM CACHE('items') WHERE team = ''"
	switch name {
	case "first":
		values[0] = ""
	case "last", "legacy", "stream-last":
		values[1023] = ""
	case "nonempty":
		query = "SELECT id FROM CACHE('items') WHERE team = 'team-1023'"
	case "absent":
	default:
		panic("unknown FTS-073 workload " + name)
	}
	codes := make([]uint32, 4096)
	ids := make([]interface{}, len(codes))
	for i := range codes {
		ids[i] = int64(i)
		codes[i] = uint32(i * 17 % 1024)
	}
	batch := ColumnarBatch{
		Rows:    len(codes),
		Columns: map[string][]interface{}{"id": ids},
		Dictionaries: map[string]DictionaryColumn{
			"team": {Values: values, Codes: codes},
		},
	}
	if name != "legacy" {
		batch.PackDictionaryValues()
	}
	batch.PackDictionaryCodes()
	return fts073Workload{resolver: dictionaryValuesQueryResolver{batch: batch}, sql: query, stream: name == "stream-last"}
}

func (w fts073Workload) query() ([]Row, error) {
	if !w.stream {
		result, err := ExecuteSQLQuery(w.sql, w.resolver)
		return result.Rows, err
	}
	var rows []Row
	err := ExecuteSQLQueryRows(context.Background(), w.sql, w.resolver, nil, SQLQueryOptions{}, func(_ []string, row Row) error {
		rows = append(rows, row)
		return nil
	})
	return rows, err
}

var fts073Sink []Row

func BenchmarkFTS073DictionaryEmpty(b *testing.B) {
	for _, name := range fts073Cases {
		b.Run(name, func(b *testing.B) {
			work := newFTS073Workload(name)
			want := 4
			if name == "absent" {
				want = 0
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rows, err := work.query()
				if err != nil || len(rows) != want {
					b.Fatalf("got %d rows, %v, want %d", len(rows), err, want)
				}
				fts073Sink = rows
			}
		})
	}
}
