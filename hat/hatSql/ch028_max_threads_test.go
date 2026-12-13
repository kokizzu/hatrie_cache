package hatSql

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

const ch028MaxThreadsQuery = "FROM VALUES (1), (2) AS values(id) SELECT id SETTINGS max_threads = 2"

func TestCH028MaxThreadsSetting(t *testing.T) {
	query, err := parseSQLQuery(ch028MaxThreadsQuery)
	if err != nil {
		t.Fatalf("parse max_threads query: %v", err)
	}
	if query.maxThreads != 2 {
		t.Fatalf("parsed max_threads = %d, want 2", query.maxThreads)
	}

	options := SQLQueryOptions{}
	if err := applySQLMaxThreads(query, &options); err != nil {
		t.Fatalf("apply max_threads: %v", err)
	}
	if options.Workers != 2 {
		t.Fatalf("applied Workers = %d, want 2", options.Workers)
	}

	result, err := ExecuteSQLQueryContext(context.Background(), ch028MaxThreadsQuery, nil, SQLQueryOptions{})
	if err != nil {
		t.Fatalf("execute max_threads query: %v", err)
	}
	if len(result.Rows) != 2 || result.Rows[0]["id"] != int64(1) || result.Rows[1]["id"] != int64(2) {
		t.Fatalf("max_threads result = %#v, want two ordered rows", result.Rows)
	}
}

func TestCH028MaxThreadsPreservesExplicitWorkers(t *testing.T) {
	query, err := parseSQLQuery(ch028MaxThreadsQuery)
	if err != nil {
		t.Fatalf("parse max_threads query: %v", err)
	}
	options := SQLQueryOptions{Workers: 1}
	if err := applySQLMaxThreads(query, &options); err != nil {
		t.Fatalf("apply max_threads with explicit Workers: %v", err)
	}
	if options.Workers != 1 {
		t.Fatalf("explicit Workers = %d, want 1", options.Workers)
	}
	options = SQLQueryOptions{Workers: 8}
	if err := applySQLMaxThreads(query, &options); err != nil {
		t.Fatalf("apply max_threads as upper bound: %v", err)
	}
	if options.Workers != 2 {
		t.Fatalf("Workers above max_threads = %d, want 2", options.Workers)
	}
}

func TestCH028MaxThreadsDefaultRemainsSequential(t *testing.T) {
	query, err := parseSQLQuery("FROM VALUES (1) AS values(id) SELECT id")
	if err != nil {
		t.Fatalf("parse default query: %v", err)
	}
	options := SQLQueryOptions{}
	if err := applySQLMaxThreads(query, &options); err != nil {
		t.Fatalf("apply default query: %v", err)
	}
	if options.Workers != 0 {
		t.Fatalf("default Workers = %d, want 0", options.Workers)
	}
}

func TestCH028MaxThreadsSettingStreams(t *testing.T) {
	var rows []SQLRow
	err := ExecuteSQLQueryRows(context.Background(), ch028MaxThreadsQuery, nil, nil, SQLQueryOptions{}, func(_ []string, row SQLRow) error {
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		t.Fatalf("stream max_threads query: %v", err)
	}
	if len(rows) != 2 || rows[0]["id"] != int64(1) || rows[1]["id"] != int64(2) {
		t.Fatalf("streamed max_threads rows = %#v, want two ordered rows", rows)
	}
}

func TestCH028MaxThreadsAdmission(t *testing.T) {
	tests := []struct {
		name   string
		source string
		want   string
	}{
		{
			name:   "zero",
			source: "FROM VALUES (1) AS values(id) SELECT id SETTINGS max_threads = 0",
			want:   "max_threads",
		},
		{
			name:   "over limit",
			source: "FROM VALUES (1) AS values(id) SELECT id SETTINGS max_threads = 257",
			want:   "max_threads",
		},
		{
			name:   "unknown setting",
			source: "FROM VALUES (1) AS values(id) SELECT id SETTINGS max_block_size = 2",
			want:   "unsupported SQL setting",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := parseSQLQuery(test.source)
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(test.want)) {
				t.Fatalf("parse error = %v, want text %q", err, test.want)
			}
		})
	}
}

func TestCH028SourceEnvelopeWrappingPreservesRowsAndOrdinals(t *testing.T) {
	source := sqlSource{alias: "values"}
	for _, input := range []struct {
		name string
		rows []SQLRow
	}{
		{name: "nil rows", rows: nil},
		{name: "empty rows", rows: []SQLRow{}},
		{name: "one row", rows: []SQLRow{{"id": int64(0)}}},
		{name: "two rows", rows: []SQLRow{{"id": int64(0)}, {"id": int64(1)}}},
		{name: "eight rows", rows: ch028EnvelopeRows(8)},
		{name: "sixty-four rows", rows: ch028EnvelopeRows(64)},
	} {
		for _, workers := range []int{0, 1, 2, 4, 128} {
			t.Run(fmt.Sprintf("%s/workers-%d", input.name, workers), func(t *testing.T) {
				got := wrapSQLSourceWorkers(source, input.rows, workers)
				want := wrapSQLSource(source, input.rows)
				if (got == nil) != (want == nil) || len(got) != len(want) {
					t.Fatalf("wrapped rows nil/length = %t/%d, want %t/%d", got == nil, len(got), want == nil, len(want))
				}
				for index, row := range input.rows {
					if got[index].singleAlias != source.alias || got[index].singleOrdinal != index {
						t.Fatalf("wrapped row %d alias/ordinal = %q/%d, want %q/%d", index, got[index].singleAlias, got[index].singleOrdinal, source.alias, index)
					}
					if got[index].singleRow == nil || got[index].singleRow["id"] != row["id"] {
						t.Fatalf("wrapped row %d = %#v, want source row %#v", index, got[index].singleRow, row)
					}
					row["ownership-probe"] = index
					if got[index].singleRow["ownership-probe"] != index {
						t.Fatalf("wrapped row %d does not retain the source map reference", index)
					}
				}
			})
		}
	}
}

func ch028EnvelopeRows(count int) []SQLRow {
	rows := make([]SQLRow, count)
	for index := range rows {
		rows[index] = SQLRow{"id": int64(index)}
	}
	return rows
}
