package hatSchema

import (
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestTT024SingleTokenPostingEmitParity(t *testing.T) {
	documents := []string{
		"Alpha alpha beta",
		"alpha!",
		"beta alpha",
		"L'École café",
		"CAFÉ, café",
		"42 answer",
		"punctuation !!!",
		"ALPHA",
	}
	index := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	for _, row := range []int{4, 1, 7, 0, 6, 3, 2, 5} {
		index.add(row, documents[row])
	}

	cases := []struct {
		name   string
		query  string
		maxGap int
		want   []int
	}{
		{name: "case and punctuation normalization", query: " \tALPHA!!! \n", want: []int{0, 1, 2, 7}},
		{name: "repeated document token", query: "alpha", maxGap: 3, want: []int{0, 1, 2, 7}},
		{name: "unicode case folding", query: "ÉCOLE", want: []int{3}},
		{name: "unicode token", query: "café", maxGap: 1, want: []int{3, 4}},
		{name: "numeric token", query: "42", want: []int{5}},
		{name: "missing token", query: "missing", want: nil},
		{name: "tokenless query", query: "!!!", want: nil},
		{name: "repeated query tokens use phrase path", query: "alpha alpha", want: []int{0}},
		{name: "two-token gap control", query: "alpha beta", maxGap: 1, want: []int{0}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got := index.matchingRows(test.query, test.maxGap)
			if !equalTT024RowIDs(got, test.want) {
				t.Fatalf("matchingRows(%q, %d) = %v, want %v", test.query, test.maxGap, got, test.want)
			}
			if reference := referenceTT024TextRows(documents, test.query, test.maxGap); !equalTT024RowIDs(got, reference) {
				t.Fatalf("matchingRows(%q, %d) = %v, full-scan reference = %v", test.query, test.maxGap, got, reference)
			}
			if candidate := tt024SingleTokenPostingRows(index, test.query, test.maxGap); !equalTT024RowIDs(candidate, got) {
				t.Fatalf("test-only direct-posting path = %v, current path = %v", candidate, got)
			}
		})
	}
}

func TestTT024SingleTokenPostingPublicLookupParityAndOwnership(t *testing.T) {
	documents := []string{
		"Alpha alpha beta",
		"alpha!",
		"beta alpha",
		"L'École café",
		"CAFÉ, café",
		"42 answer",
		"punctuation !!!",
		"ALPHA",
	}
	source := NewMaterializedSource([]DerivedColumn{{Name: "id"}, {Name: "body"}})
	for row, body := range documents {
		if _, err := source.Insert(Row{"id": int64(row + 1), "body": body}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := source.BuildTextIndex("body"); err != nil {
		t.Fatal(err)
	}

	for _, maxGap := range []int{0, 1, 100} {
		rows := source.LookupText(" body ", " ALPHA!!! ", maxGap)
		assertTT024IDs(t, sqlRows(rows), []int64{1, 2, 3, 8})
		rows[0]["body"] = "caller mutation"
		if got := source.rows[0]["body"]; got != documents[0] {
			t.Fatalf("mutating returned row changed source body to %v", got)
		}
	}

	for _, test := range []struct {
		query string
		want  []int64
	}{
		{query: "ÉCOLE", want: []int64{4}},
		{query: "café", want: []int64{4, 5}},
		{query: "42", want: []int64{6}},
		{query: "absent"},
		{query: "..."},
	} {
		assertTT024IDs(t, sqlRows(source.LookupText("body", test.query, 0)), test.want)
	}
	if got := source.LookupText("body", "alpha", -1); got != nil {
		t.Fatalf("LookupText with negative maxGap = %v, want nil", got)
	}
}

func tt024SingleTokenPostingRows(index *materializedTextIndex, query string, maxGap int) []int {
	queryPositions := hatSql.TextTokenPositions(query)
	if len(queryPositions) != 1 {
		return index.matchingRows(query, maxGap)
	}
	postings, exists := index.postings[queryPositions[0].Token]
	if !exists {
		return nil
	}
	rows := make([]int, len(postings))
	for position, posting := range postings {
		rows[position] = posting.row
	}
	return rows
}

func BenchmarkTT024SingleTokenPostingEmitBaseline(b *testing.B) {
	workloads := []struct {
		name       string
		query      string
		wantRows   int
		firstRow   int
		lastRow    int
		documentAt func(int) string
	}{
		{
			name:     "sparse_40",
			query:    "needle",
			wantRows: 40,
			firstRow: 0,
			lastRow:  19_500,
			documentAt: func(row int) string {
				if row%500 == 0 {
					return "needle sparse document"
				}
				return "ordinary document"
			},
		},
		{
			name:     "dense_18000",
			query:    "dense",
			wantRows: 18_000,
			firstRow: 0,
			lastRow:  17_999,
			documentAt: func(row int) string {
				if row < 18_000 {
					return "dense document"
				}
				return "ordinary document"
			},
		},
		{
			name:     "missing",
			query:    "absent",
			wantRows: 0,
			firstRow: -1,
			lastRow:  -1,
			documentAt: func(int) string {
				return "ordinary document"
			},
		},
		{
			name:     "phrase_40",
			query:    "phrase control",
			wantRows: 40,
			firstRow: 0,
			lastRow:  19_500,
			documentAt: func(row int) string {
				if row%500 == 0 {
					return "phrase control document"
				}
				return "ordinary document"
			},
		},
	}

	for _, workload := range workloads {
		workload := workload
		b.Run(workload.name, func(b *testing.B) {
			index := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
			for row := 0; row < 20_000; row++ {
				index.add(row, workload.documentAt(row))
			}
			b.ReportAllocs()
			b.ReportMetric(20_000, "rows/source")
			b.ReportMetric(float64(workload.wantRows), "rows/match")
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				rows := index.matchingRows(workload.query, 0)
				if len(rows) != workload.wantRows {
					b.Fatalf("matchingRows(%q) returned %d rows, want %d", workload.query, len(rows), workload.wantRows)
				}
				if workload.wantRows > 0 && (rows[0] != workload.firstRow || rows[len(rows)-1] != workload.lastRow) {
					b.Fatalf("matchingRows(%q) boundary rows = %d..%d, want %d..%d", workload.query, rows[0], rows[len(rows)-1], workload.firstRow, workload.lastRow)
				}
			}
		})
	}
}
