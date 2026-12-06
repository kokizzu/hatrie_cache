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
