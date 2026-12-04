package hatSchema

import (
	"testing"

	"hatrie_cache/hat/hatSql"
)

func TestTT024MaterializedTextIndexMatchingRowsParity(t *testing.T) {
	documents := []string{
		"alpha alpha beta gamma",
		"alpha beta",
		"alpha gamma beta",
		"beta alpha",
		"alpha alpha",
		"beta gamma",
		"gamma alpha beta gamma",
		"",
	}
	index := &materializedTextIndex{postings: make(map[string][]materializedTextPosting)}
	for _, row := range []int{4, 1, 6, 0, 3, 7, 2, 5} {
		index.add(row, documents[row])
	}

	cases := []struct {
		name   string
		query  string
		maxGap int
		want   []int
	}{
		{name: "exact phrase", query: "alpha beta", want: []int{0, 1, 6}},
		{name: "bounded gap", query: "alpha beta", maxGap: 1, want: []int{0, 1, 2, 6}},
		{name: "repeated query token", query: "alpha alpha", want: []int{0, 4}},
		{name: "repeated document token", query: "gamma gamma", maxGap: 2, want: []int{6}},
		{name: "repeated token outside gap", query: "gamma gamma", maxGap: 1, want: []int{}},
		{name: "reverse order", query: "beta alpha", want: []int{3}},
		{name: "missing token", query: "alpha delta", want: []int{}},
		{name: "empty query", query: "", want: []int{}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got := index.matchingRows(test.query, test.maxGap)
			if !equalTT024RowIDs(got, test.want) {
				t.Fatalf("matching rows = %v, want %v", got, test.want)
			}
			if reference := referenceTT024TextRows(documents, test.query, test.maxGap); !equalTT024RowIDs(got, reference) {
				t.Fatalf("matching rows = %v, full-scan reference = %v", got, reference)
			}
		})
	}
}

func referenceTT024TextRows(documents []string, query string, maxGap int) []int {
	queryPositions := hatSql.TextTokenPositions(query)
	if len(queryPositions) == 0 {
		return nil
	}
	rows := make([]int, 0)
	for row, document := range documents {
		byToken := make(map[string][]int)
		for _, position := range hatSql.TextTokenPositions(document) {
			byToken[position.Token] = append(byToken[position.Token], position.Position)
		}
		positionsByQueryToken := make([][]int, len(queryPositions))
		matched := true
		for index, queryPosition := range queryPositions {
			positions, exists := byToken[queryPosition.Token]
			if !exists {
				matched = false
				break
			}
			positionsByQueryToken[index] = positions
		}
		if matched && materializedTextPositionsMatch(positionsByQueryToken, maxGap) {
			rows = append(rows, row)
		}
	}
	return rows
}

func equalTT024RowIDs(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
