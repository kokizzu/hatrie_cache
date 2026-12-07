package hatCache

import (
	"reflect"
	"sort"
	"strings"
	"testing"

	"hatrie_cache/hat/hatSql"
)

// tt024CurrentPrefixRows freezes the current indexed prefix resolver loop for
// parity and paired measurements. Keep it equivalent to the production path.
func tt024CurrentPrefixRows(index *sqlJSONTextIndex, prefix string) []SQLRow {
	prefixTokens := hatSql.TextTokens(prefix)
	if len(prefixTokens) != 1 || len(index.tokenKeys) == 0 {
		return []SQLRow{}
	}
	prefixToken := prefixTokens[0]
	start := sort.SearchStrings(index.tokenKeys, prefixToken)
	indices := make([]int, 0)
	for tokenIndex := start; tokenIndex < len(index.tokenKeys); tokenIndex++ {
		token := index.tokenKeys[tokenIndex]
		if !strings.HasPrefix(token, prefixToken) {
			break
		}
		indices = append(indices, index.tokens[token]...)
	}
	if len(indices) == 0 {
		return []SQLRow{}
	}
	sort.Ints(indices)
	rows := make([]SQLRow, 0, len(indices))
	last := -1
	for _, rowIndex := range indices {
		if rowIndex == last || rowIndex < 0 || rowIndex >= len(index.rows) {
			continue
		}
		last = rowIndex
		rows = append(rows, index.rows[rowIndex])
	}
	return rows
}

// tt024SinglePostingPrefixRows prototypes the one-matching-token path. The
// multi-key path keeps the current sorted-union behavior.
func tt024SinglePostingPrefixRows(index *sqlJSONTextIndex, prefix string) []SQLRow {
	prefixTokens := hatSql.TextTokens(prefix)
	if len(prefixTokens) != 1 || len(index.tokenKeys) == 0 {
		return []SQLRow{}
	}
	prefixToken := prefixTokens[0]
	start := sort.SearchStrings(index.tokenKeys, prefixToken)
	matchedKeys := 0
	var singlePosting []int
	var indices []int
	for tokenIndex := start; tokenIndex < len(index.tokenKeys); tokenIndex++ {
		token := index.tokenKeys[tokenIndex]
		if !strings.HasPrefix(token, prefixToken) {
			break
		}
		posting := index.tokens[token]
		matchedKeys++
		if matchedKeys == 1 {
			singlePosting = posting
			continue
		}
		if matchedKeys == 2 {
			indices = append(indices, singlePosting...)
		}
		indices = append(indices, posting...)
	}
	if matchedKeys == 0 {
		return []SQLRow{}
	}
	if matchedKeys == 1 {
		rows := make([]SQLRow, 0, len(singlePosting))
		last := -1
		for _, rowIndex := range singlePosting {
			if rowIndex == last || rowIndex < 0 || rowIndex >= len(index.rows) {
				continue
			}
			last = rowIndex
			rows = append(rows, index.rows[rowIndex])
		}
		return rows
	}
	if len(indices) == 0 {
		return []SQLRow{}
	}
	sort.Ints(indices)
	rows := make([]SQLRow, 0, len(indices))
	last := -1
	for _, rowIndex := range indices {
		if rowIndex == last || rowIndex < 0 || rowIndex >= len(index.rows) {
			continue
		}
		last = rowIndex
		rows = append(rows, index.rows[rowIndex])
	}
	return rows
}

func TestTT024PrefixSinglePostingCandidateParity(t *testing.T) {
	tt024AssertPrefixSinglePostingCandidateParity(t)
}

func tt024AssertPrefixSinglePostingCandidateParity(t *testing.T) {
	t.Helper()
	trie := newTestTrie(t)
	trie.UpsertString("articles", `[
  {"id":9,"body":"caching caching report"},
  {"id":2,"body":"caching report"},
  {"id":15,"body":"cacheable report"},
  {"id":4,"body":"caching"},
  {"id":7,"body":"other topic"},
  {"id":3,"body":"cache report"}
]`)
	if err := trie.CreateSQLJSONTextIndex("articles", "body"); err != nil {
		t.Fatalf("CreateSQLJSONTextIndex() error = %v", err)
	}

	allRows := []SQLRow{
		{"id": float64(9), "body": "caching caching report"},
		{"id": float64(2), "body": "caching report"},
		{"id": float64(15), "body": "cacheable report"},
		{"id": float64(4), "body": "caching"},
		{"id": float64(7), "body": "other topic"},
		{"id": float64(3), "body": "cache report"},
	}
	tests := []struct {
		name       string
		prefix     string
		rowIndexes []int
	}{
		{name: "one key with repeated occurrences and source order", prefix: "caching", rowIndexes: []int{0, 1, 3}},
		{name: "multiple matching token keys", prefix: "cach", rowIndexes: []int{0, 1, 2, 3, 5}},
		{name: "missing prefix", prefix: "notpresent"},
		{name: "multiple normalized tokens", prefix: "caching report"},
		{name: "punctuation normalizes to no tokens", prefix: "!!!"},
		{name: "empty prefix", prefix: ""},
	}
	index := trie.sqlJSONTextIndexes["articles"]["body"]
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rows, available, err := trie.ResolveSQLTextPrefixSource("CACHE", "articles", "body", test.prefix)
			if err != nil || !available {
				t.Fatalf("ResolveSQLTextPrefixSource() available/error = %t/%v", available, err)
			}
			wantRows := make([]SQLRow, 0, len(test.rowIndexes))
			wantIDs := make([]SQLRow, 0, len(test.rowIndexes))
			for _, rowIndex := range test.rowIndexes {
				wantRows = append(wantRows, allRows[rowIndex])
				wantIDs = append(wantIDs, SQLRow{"id": allRows[rowIndex]["id"]})
			}
			if !reflect.DeepEqual(rows, wantRows) {
				t.Fatalf("resolver rows = %#v, want source-ordered %#v", rows, wantRows)
			}
			current := tt024CurrentPrefixRows(index, test.prefix)
			if !reflect.DeepEqual(rows, current) {
				t.Fatalf("current-path parity rows = %#v, resolver rows = %#v", current, rows)
			}
			candidate := tt024SinglePostingPrefixRows(index, test.prefix)
			if !reflect.DeepEqual(candidate, rows) {
				t.Fatalf("single-posting prototype rows = %#v, resolver rows = %#v", candidate, rows)
			}

			sqlPrefix := strings.ReplaceAll(test.prefix, "'", "''")
			query := "FROM CACHE('articles') AS article WHERE CONTAINS_PREFIX(article.body, '" + sqlPrefix + "') SELECT article.id"
			result, err := ExecuteSQLQuery(query, trie)
			if err != nil {
				t.Fatalf("ExecuteSQLQuery() error = %v", err)
			}
			if !reflect.DeepEqual(result.Rows, wantIDs) {
				t.Fatalf("SQL rows = %#v, want source-ordered %#v", result.Rows, wantIDs)
			}
		})
	}

	trie.UpsertString("articles", `[{"id":33,"body":"caching refreshed"}]`)
	rows, available, err := trie.ResolveSQLTextPrefixSource("CACHE", "articles", "body", "caching")
	if err != nil || !available || !reflect.DeepEqual(rows, []SQLRow{{"id": float64(33), "body": "caching refreshed"}}) {
		t.Fatalf("refreshed resolver rows/availability/error = %#v/%t/%v", rows, available, err)
	}
	index = trie.sqlJSONTextIndexes["articles"]["body"]
	if candidate := tt024SinglePostingPrefixRows(index, "caching"); !reflect.DeepEqual(candidate, rows) {
		t.Fatalf("refreshed single-posting prototype rows = %#v, resolver rows = %#v", candidate, rows)
	}
	result, err := ExecuteSQLQuery("FROM CACHE('articles') AS article WHERE CONTAINS_PREFIX(article.body, 'caching') SELECT article.id", trie)
	if err != nil || !reflect.DeepEqual(result.Rows, []SQLRow{{"id": float64(33)}}) {
		t.Fatalf("refreshed SQL rows/error = %#v/%v", result.Rows, err)
	}
}
