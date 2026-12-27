package hatCache

import (
	"os"
	"reflect"
	"strings"
	"testing"
	"unicode"
)

func TestSQLTextPostingTail(t *testing.T) {
	rows := []SQLRow{
		{"body": "Go go CACHE go"},
		{"body": 42}, nil, {"body": "!!!"},
		{"body": "Go Ⅲ ⅲ go 世界\xff世界"},
		{"body": "cache_cache GO"},
	}
	index := &sqlJSONTextIndex{positionsReady: true, positions: map[string][]sqlJSONTextPosition{}}
	source := sqlJSONSource{generation: 7, tracked: true}
	if err := refreshSQLJSONTextIndexSourceRows(index, "body", source, rows); err != nil {
		t.Fatal(err)
	}
	want := map[string][]int{"go": {0, 4, 5}, "cache": {0, 5}, "ⅲ": {4}, "世界": {4}}
	if !reflect.DeepEqual(index.tokens, want) || !reflect.DeepEqual(index.tokenKeys, []string{"cache", "go", "ⅲ", "世界"}) ||
		index.positionsReady || index.positions != nil || !source.current(index.sqlJSONIndexState) {
		t.Fatalf("unexpected rebuilt index %+v", index)
	}
	if got := sqlPostingTailTrial(rows); !reflect.DeepEqual(got, index.tokens) {
		t.Fatalf("posting tail mismatch %v", got)
	}
}

// Only valid for a fresh index populated in increasing row order.
func sqlPostingTailTrial(rows []SQLRow) map[string][]int {
	tokens := make(map[string][]int)
	for i, row := range rows {
		text, ok := row["body"].(string)
		if !ok {
			continue
		}
		for token := range strings.FieldsFuncSeq(strings.ToLower(text), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsNumber(r)
		}) {
			ids := tokens[token]
			if len(ids) == 0 || ids[len(ids)-1] != i {
				tokens[token] = append(ids, i)
			}
		}
	}
	return tokens
}

func TestSQLTextPostingTailAllocations(t *testing.T) {
	if os.Getenv("HATRIE_SQL_POSTING_TAIL") != "1" {
		t.Skip("run make test-sql-text-posting-tail for the allocation screen")
	}
	for _, tc := range []struct{ name, body string }{
		{"prefix", "ordinary database record"},
		{"repeat", strings.Repeat("a b a ", 16)},
		{"mixed", "Go 世界 Go Ⅲ ⅲ\xffGO"},
		{"empty", "..."},
	} {
		rows := make([]SQLRow, 10000)
		for i := range rows {
			body := tc.body
			if tc.name == "prefix" && i%100 == 0 {
				body = "cacheable target record"
			}
			rows[i] = SQLRow{"body": body}
		}
		var primary, trial sqlJSONTextIndex
		source := sqlJSONSource{raw: "fixture"}
		rebuild := func() {
			primary = sqlJSONTextIndex{}
			if err := refreshSQLJSONTextIndexSourceRows(&primary, "body", source, rows); err != nil {
				t.Fatal(err)
			}
		}
		candidate := func() {
			tokens := sqlPostingTailTrial(rows)
			trial = sqlJSONTextIndex{
				sqlJSONIndexState: sqlJSONIndexState{raw: source.raw, ready: true},
				rows:              rows,
				tokens:            tokens,
				tokenKeys:         sortedSQLTextTokenKeys(tokens),
			}
		}
		rebuild()
		candidate()
		if !reflect.DeepEqual(primary, trial) {
			t.Fatalf("%s index mismatch", tc.name)
		}
		before := testing.AllocsPerRun(5, rebuild)
		after := testing.AllocsPerRun(5, candidate)
		t.Logf("%s allocations per rebuild %.0f -> %.0f", tc.name, before, after)
	}
}
