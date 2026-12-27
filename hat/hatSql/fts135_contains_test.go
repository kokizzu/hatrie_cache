package hatSql

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestFTS135Membership(t *testing.T) {
	// Use the exported index tokenizer as the reference for unordered AND.
	check := func(value, query string) {
		document, terms := TextTokens(value), TextTokens(query)
		want := len(terms) != 0
		for _, term := range terms {
			want = want && slices.Contains(document, term)
		}
		if got := textContains(value, query); got != want {
			t.Fatalf("CONTAINS(%q,%q)=%t want %t", value, query, got, want)
		}
	}
	for n, count := 0, 1; n <= 6; n, count = n+1, count*3 {
		for code := 0; code < count; code++ {
			var words []string
			for i, c := 0, code; i < n; i, c = i+1, c/3 {
				words = append(words, []string{"K", "猫", "²"}[c%3])
			}
			value := strings.Join(words, "\xff-\u0301")
			for _, query := range []string{"", "!!!", "K", "猫 猫", "k 猫", "²/k", "猫 ²", "猫 k ²", "K K 猫 ²", "猫 ² x"} {
				check(value, query)
			}
		}
	}
	for n := 1; n <= 12; n++ {
		terms := strings.Fields("a b c d e f g h i j k l")[:n]
		query := strings.Join(terms, ".")
		slices.Reverse(terms)
		check(strings.Join(terms, "/"), query)
		for i := range terms {
			check(strings.Join(terms[:i], "/")+" "+strings.Join(terms[i+1:], "/"), query)
		}
	}
}

type fts135Case struct {
	name, value, query string
	want               bool
}

func fts135Cases() []fts135Case {
	words := make([]string, 256)
	for i := range words {
		words[i] = fmt.Sprintf("word%03d", i)
	}
	words[255] = "tailmarker"
	short, long := strings.Join(words[:32], " "), strings.Join(words, " ")
	return []fts135Case{
		{"early", short, "word000 word001", true},
		{"late", long, "word000 tailmarker", true},
		{"absent", long, "word000 missingterm", false},
		{"eight", long, strings.Join(words[248:], " "), true},
		{"nine", short, strings.Join(words[:9], " "), true},
		{"single32", short, "missingterm", false},
		{"single256", long, "missingterm", false},
		{"unicode", "Été-k 猫", "猫 K ÉTÉ 猫", true},
	}
}

func (tc fts135Case) runner(tb testing.TB) func() {
	rows := make([]SQLRow, 65)
	for i := range rows {
		rows[i] = SQLRow{"msg": tc.value}
	}
	rows[32]["msg"] = nil
	resolve := SQLSourceResolverFunc(func(name, key string) ([]SQLRow, error) { return rows, nil })
	sql := "FROM CACHE('logs') AS src SELECT CONTAINS(src.msg, '" + tc.query + "') AS hit"
	return func() {
		result, err := ExecuteSQLQuery(sql, resolve)
		if err != nil || len(result.Rows) != len(rows) {
			tb.Fatalf("%s: error or unexpected count: %v", sql, err)
		}
		for i, row := range result.Rows {
			var want interface{} = tc.want
			if i == 32 {
				want = nil
			}
			if got, ok := row["hit"]; !ok || got != want {
				tb.Fatalf("row %d: got %#v want %#v", i, got, want)
			}
		}
	}
}

func TestFTS135SQL(t *testing.T) {
	for _, tc := range fts135Cases() {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS135 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS135SQL(b *testing.B) {
	if os.Getenv("HATRIE_FTS135_002") == "1" {
		fts135Prepare(b)
	}
	for _, tc := range fts135Cases() {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
