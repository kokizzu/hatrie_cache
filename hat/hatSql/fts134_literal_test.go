package hatSql

import (
	"regexp"
	"testing"
)

func TestFTS134LiteralParity(t *testing.T) {
	query, err := parseSQLQuery("FROM CACHE('logs') AS src SELECT REGEXP_LIKE(src.msg, src.pat) AS matched")
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{"", "abc", "^abc$", "^abc", "abc$", "\\Aabc\\z", "(?m)^abc$", "a.c", "a\\.c", "(abc)", "[a]bc", "(?i)k", "猫", "�", "\\x{FFFD}", "a|ab", "a*", "a{0}", "\\babc\\b", "a\nb"} {
		re := regexp.MustCompile(pattern)
		program := compileSQLRegexProgram(pattern)
		for _, value := range []string{"", "abc", "xabc", "abcx", "abc\n", "x\nabc\ny", "a.c", "猫犬", "\xffabc", "�", "\xff", "K", "a\nb"} {
			row := newSQLSingleSourceExecRow("src", SQLRow{"msg": value, "pat": pattern})
			want := re.MatchString(value)
			for _, prepared := range []*sqlRegexProgram{nil, program, compileSQLRegexProgram("different")} {
				expr := query.selects[0].expr
				expr.regexProgram = prepared
				got := evalSQLExpr(expr, []sqlExecRow{row}, row)
				match := evalSQLRegexPredicateWithProgram(value, pattern, "REGEXP", sqlToken{}, prepared)
				inverse := evalSQLRegexPredicateWithProgram(value, pattern, "NOT REGEXP", sqlToken{}, prepared)
				if got != want || match != want || inverse != !want {
					t.Fatalf("%q on %q: function %v, predicate %v, inverse %v, want match %v", pattern, value, got, match, inverse, want)
				}
			}
		}
	}
}

var fts134Cases = []struct {
	name, pattern, value string
}{
	{"hit", "error", "service error 42"},
	{"miss", "error", "service healthy"},
	{"unicode", "猫", "犬猫鳥"},
	{"anchor", "^abc$", "xabc"},
	{"fold", "(?i)k", "K"},
	{"invalid", "�", "\xff"},
	{"empty", "", "abc"},
	{"complex", "^error[0-9]+$", "error42"},
}

func fts134Runner(tb testing.TB, pattern, value string) func() {
	want := regexp.MustCompile(pattern).MatchString(value)
	rows := make([]SQLRow, 65)
	for i := range rows {
		rows[i] = SQLRow{"msg": value}
	}
	rows[32]["msg"] = nil
	resolve := SQLSourceResolverFunc(func(name, key string) ([]SQLRow, error) { return rows, nil })
	sql := "FROM CACHE('logs') AS src SELECT REGEXP_LIKE(src.msg, '" + pattern + "') AS matched"
	return func() {
		result, err := ExecuteSQLQuery(sql, resolve)
		if err != nil || len(result.Rows) != len(rows) {
			tb.Fatalf("%s: error or unexpected result count: %v", sql, err)
		}
		for i, row := range result.Rows {
			var expected interface{} = want
			if i == 32 {
				expected = nil
			}
			if got, ok := row["matched"]; !ok || got != expected {
				tb.Fatalf("row %d: got %#v, want %#v", i, got, expected)
			}
		}
	}
}

func TestFTS134SQL(t *testing.T) {
	for _, tc := range fts134Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := fts134Runner(t, tc.pattern, tc.value)
			run()
			t.Logf("FTS134 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS134SQL(b *testing.B) {
	for _, tc := range fts134Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := fts134Runner(b, tc.pattern, tc.value)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
