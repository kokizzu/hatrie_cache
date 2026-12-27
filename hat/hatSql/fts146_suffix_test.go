package hatSql

import (
	"regexp"
	"strings"
	"testing"
)

func TestFTS146SuffixParity(t *testing.T) {
	query, err := parseSQLQuery("FROM CACHE('logs') AS src SELECT REGEXP_LIKE(src.msg, src.pat) AS matched")
	if err != nil {
		t.Fatal(err)
	}
	stale := compileSQLRegexProgram("other$")
	for _, pattern := range []string{"", "$", "abc$", "^abc$", "abc$$", "abc", "猫$", "�$", `abc\$`, `abc\z`, `a\.c$`, "(?m)abc$", "(?i)k$", "a|bc$", "a.c$", "(abc)$", "a*$", "[a]bc$", "a{2}$", "a\nb$"} {
		re := regexp.MustCompile(pattern)
		for _, program := range []*sqlRegexProgram{nil, stale, compileSQLRegexProgram(pattern)} {
			expr := query.selects[0].expr
			expr.regexProgram = program
			for _, text := range []string{"", "abc", "xabc", "abc$", "abc\n", "abc\nx", "猫", "犬猫", "K", "a", "abcx", "a.c", "aa", "a\nb", "\xff", "�", "\xffabc"} {
				want := re.MatchString(text)
				row := newSQLSingleSourceExecRow("src", SQLRow{"msg": text, "pat": pattern})
				got := evalSQLExpr(expr, []sqlExecRow{row}, row)
				positive := evalSQLRegexPredicateWithProgram(text, pattern, "REGEXP", sqlToken{}, program)
				negative := evalSQLRegexPredicateWithProgram(text, pattern, "NOT REGEXP", sqlToken{}, program)
				if got != want || positive != want || negative != !want {
					t.Fatalf("%q on %q got %v/%v/%v, want match %v", pattern, text, got, positive, negative, want)
				}
			}
		}
	}
}

var fts146Cases = []struct{ name, pattern, text string }{
	{"late", "error$", strings.Repeat("x", 4096) + "error"},
	{"absent", "error$", strings.Repeat("x", 4096)},
	{"repeated", "error$", strings.Repeat("error ", 640)},
	{"short", "error$", "error"},
	{"unicode", "猫$", "犬猫"},
	{"fold", "(?i)k$", "K"},
	{"alternate", "a|bc$", "abcx"},
	{"plain", "error", "service error 42"},
}

func TestFTS146SQL(t *testing.T) {
	for _, tc := range fts146Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := fts134Runner(t, tc.pattern, tc.text)
			run()
			t.Logf("FTS146 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS146SQL(b *testing.B) {
	for _, tc := range fts146Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := fts134Runner(b, tc.pattern, tc.text)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
