package hatSql

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
)

func TestFTS133CaptureParity(t *testing.T) {
	query, err := parseSQLQuery("FROM CACHE('logs') AS src SELECT REGEXP_EXTRACT(src.msg, src.pat, src.idx) AS extracted")
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{"", "a", "(a)?(b)", "(a*)()", "((a)(b))+", "(?P<x>猫)(.)", "(?i)(k)(.*)", "(a){0}(b){0}", "(a)(b)(c){0}", "(a)|(b)", "^(.)(.)$", "(.*?)(.*)"} {
		re := regexp.MustCompile(pattern)
		for _, value := range []string{"", "a", "b", "ab", "abab", "ab\n", "猫犬", "Ka", "\xffb", "xabc"} {
			want := re.FindStringSubmatch(value)
			for i := 0; i <= re.NumSubexp()+1; i++ {
				row := newSQLSingleSourceExecRow("src", SQLRow{"msg": value, "pat": pattern, "idx": int64(i)})
				got := evalSQLExpr(query.selects[0].expr, []sqlExecRow{row}, row)
				if want != nil && i >= len(want) {
					err := sqlExpressionError(got)
					if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("capture group %d is unavailable", i)) {
						t.Fatalf("missing diagnostic for %q %q group %d: %v", pattern, value, i, got)
					}
					continue
				}
				if (want == nil && got != nil) || (want != nil && got != want[i]) {
					t.Fatalf("%q %q group %d returned %#v, reference %#v", pattern, value, i, got, want)
				}
			}
		}
	}
}

type fts133Case struct {
	name, value, pattern, capture string
	want                          interface{}
}

var fts133Cases = []fts133Case{
	{"whole", "xid=42:ok", "(id)=([0-9]+):([a-z]+)", "", "id=42:ok"},
	{"zero", "abcde", "(a)(b)(c)(d)(e)", ", 0", "abcde"},
	{"last", "abcde", "(a)(b)(c)(d)(e)", ", 5", "e"},
	{"single", "id=42", "id=([0-9]+)", ", 1", "42"},
	{"optional", "b", "(a)?(b)", ", 1", ""},
	{"padded", "x", "(a){0}(b){0}(c){0}(d){0}", ", 4", ""},
	{"missing", "none", "(a)(b)", ", 99", nil},
	{"empty", "x", "a*", "", ""},
}

func (tc fts133Case) runner(tb testing.TB) func() {
	rows := make([]SQLRow, 65)
	for i := range rows {
		rows[i] = SQLRow{"msg": tc.value}
	}
	rows[32]["msg"] = nil
	resolve := SQLSourceResolverFunc(func(name, key string) ([]SQLRow, error) { return rows, nil })
	sql := "FROM CACHE('logs') AS src SELECT REGEXP_EXTRACT(src.msg, '" + tc.pattern + "'" + tc.capture + ") AS extracted"
	return func() {
		result, err := ExecuteSQLQuery(sql, resolve)
		if err != nil || len(result.Rows) != len(rows) {
			tb.Fatalf("%s: error or unexpected result count: %v", sql, err)
		}
		for i, row := range result.Rows {
			want := tc.want
			if i == 32 {
				want = nil
			}
			if got, ok := row["extracted"]; !ok || got != want {
				tb.Fatalf("row %d: got %#v, want %#v", i, row, want)
			}
		}
	}
}

func TestFTS133SQL(t *testing.T) {
	for _, tc := range fts133Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS133 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS133SQL(b *testing.B) {
	for _, tc := range fts133Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
