package hatSql

import (
	"context"
	"strings"
	"testing"
)

// Try every length for each percent. All other bytes are literal.
func fts129Matches(value, pattern string) bool {
	if len(pattern) == 0 {
		return len(value) == 0
	}
	if pattern[0] != '%' {
		return len(value) != 0 && value[0] == pattern[0] && fts129Matches(value[1:], pattern[1:])
	}
	for i := 0; i <= len(value); i++ {
		if fts129Matches(value[i:], pattern[1:]) {
			return true
		}
	}
	return false
}

func TestFTS129Anchors(t *testing.T) {
	words := []string{""}
	for i := 0; i < 85; i++ {
		for _, letter := range []string{"a", "b", "_", "%"} {
			words = append(words, words[i]+letter)
		}
	}
	for _, pattern := range words {
		program := sqlLikeProgram{pattern, strings.Split(pattern, "%")}
		for _, value := range words {
			want := fts129Matches(value, pattern)
			if sqlLike(value, pattern) != want || program.evaluate(value, SQLCollationBinary) != want {
				t.Fatalf("value %q pattern %q want %v", value, pattern, want)
			}
		}
	}
	for _, tc := range []struct {
		value, pattern string
		want           bool
	}{
		{"abC", "AB%bc", false},
		{"abBC", "AB%bc", true},
		{"Straße", "STRAS%SE", true},
		{"Straße", "STRASS%SE", false},
		{"e\u0301猫", "É%猫", true},
	} {
		program := sqlLikeProgram{tc.pattern, strings.Split(tc.pattern, "%")}
		if program.evaluate(tc.value, SQLCollationUnicodeCI) != tc.want {
			t.Fatalf("unicode %q LIKE %q want %v", tc.value, tc.pattern, tc.want)
		}
	}
	if !sqlLike("\xff\\_猫", "\xff%\\_猫") || sqlLike("\xff", "\xff%\xff") {
		t.Fatal("binary anchors lost byte semantics")
	}
}

type fts129Case struct {
	name, value, pattern string
	match                bool
}

var fts129Cases = []fts129Case{
	{"suffix", strings.Repeat("x", 32768) + "tail", "%tail", true},
	{"bookends", "head" + strings.Repeat("x", 32768) + "tail", "head%tail", true},
	{"prefix", "headline", "head%", true},
	{"miss", strings.Repeat("x", 32768), "%tail", false},
	{"overlap", "abc", "ab%bc", false},
	{"adjacent", "abbc", "ab%bc", true},
	{"contains", "a-tail-b", "%tail%", true},
	{"exact", "head", "head", true},
}

func (tc fts129Case) runner(tb testing.TB) func() {
	rows := make([]SQLRow, 65)
	for i := range rows {
		rows[i] = SQLRow{"id": int64(i), "text": tc.value}
	}
	rows[32]["text"] = nil
	resolve := SQLSourceResolverFunc(func(name, key string) ([]SQLRow, error) { return rows, nil })
	sql := "FROM CACHE('docs') AS src WHERE src.text LIKE '" + tc.pattern + "' SELECT src.id"
	want := 0
	if tc.match {
		want = 64
	}
	return func() {
		result, err := ExecuteSQLQueryContext(context.Background(), sql, resolve, SQLQueryOptions{})
		if err != nil || len(result.Rows) != want {
			tb.Fatalf("%s failed or wrong count, want %d, error %v", sql, want, err)
		}
		for i, row := range result.Rows {
			id := i
			if i >= 32 {
				id++
			}
			if len(row) != 1 || row["id"] != int64(id) {
				tb.Fatalf("row %d = %v", i, row)
			}
		}
	}
}

func TestFTS129SQL(t *testing.T) {
	for _, tc := range fts129Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS129 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS129SQL(b *testing.B) {
	for _, tc := range fts129Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
