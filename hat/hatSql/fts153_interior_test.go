package hatSql

import (
	"strings"
	"testing"
)

func TestFTS153Interior(t *testing.T) {
	for _, pattern := range []string{
		"ab%%bc", "a%a%a", "ab%b%bc", "%ab%ab", "a%b%a%b", "%%%", "%_%%_",
		"é%猫%ss", "str%as%se", "str%ass%se", "\xff%_%\xfe", "a%\\%b",
	} {
		program := sqlLikeProgram{pattern, strings.Split(pattern, "%")}
		for _, value := range []string{
			"", "abc", "abbc", "abbbc", "ab", "abab", "aababb", "aa", "aaa", "__",
			"e\u0301猫ß", "é猫ss", "Straße", "\xff_\xfe", "a\\b",
		} {
			for _, collation := range []SQLCollation{SQLCollationBinary, SQLCollationUnicodeCI} {
				want := fts129Matches(sqlCollationKey(collation, value), sqlCollationKey(collation, pattern))
				if sqlLikeWithCollation(collation, value, pattern) != want || program.evaluate(value, collation) != want {
					t.Fatalf("%s %q LIKE %q want %v", collation, value, pattern, want)
				}
			}
		}
	}
}

var fts153Cases = []fts129Case{
	{"middle", "headmid" + strings.Repeat("x", 32768) + "tail", "head%mid%tail", true},
	{"leading", "mid" + strings.Repeat("x", 32768) + "tail", "%mid%tail", true},
	{"several", "headonetwo" + strings.Repeat("x", 32768) + "tail", "head%one%two%tail", true},
	{"overlap", "abbbc", "ab%bb%bc", false},
	{"adjacent", "abbbc", "ab%b%bc", true},
	{"missing", "head" + strings.Repeat("x", 32768) + "tail", "head%mid%tail", false},
	{"open", "headmidend", "head%mid%", true},
	{"single", "headmidtail", "head%tail", true},
}

func TestFTS153SQL(t *testing.T) {
	for _, tc := range fts153Cases {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS153 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS153SQL(b *testing.B) {
	for _, tc := range fts153Cases {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
