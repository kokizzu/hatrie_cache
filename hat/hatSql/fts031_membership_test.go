package hatSql

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func fts031Cases() []fts135Case {
	repeated := strings.Repeat("K 猫² K k ", 64)
	return append(fts135Cases()[:5:5],
		fts135Case{"repeated", repeated, "k 猫² K", true},
		fts135Case{"repeatedMiss", repeated, "k 猫", false},
		fts135Case{"separators", "!!!\xff___", "missing", false})
}

func TestFTS031SeparatorInput(t *testing.T) {
	// Keep the original valid letter as a contrast to the malformed byte.
	letter := fts135Case{"letter", "!!!ÿ___", "missing", false}
	letter.runner(t)()
	letter.query, letter.want = "ÿ", true
	letter.runner(t)()
	for _, tc := range fts031Cases() {
		if tc.name == "separators" {
			if utf8.ValidString(tc.value) || TextTokens(tc.value) != nil {
				t.Fatalf("expected malformed input without terms, got %q with %q", tc.value, TextTokens(tc.value))
			}
			return
		}
	}
	t.Fatal("missing separators workload")
}

func TestFTS031Membership(t *testing.T) {
	for _, tc := range fts031Cases() {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTS031 %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTS031Membership(b *testing.B) {
	for _, tc := range fts031Cases() {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
