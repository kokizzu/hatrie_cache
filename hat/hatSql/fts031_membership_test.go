package hatSql

import (
	"strings"
	"testing"
)

func fts031Cases() []fts135Case {
	repeated := strings.Repeat("K 猫² K k ", 64)
	return append(fts135Cases()[:5:5],
		fts135Case{"repeated", repeated, "k 猫² K", true},
		fts135Case{"repeatedMiss", repeated, "k 猫", false},
		fts135Case{"separators", "!!!ÿ___", "missing", false})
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
