package hatSql

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

func longMembershipCases() []fts135Case {
	words := make([]string, 1024)
	for i := range words {
		words[i] = fmt.Sprintf("word%04d", i)
	}
	full := strings.Join(words, " ")
	slices.Reverse(words)
	reverse := strings.Join(words, "/")
	// Replace the last distinct term with a duplicate, keeping width fixed.
	words[0] = words[1]
	repeated := strings.Repeat("K K 猫² ", 128)
	return []fts135Case{
		{"single", "word0000", full, false},
		{"emptyDoc", "", full, false},
		{"reversed", reverse, full, true},
		{"missingLast", strings.Join(words, "/"), full, false},
		{"duplicates", "k 猫²", repeated, true},
		{"missingUnique", "k 猫²", repeated + "z", false},
		{"oneLongTerm", "word", strings.Repeat("word", 2048), false},
		{"padding", "one two", "two" + strings.Repeat("!", 8192) + "ONE", true},
	}
}

func TestFTSBigQuery(t *testing.T) {
	for _, tc := range longMembershipCases() {
		t.Run(tc.name, func(t *testing.T) {
			run := tc.runner(t)
			run()
			t.Logf("FTSBig %s allocs=%.0f", tc.name, testing.AllocsPerRun(5, run))
		})
	}
}

func BenchmarkFTSBigQuery(b *testing.B) {
	for _, tc := range longMembershipCases() {
		b.Run(tc.name, func(b *testing.B) {
			run := tc.runner(b)
			b.ReportAllocs()
			for b.Loop() {
				run()
			}
		})
	}
}
